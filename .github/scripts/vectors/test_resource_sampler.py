"""Actual descendant/signal gates plus deterministic bounded sampling fixtures."""
from contextlib import redirect_stderr
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest import mock

import metrics_summary
import pipeline_state
import resource_sampler

HERE = Path(__file__).resolve().parent


class ResourceSamplerTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def proc(self, pid, parent, identity, rss):
        directory = self.root / "proc" / str(pid)
        directory.mkdir(parents=True, exist_ok=True)
        values = ["0"] * 22
        values[0], values[1], values[19], values[21] = "S", str(parent), str(identity), str(rss)
        (directory / "stat").write_text(f"{pid} (private command ) with spaces) " + " ".join(values))

    def test_tree_sums_descendants_excludes_unrelated_and_rejects_reused_pid(self):
        self.proc(10, 1, 100, 3)
        self.proc(11, 10, 101, 4)
        self.proc(12, 11, 102, 5)
        self.proc(20, 1, 200, 1000)
        result = resource_sampler.process_tree(10, 100, {}, self.root / "proc")
        self.assertEqual(result["rss_bytes"], 12 * os.sysconf("SC_PAGE_SIZE"))
        self.assertEqual(set(result["identities"]), {10, 11, 12})
        # Previously observed children remain attributable after their parent
        # exits, but a replacement process with the same PID is excluded.
        self.proc(10, 1, 999, 1000)
        self.proc(11, 1, 101, 4)
        reused = resource_sampler.process_tree(10, 100, result["identities"], self.root / "proc")
        self.assertEqual(set(reused["identities"]), {11, 12})
        self.assertNotIn("private command", json.dumps(reused))

    def test_process_inventory_and_unavailable_proc_are_explicitly_bounded(self):
        for pid in range(10, 20):
            self.proc(pid, 1, pid, 1)
        with mock.patch.object(resource_sampler, "_process", wraps=resource_sampler._process) as read:
            result = resource_sampler.process_tree(10, 10, {}, self.root / "proc", max_processes=2)
        self.assertLessEqual(read.call_count, 2)
        self.assertTrue(result["truncated"])
        unavailable = resource_sampler.process_tree(10, 10, {}, self.root / "absent")
        self.assertIsNone(unavailable["rss_bytes"])

    def test_filesystem_aliases_use_one_statvfs_and_high_water_is_observed_growth(self):
        sampler = resource_sampler.ResourceSampler({"state": "/private/state", "work": "/private/work"})
        first = SimpleNamespace(f_frsize=4, f_bsize=4, f_blocks=1000, f_bavail=800, f_bfree=850)
        second = SimpleNamespace(f_frsize=4, f_bsize=4, f_blocks=1000, f_bavail=600, f_bfree=650)
        with mock.patch.object(resource_sampler.os, "stat", return_value=SimpleNamespace(st_dev=os.makedev(1, 2))), \
             mock.patch.object(resource_sampler.os, "statvfs", side_effect=[first, second]) as statvfs:
            sampler._sample()
            sampler._sample()
        self.assertEqual(statvfs.call_count, 2)  # once per device in each sample
        report = sampler.stop()
        self.assertEqual(len(report["filesystems"]), 1)
        volume = report["filesystems"][0]
        self.assertEqual(volume["labels"], ["state", "work"])
        self.assertEqual(volume["initial_used_bytes"], 600)
        self.assertEqual(volume["peak_used_bytes"], 1400)
        self.assertEqual(volume["max_used_growth_bytes"], 800)
        self.assertEqual(volume["min_available_bytes"], 2400)
        self.assertNotIn("/private", json.dumps(report))

    def test_invalid_configuration_and_absent_os_metrics_do_not_abort_sampling(self):
        with mock.patch.dict(os.environ, {"VECTORS_RESOURCE_PATHS": '["not an object"]',
                                          "VECTORS_RESOURCE_INTERVAL_S": "nan"}):
            sampler = resource_sampler.ResourceSampler.from_environment()
        self.assertEqual(sampler.data["configuration_errors"], 2)
        self.assertEqual(sampler.paths, {})
        sampler.proc_root = self.root / "absent"
        sampler.attach(123)
        sampler.start()
        result = sampler.stop()
        self.assertTrue(result["sampler_stopped"])
        self.assertEqual(result["process_samples"], 0)
        self.assertGreater(result["unavailable_process_samples"], 0)

    def test_monitor_and_log_failures_preserve_command_exit_status(self):
        report = self.root / "events.jsonl"
        with mock.patch.object(resource_sampler.ResourceSampler, "_sample", side_effect=OSError("private path")):
            code = pipeline_state.measured([sys.executable, "-c", "raise SystemExit(7)"], report, "failure")
        self.assertEqual(code, 7)
        event = json.loads(report.read_text())
        self.assertEqual(event["exit_code"], 7)
        self.assertGreater(event["sampled_resources"]["monitor_errors"], 0)
        self.assertTrue(event["sampled_resources"]["sampler_stopped"])
        self.assertNotIn("private path", report.read_text())
        for desired in (0, 9):
            with mock.patch.object(pipeline_state, "append_event", side_effect=OSError("full disk")), redirect_stderr(io.StringIO()):
                self.assertEqual(pipeline_state.measured([sys.executable, "-c", f"raise SystemExit({desired})"], report, "logging"), desired)

    def test_launch_failure_stops_sampler_and_keeps_original_exception(self):
        stopped = []
        actual_stop = resource_sampler.ResourceSampler.stop
        def stop(sampler):
            result = actual_stop(sampler)
            stopped.append(result["sampler_stopped"])
            return result
        with mock.patch.object(resource_sampler.ResourceSampler, "stop", stop):
            with self.assertRaises(FileNotFoundError):
                pipeline_state.measured([str(self.root / "no-such-executable")], self.root / "events.jsonl", "launch")
        self.assertEqual(stopped, [True])

    @unittest.skipUnless(Path("/proc/self/stat").is_file(), "Linux /proc required")
    def test_real_child_tree_rss_is_sampled_and_monitor_stops(self):
        report = self.root / "events.jsonl"
        command = "import subprocess,sys; p=[subprocess.Popen([sys.executable,'-c','import time; data=bytearray(8<<20); time.sleep(.5)']) for _ in range(2)]; [c.wait() for c in p]"
        with mock.patch.dict(os.environ, {"VECTORS_RESOURCE_INTERVAL_S": "0.1",
                "VECTORS_RESOURCE_PATHS": json.dumps({"state": str(self.root), "work": str(self.root)})}):
            self.assertEqual(pipeline_state.measured([sys.executable, "-c", command], report, "tree"), 0)
        event = json.loads(report.read_text())
        sampled = event["sampled_resources"]
        self.assertGreaterEqual(sampled["peak_processes"], 3)
        self.assertGreaterEqual(sampled["peak_tree_rss_bytes"], 16 << 20)
        self.assertGreaterEqual(sampled["process_samples"], 2)
        self.assertEqual(len(sampled["filesystems"]), 1)
        self.assertTrue(sampled["sampler_stopped"])
        self.assertNotIn("bytearray", report.read_text())
        self.assertNotIn(str(self.root), report.read_text())

    @unittest.skipUnless(Path("/proc/self/stat").is_file(), "Linux process groups required")
    def test_sigterm_forwards_to_command_and_records_stopped_monitor(self):
        report, ready = self.root / "events.jsonl", self.root / "ready"
        command = "import os,pathlib,time; pathlib.Path(" + repr(str(ready)) + ").write_text(str(os.getpid())); time.sleep(10)"
        process = subprocess.Popen([sys.executable, str(HERE / "pipeline_state.py"), "measure", "--report", str(report),
                                    "--name", "signal", "--", sys.executable, "-c", command],
                                   stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                   env={**os.environ, "VECTORS_RESOURCE_INTERVAL_S": "0.1"})
        try:
            deadline = time.monotonic() + 3
            while not ready.exists() and time.monotonic() < deadline and process.poll() is None:
                time.sleep(0.01)
            self.assertTrue(ready.exists(), "measured command did not start")
            process.send_signal(signal.SIGTERM)
            stdout, stderr = process.communicate(timeout=3)
            self.assertEqual(process.returncode, 128 + signal.SIGTERM, stderr.decode())
            event = json.loads(report.read_text())
            self.assertEqual(event["exit_code"], -signal.SIGTERM)
            self.assertTrue(event["sampled_resources"]["sampler_stopped"])
            with self.assertRaises(ProcessLookupError):
                os.kill(int(ready.read_text()), 0)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
            if ready.exists():
                try:
                    os.kill(int(ready.read_text()), signal.SIGKILL)
                except ProcessLookupError:
                    pass

    def test_summary_keeps_sampled_tree_and_distinct_volume_pressure_separate(self):
        report = self.root / "events.jsonl"
        def event(started, initial, peak, available, rss, label):
            return {"phase": "embed", "kind": "command", "max_rss_kib": 5,
                    "sampled_resources": {"format": "otzaria-sampled-resources-v1", "started_unix_s": started,
                        "process_samples": 3, "peak_tree_rss_bytes": rss, "peak_processes": 4,
                        "filesystems": [{"device": "1:2", "labels": [label], "samples": 3,
                            "initial_used_bytes": initial, "peak_used_bytes": peak,
                            "min_available_bytes": available, "capacity_bytes": 1000,
                            "unexpected_private_path": "/private/secret"}]}}
        # Completion order can differ from start order during publication.
        rows = [event(20, 300, 400, 500, 2000, "work"), event(10, 100, 350, 600, 3000, "state"),
                {"phase": "embed", "kind": "command", "exit_code": 7, "sampled_resources": {"format": "broken"}}]
        report.write_text("\n".join(map(json.dumps, rows)))
        summary = metrics_summary.summarize(report)
        phase = summary["phases"]["embed"]
        self.assertEqual((phase["max_child_rss_kib"], phase["max_sampled_tree_rss_bytes"]), (5, 3000))
        self.assertEqual(phase["sampled_process_observations"], 6)
        self.assertEqual(phase["failures"], 1)
        self.assertEqual(summary["invalid_sampled_resource_events"], 1)
        volume = summary["sampled_filesystems"][0]
        self.assertEqual(volume["labels"], ["state", "work"])
        self.assertEqual((volume["min_available_bytes"], volume["max_used_growth_bytes"]), (500, 300))
        self.assertNotIn("/private", json.dumps(summary))


if __name__ == "__main__":
    unittest.main()
