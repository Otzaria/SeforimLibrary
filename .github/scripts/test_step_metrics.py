import json
import os
import shutil
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
from unittest import mock
from pathlib import Path

SCRIPT = Path(__file__).with_name("step_metrics.py")
WORKFLOW = Path(__file__).parents[1] / "workflows" / "manual-generate-release.yml"
sys.path.insert(0, str(Path(__file__).parent))
import step_metrics  # noqa: E402


class StepMetricsTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.summary = self.tmp / "summary.md"
        self.env = {**os.environ, "RUNNER_TEMP": str(self.tmp), "GITHUB_STEP_SUMMARY": str(self.summary),
                    "GITHUB_RUN_ID": "123", "GITHUB_RUN_ATTEMPT": "1", "GITHUB_JOB": "build"}
        self.env.pop("JAVA_TOOL_OPTIONS", None)

    def run_cli(self, *args, script=SCRIPT, env=None):
        return subprocess.run([sys.executable, str(script), *args], env=env or self.env, cwd=self.tmp,
                              capture_output=True, text=True)

    def records_path(self, env=None):
        with mock.patch.dict(os.environ, env or self.env, clear=True):
            return step_metrics.records_path()

    def records(self, env=None):
        path = self.records_path(env)
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]

    def test_the_command_runs_unchanged_and_one_record_is_appended(self):
        child = "import sys; b = bytearray(64 << 20); print('hello from child'); sys.exit(3)"
        result = self.run_cli("run", "--name", "alloc", "--", sys.executable, "-c", child)
        self.assertEqual(result.returncode, 3, result.stderr)
        self.assertTrue(result.stdout.startswith("hello from child\n"), result.stdout)
        self.assertIn("metrics: alloc (compute) wall=", result.stdout)
        (record,) = self.records()
        self.assertEqual((record["name"], record["kind"], record["exit_code"]), ("alloc", "compute", 3))
        self.assertGreater(record["wall_s"], 0)
        self.assertGreaterEqual(record["max_rss_bytes"], 64 << 20)
        self.assertIsNone(record["jvms"])

    def test_the_command_sees_the_same_arguments_directory_stdin_and_environment(self):
        # phase1_checkpoint.py leaves this wrapper out of the Phase1 recipe because of this contract.
        child = ("import json, os, sys; "
                 "print(json.dumps([sys.argv[1:], os.getcwd(), sys.stdin.read(), dict(os.environ)]))")
        command = [sys.executable, "-c", child, "a b", "", "--jvm", "$X"]
        env = {**self.env, "JAVA_TOOL_OPTIONS": "-Da=b"}
        seen = []
        for wrapper in ([], [sys.executable, str(SCRIPT), "run", "--name", "same", "--jvm", "--"]):
            result = subprocess.run([*wrapper, *command], env=env, cwd=self.tmp, input="stdin bytes",
                                    capture_output=True, text=True, timeout=60)
            self.assertEqual(result.returncode, 0, result.stderr)
            seen.append(json.loads(result.stdout.splitlines()[0]))
        direct, wrapped = seen
        options = wrapped[3].pop("JAVA_TOOL_OPTIONS")
        self.assertRegex(options, r"^-Da=b -Xlog:gc:file=\S+/gc-%p\.log$")
        self.assertEqual(direct[3].pop("JAVA_TOOL_OPTIONS"), "-Da=b")
        self.assertEqual(wrapped, direct)

    # Like Gradle's client and its single-use daemon: the daemon does the work,
    # the client takes the result and exits without reaping the daemon, which
    # may still be stopping (argv[1]: seconds it lingers) or already gone but
    # unreaped (argv[2]: seconds the client lingers). Prints the daemon's pid.
    ORPHANING_CLIENT = textwrap.dedent("""\
        import os, subprocess, sys, time
        daemon = '''
        import os, sys, time
        heap = bytearray(96 << 20)
        start = time.process_time()
        while time.process_time() - start < 1.5:
            pass
        os.write(int(sys.argv[1]), b"r")
        time.sleep(float(sys.argv[2]))
        '''
        r, w = os.pipe()
        child = subprocess.Popen([sys.executable, "-c", daemon, str(w), sys.argv[1]], pass_fds=(w,),
                                 stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        print("daemon", child.pid, flush=True)
        os.close(w)
        os.read(r, 1)
        time.sleep(float(sys.argv[2]))
        os._exit(0)
        """)

    @unittest.skipUnless(sys.platform.startswith("linux"), "process-tree accounting is Linux-only")
    def test_a_descendant_orphaned_by_its_parent_still_counts(self):
        # Run 50295358837: a 98-minute Gradle generate-db was recorded as cpu=10.6s,
        # max_rss=133MiB — the client JVM only; the daemon that did the build was gone.
        for name, daemon_linger, client_linger in (("still-running", "5", "0"), ("exited-unreaped", "0", "0.5")):
            with self.subTest(name):
                result = self.run_cli("run", "--name", name, "--", sys.executable, "-c",
                                      self.ORPHANING_CLIENT, daemon_linger, client_linger)
                self.assertEqual(result.returncode, 0, result.stderr)
                daemon = int(result.stdout.split()[1])
                self.addCleanup(self.kill_quietly, daemon)
                record = [r for r in self.records() if r["name"] == name][0]
                self.assertGreaterEqual(record["cpu_user_s"] + record["cpu_system_s"], 1.4, record)
                self.assertGreaterEqual(record["max_rss_bytes"], 96 << 20, record)

    @staticmethod
    def kill_quietly(pid):
        try:
            os.kill(pid, 9)
        except OSError:
            pass

    @unittest.skipUnless(sys.platform.startswith("linux"), "process-tree accounting is Linux-only")
    def test_orphans_are_reaped_as_they_exit_and_never_waited_for(self):
        # An adopted orphan must not linger as a zombie while the command runs (a
        # `kill -0` poll would never see it end), and a detached descendant that
        # outlives the command neither delays the wrapper nor dies with it.
        script = textwrap.dedent("""\
            sh -c 'sleep 0.3 >/dev/null 2>&1 & echo $! > quick.pid'
            for _ in $(seq 100); do kill -0 "$(cat quick.pid)" 2>/dev/null || break; sleep 0.1; done
            kill -0 "$(cat quick.pid)" 2>/dev/null && exit 9
            sh -c 'sleep 60 >/dev/null 2>&1 & echo $! > slow.pid'
            """)
        started = time.monotonic()
        result = self.run_cli("run", "--name", "orphans", "--", "sh", "-c", script)
        elapsed = time.monotonic() - started
        self.assertEqual(result.returncode, 0, "an exited orphan stayed a zombie")
        slow = int((self.tmp / "slow.pid").read_text())
        self.addCleanup(self.kill_quietly, slow)
        self.assertLess(elapsed, 30)
        os.kill(slow, 0)  # still running after the wrapper returned
        (record,) = self.records()
        self.assertEqual(record["descendants_running_at_exit"], 1)
        self.assertEqual(record["measurement_errors"], [])

    def fake_process(self, pid, ppid, utime=0, stime=0, cutime=0, cstime=0, comm="x", hwm_kib=None, io=None):
        path = self.tmp / "proc" / str(pid)
        path.mkdir(parents=True)
        fields = ["S", ppid] + [0] * 9 + [utime, stime, cutime, cstime] + [0] * 30
        (path / "stat").write_text(f"{pid} ({comm}) " + " ".join(map(str, fields)))
        (path / "status").write_text("Name:\tx\n" + (f"VmHWM:\t {hwm_kib} kB\n" if hwm_kib else ""))
        if io:
            (path / "io").write_text(f"rchar: 1\nread_bytes: {io[0]}\nwrite_bytes: {io[1]}\n")

    def test_running_descendants_reads_only_the_tree_below_the_wrapper(self):
        proc = self.tmp / "proc"

        self.fake_process(100, 1)  # the wrapper
        self.fake_process(101, 100, utime=100, stime=10, cutime=200, cstime=20, comm="java) (x", hwm_kib=2048,
                          io=(4096, 8192))
        self.fake_process(102, 101, utime=5, stime=50, hwm_kib=4096)  # io unreadable, as for a setuid process
        self.fake_process(200, 1, utime=99999, hwm_kib=99999, io=(1, 1))  # not a descendant
        (proc / "self").mkdir()
        usage = step_metrics.running_descendants(100, proc)
        tick = os.sysconf("SC_CLK_TCK")
        self.assertEqual(usage["processes"], 2)
        self.assertAlmostEqual(usage["user_s"], 305 / tick)
        self.assertAlmostEqual(usage["system_s"], 80 / tick)
        self.assertEqual(usage["max_rss_bytes"], 4096 << 10)
        self.assertEqual((usage["read_bytes"], usage["write_bytes"], usage["unreadable"]), (4096, 8192, 1))

    def test_exit_during_snapshot_is_reaped_and_not_counted_twice(self):
        self.fake_process(101, 100, utime=200, hwm_kib=98304, io=(4096, 8192))
        proc = self.tmp / "proc"
        calls = []

        def reap():
            calls.append(True)
            if len(calls) == 2:  # daemon exited after the first snapshot
                shutil.rmtree(proc / "101")
                return True
            return False

        with mock.patch.object(step_metrics, "reap_exited", side_effect=reap):
            usage = step_metrics.running_descendants(100, proc)
        self.assertEqual(len(calls), 4)
        self.assertEqual(usage["processes"], 0)
        self.assertEqual(usage["user_s"], 0)
        self.assertEqual(usage["write_bytes"], 0)

    def test_snapshot_rejects_reaping_reparenting_and_pid_reuse(self):
        self.fake_process(101, 100, utime=10, io=(0, 0), hwm_kib=2048)
        proc = self.tmp / "proc"
        original = step_metrics._proc_usage(proc / "101" / "stat")
        for index, value in ((0, 1), (1, 12345), (2, "Z"), (5, 999)):
            with self.subTest(index=index):
                changed = list(original)
                changed[index] = value
                with mock.patch.object(step_metrics, "_proc_usage", side_effect=[original, tuple(changed)]):
                    with self.assertRaises(ProcessLookupError):
                        step_metrics._running_snapshot(100, proc)

    @unittest.skipUnless(sys.platform.startswith("linux"), "process-tree accounting is Linux-only")
    def test_daemon_exiting_between_wait_and_proc_scan_keeps_peak_rss(self):
        # Force the race deterministically: the daemon exits during the delay
        # after the command has been reaped but before /proc is scanned.
        script = textwrap.dedent("""\
            import sys, time
            sys.path.insert(0, sys.argv[1])
            import step_metrics
            snapshot = step_metrics.running_descendants
            def delayed_snapshot(*args, **kwargs):
                time.sleep(0.4)
                return snapshot(*args, **kwargs)
            step_metrics.running_descendants = delayed_snapshot
            sys.exit(step_metrics.main(sys.argv[2:]))
            """)
        result = subprocess.run(
            [sys.executable, "-c", script, str(SCRIPT.parent), "run", "--name", "exit-race", "--",
             sys.executable, "-c", self.ORPHANING_CLIENT, "0.1", "0"],
            env=self.env, cwd=self.tmp, capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, 0, result.stderr)
        (record,) = self.records()
        self.assertGreaterEqual(record["cpu_user_s"] + record["cpu_system_s"], 1.4, record)
        self.assertGreaterEqual(record["max_rss_bytes"], 96 << 20, record)
        self.assertEqual(record["descendants_running_at_exit"], 0)
        self.assertEqual(record["measurement_errors"], [])

    def test_normal_scheduler_state_changes_do_not_invalidate_snapshot(self):
        self.fake_process(101, 100, utime=10, io=(0, 0), hwm_kib=2048)
        proc = self.tmp / "proc"
        original = step_metrics._proc_usage(proc / "101" / "stat")
        scheduled = list(original)
        scheduled[2] = "R"
        with mock.patch.object(step_metrics, "_proc_usage", side_effect=[original, tuple(scheduled)]):
            usage = step_metrics._running_snapshot(100, proc)
        self.assertEqual(usage["processes"], 1)

    def test_snapshot_retries_are_bounded(self):
        with mock.patch.object(step_metrics, "reap_exited", return_value=False), \
                mock.patch.object(step_metrics, "_running_snapshot", side_effect=ProcessLookupError) as scan:
            with self.assertRaises(RuntimeError):
                step_metrics.running_descendants(100)
        self.assertEqual(scan.call_count, 3)

    def test_zombie_without_hwm_and_inherited_peak_rss_are_explicit(self):
        self.fake_process(101, 100, cutime=200, io=(0, 0))
        usage = step_metrics._running_snapshot(100, self.tmp / "proc")
        self.assertEqual(usage["unreadable"], 1)
        self.assertEqual(usage["inherited_rss_unknown"], 1)

    def test_rusage_is_read_after_snapshot_reaping(self):
        usage = dict(processes=0, user_s=0, system_s=0, max_rss_bytes=0,
                     read_bytes=0, write_bytes=0, unreadable=0, inherited_rss_unknown=0)
        events = []
        before = mock.Mock(ru_utime=0, ru_stime=0, ru_inblock=0, ru_oublock=0)
        after = mock.Mock(ru_utime=2, ru_stime=1, ru_maxrss=98304, ru_inblock=8, ru_oublock=16)

        def snapshot(_pid):
            events.append("snapshot")
            return usage

        def rusage(_who):
            events.append("rusage")
            return after

        with mock.patch.object(step_metrics.sys, "platform", "linux"), \
                mock.patch.object(step_metrics, "running_descendants", side_effect=snapshot), \
                mock.patch.object(step_metrics.resource, "getrusage", side_effect=rusage):
            record = step_metrics.measure_record("race", "compute", ["x"], 0, 1, 0, before,
                                                 None, None, None, None, [], [])
        self.assertEqual(events, ["snapshot", "rusage"])
        self.assertEqual(record["cpu_user_s"], 2)
        self.assertEqual(record["max_rss_bytes"], 96 << 20)
        self.assertEqual(record["disk_write_bytes"], 8192)

    def test_a_platform_without_a_child_subreaper_says_what_is_not_counted(self):
        with mock.patch.object(step_metrics.sys, "platform", "darwin"):
            self.assertEqual(step_metrics.adopt_orphans(),
                             "orphaned descendants not counted (no child subreaper on this OS)")

    def test_exit_status_follows_bash_for_signals_and_missing_commands(self):
        killed = self.run_cli("run", "--name", "killed", "--", sys.executable, "-c",
                              "import os, signal; os.kill(os.getpid(), signal.SIGTERM)")
        self.assertEqual(killed.returncode, 143)
        missing = self.run_cli("run", "--name", "missing", "--", str(self.tmp / "no-such-command"))
        self.assertEqual(missing.returncode, 127)
        self.assertNotIn("Traceback", missing.stderr)
        self.assertEqual([r["name"] for r in self.records()], ["killed"])

    def test_jvm_mode_adds_gc_logging_and_keeps_existing_tool_options(self):
        env = {**self.env, "JAVA_TOOL_OPTIONS": "-Djavax.net.ssl.trustStore=/x"}
        result = self.run_cli("run", "--name", "jvm", "--jvm", "--", sys.executable, "-c",
                              "import os; print(os.environ['JAVA_TOOL_OPTIONS'])", env=env)
        self.assertEqual(result.returncode, 0, result.stderr)
        options = result.stdout.splitlines()[0]
        self.assertTrue(options.startswith("-Djavax.net.ssl.trustStore=/x -Xlog:gc:file="), options)
        self.assertTrue(options.endswith("/gc-%p.log"), options)
        self.assertIn(str(self.records_path().parent / "step-metrics-gc"), options)
        (record,) = self.records()
        # No JVM ran, so the missing GC log is an explicit measurement error.
        self.assertEqual(record["jvms"], [])
        self.assertIn("gc: no -Xlog:gc file was written", record["measurement_errors"])

    @unittest.skipIf(shutil.which("java") is None, "java unavailable")
    def test_a_real_jvm_gc_log_is_summarised(self):
        source = self.tmp / "Alloc.java"
        source.write_text(textwrap.dedent("""
            public class Alloc {
                public static void main(String[] args) {
                    long sum = 0;
                    for (int i = 0; i < 400; i++) { byte[] b = new byte[1 << 20]; sum += b.length; }
                    System.out.println(sum);
                }
            }"""), encoding="utf-8")
        result = self.run_cli("run", "--name", "real-jvm", "--jvm", "--", "java", "-Xmx64m", str(source))
        self.assertEqual(result.returncode, 0, result.stderr)
        (record,) = self.records()
        (jvm,) = record["jvms"]
        self.assertIsNotNone(jvm["collector"])
        self.assertGreater(jvm["pauses"], 0)
        self.assertGreater(jvm["peak_heap_capacity_bytes"], 0)
        expected = [] if sys.platform.startswith("linux") else [
            "orphaned descendants not counted (no child subreaper on this OS)"]
        self.assertEqual(record["measurement_errors"], expected)

    def test_gc_log_parsing(self):
        log = self.tmp / "gc-42.log"
        log.write_text(
            "[0.004s][info][gc] Using G1\n"
            "[1.2s][info][gc] GC(0) Pause Young (Normal) (G1 Evacuation Pause) 512M->128M(2048M) 12.500ms\n"
            "[3.4s][info][gc] GC(1) Concurrent Mark Cycle 80.000ms\n"
            "[5.6s][info][gc] GC(2) Pause Full (G1 Compaction Pause) 3G->1G(4G) 900.250ms\n", encoding="utf-8")
        summary = step_metrics.gc_summary(log)
        self.assertEqual(summary["collector"], "G1")
        self.assertEqual((summary["pauses"], summary["full_pauses"]), (2, 1))
        self.assertAlmostEqual(summary["pause_total_ms"], 912.75)
        self.assertEqual(summary["peak_heap_used_bytes"], 3 << 30)
        self.assertEqual(summary["peak_heap_capacity_bytes"], 4 << 30)

    def test_jvm_main_class_never_exposes_arguments(self):
        name = step_metrics.jvm_main_class
        self.assertEqual(name(["java", "-Xmx13g", "-cp", "/a:/b", "io.x.GenerateLinesKt", "secret"]),
                         "io.x.GenerateLinesKt")
        self.assertEqual(name(["java", "-jar", "/opt/gradle/lib/launcher.jar", "--token"]), "launcher.jar")
        self.assertIsNone(name(["java", "@/tmp/argfile"]))

    def test_sampler_failure_never_fails_the_command_and_is_reported(self):
        isolated = self.tmp / "isolated"
        isolated.mkdir()
        shutil.copy(SCRIPT, isolated / "step_metrics.py")  # no vectors/resource_sampler.py beside it
        result = self.run_cli("run", "--name", "nosampler", "--", sys.executable, "-c", "pass",
                              script=isolated / "step_metrics.py")
        self.assertEqual(result.returncode, 0, result.stderr)
        (record,) = self.records()
        self.assertIn("sampler start: ModuleNotFoundError", record["measurement_errors"])
        summary = self.run_cli("summary")
        self.assertEqual(summary.returncode, 0)
        self.assertIn("::warning::step metrics: nosampler: sampler start: ModuleNotFoundError", summary.stdout)
        text = self.summary.read_text(encoding="utf-8")
        self.assertIn("**Measurement warnings (the build outcome is unaffected):**", text)
        self.assertIn("| nosampler | compute | 0 |", text)

    def test_spans_and_summary_are_robust(self):
        self.assertEqual(self.run_cli("begin", "--name", "publish-upload").returncode, 0)
        self.assertEqual(self.run_cli("end", "--name", "publish-upload", "--kind", "network").returncode, 0)
        self.assertEqual(self.run_cli("begin", "--name", "publish-verify").returncode, 0)
        with self.records_path().open("a", encoding="utf-8") as stream:
            stream.write("not json\n")
        result = self.run_cli("summary")
        self.assertEqual(result.returncode, 0)
        text = self.summary.read_text(encoding="utf-8")
        self.assertIn("| publish-upload | network | 0 |", text)
        self.assertIn("span publish-verify began but never ended", text)
        self.assertIn("1 unreadable record line(s)", text)
        # Nothing to summarise and no summary file is still not a failure.
        env = {**self.env, "RUNNER_TEMP": str(self.tmp / "empty")}
        env.pop("GITHUB_STEP_SUMMARY")
        (self.tmp / "empty").mkdir()
        self.assertEqual(self.run_cli("summary", env=env).returncode, 0)
        # A missing begin is a warning, not a failure.
        missing = self.run_cli("end", "--name", "never-begun")
        self.assertEqual(missing.returncode, 0)
        self.assertIn("::warning::step metrics: never-begun: span not recorded", missing.stdout)

    def test_runs_attempts_and_jobs_are_isolated_in_the_same_runner_temp(self):
        environments = [
            {**self.env, "GITHUB_RUN_ID": "123", "GITHUB_RUN_ATTEMPT": "1"},
            {**self.env, "GITHUB_RUN_ID": "124", "GITHUB_RUN_ATTEMPT": "1"},
            {**self.env, "GITHUB_RUN_ID": "123", "GITHUB_RUN_ATTEMPT": "2"},
            {**self.env, "GITHUB_RUN_ID": "123", "GITHUB_RUN_ATTEMPT": "1", "GITHUB_JOB": "other-job"},
        ]
        # A previous attempt can leave an open span and a previous implementation's
        # shared log behind. Neither should appear in another scope's summary.
        self.assertEqual(self.run_cli("begin", "--name", "old-open-span", env=environments[0]).returncode, 0)
        (self.tmp / "step-metrics.jsonl").write_text("not json\n", encoding="utf-8")
        paths = set()
        for index, env in enumerate(environments):
            name = f"scope-{index}"
            result = self.run_cli("run", "--name", name, "--", sys.executable, "-c", "pass", env=env)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual([record["name"] for record in self.records(env)], [name])
            paths.add(self.records_path(env))
            summary = self.tmp / f"summary-{index}.md"
            result = self.run_cli("summary", env={**env, "GITHUB_STEP_SUMMARY": str(summary)})
            self.assertEqual(result.returncode, 0, result.stderr)
            text = summary.read_text(encoding="utf-8")
            self.assertIn(f"| {name} |", text)
            for other in range(len(environments)):
                if other != index:
                    self.assertNotIn(f"scope-{other}", text)
            self.assertNotIn("unreadable record", text)
            self.assertEqual("old-open-span" in text, index == 0)
        self.assertEqual(len(paths), len(environments))
        # An end in the new attempt must not consume an old attempt's begin.
        result = self.run_cli("end", "--name", "old-open-span", env=environments[2])
        self.assertIn("span not recorded", result.stdout)
        result = self.run_cli("end", "--name", "old-open-span", env=environments[0])
        self.assertNotIn("span not recorded", result.stdout)

    def test_local_cli_keeps_a_shared_log_across_invocations_outside_actions(self):
        env = {key: value for key, value in self.env.items()
               if key not in ("GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT", "GITHUB_JOB")}
        self.assertEqual(self.records_path(env), self.tmp / "step-metrics.jsonl")
        self.assertEqual(self.run_cli("begin", "--name", "local-span", env=env).returncode, 0)
        self.assertEqual(self.run_cli("end", "--name", "local-span", env=env).returncode, 0)
        result = self.run_cli("run", "--name", "local-run", "--", sys.executable, "-c", "pass", env=env)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual([record["name"] for record in self.records(env)], ["local-span", "local-run"])

    def test_invalid_scope_never_escapes_runner_temp_or_changes_command_exit_status(self):
        for key, value in (("GITHUB_RUN_ID", "../other"), ("GITHUB_RUN_ATTEMPT", "../other"),
                           ("GITHUB_JOB", "../other")):
            env = {**self.env, key: value}
            with mock.patch.dict(os.environ, env, clear=True):
                with self.assertRaises(ValueError):
                    step_metrics.records_path()
            result = self.run_cli("run", "--name", "invalid-scope", "--", sys.executable,
                                  "-c", "import sys; sys.exit(3)", env=env)
            self.assertEqual(result.returncode, 3, result.stderr)
            self.assertIn("record lost (ValueError)", result.stdout)

    def test_the_release_job_measures_its_heavy_commands_and_waits_separately(self):
        workflow = WORKFLOW.read_text(encoding="utf-8")
        run = "python3 .pipeline-control/.github/scripts/step_metrics.py run"
        for name, flags in (("generate-db", "--jvm"), ("dump-lines-snapshot", "--jvm"),
                            ("phase2-linker-links", "--jvm"), ("compact-db", "--jvm"),
                            ("compress-lines-snapshot", ""), ("qa-full-db", ""), ("full-db-finish-wait", "--kind wait"),
                            ("stage-freeze-descriptors", ""), ("relink-child-wait", "--kind wait"),
                            ("early-upload-wait", "--kind wait")):
            self.assertIn(f"{run} --name {name} {flags}".rstrip() + " --", workflow, name)
        self.assertIn('step_metrics.py" run --name upload-lines-snapshot --kind network --',
                      WORKFLOW.parents[1].joinpath("scripts/snapshot_release.sh").read_text(encoding="utf-8"))
        self.assertIn("step_metrics.py end --name publish-upload --kind network", workflow)
        summary = workflow.split("      - name: Summarise step metrics\n", 1)[1].split("\n      - ", 1)[0]
        self.assertIn("if: always()", summary)
        self.assertIn("continue-on-error: true", summary)
        self.assertIn("step_metrics.py summary", summary)


if __name__ == "__main__":
    unittest.main()
