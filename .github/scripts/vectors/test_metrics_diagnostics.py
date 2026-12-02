"""Bounded diagnostics and GitHub timing fixtures; never contacts GitHub."""
import contextlib
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

import metrics_summary as metrics


class JobTiming(unittest.TestCase):
    def setUp(self):
        self.environment = {"GITHUB_ACTIONS": "true", "GITHUB_REPOSITORY": "Otzaria/SeforimLibrary",
                            "GITHUB_RUN_ID": "123456", "GITHUB_RUN_ATTEMPT": "2", "GITHUB_JOB": "vectors",
                            "RUNNER_NAME": "actual-vector-runner", "GH_TOKEN": "never-persist-this"}
        self.job = {"id": 71, "name": "Embed, assemble, verify, validate and publish the vectors",
                    "runner_name": "actual-vector-runner", "created_at": "2026-11-30T10:00:00Z",
                    "started_at": "2026-11-30T10:02:03Z", "completed_at": None,
                    "steps": [{"name": "sensitive job metadata"}]}

    def response(self, jobs=None, total=None):
        rows = [self.job] if jobs is None else jobs
        return {"total_count": len(rows) if total is None else total, "jobs": rows}

    def collect(self, document, **changes):
        def api(arguments, **kwargs):
            kwargs["stdout"].write(json.dumps(document).encode())
            return SimpleNamespace(returncode=0)
        with mock.patch.dict(os.environ, {**self.environment, **changes}, clear=True), \
                mock.patch.object(metrics.subprocess, "run", side_effect=api) as call:
            result = metrics.github_job_timing()
        return result, call

    def test_selects_actual_vectors_job_and_keeps_only_timestamps_and_id(self):
        gate = dict(self.job, id=70, name="Classify release", created_at="2026-11-30T00:00:00Z")
        result, call = self.collect(self.response([gate, self.job]))
        self.assertTrue(result["available"])
        self.assertEqual(result["queue_seconds"], 123)
        self.assertEqual(set(result["job"]), {"id", "created_at", "started_at", "completed_at"})
        self.assertNotIn("runner", json.dumps(result))
        self.assertNotIn("never-persist-this", json.dumps(result))
        call.assert_called_once()
        arguments, keywords = call.call_args
        self.assertEqual(arguments[0][:4], ["gh", "api", "--method", "GET"])
        self.assertEqual(arguments[0][4], "repos/Otzaria/SeforimLibrary/actions/runs/123456/attempts/2/jobs?per_page=100")
        self.assertLessEqual(keywords["timeout"], 10)

    def test_api_omitted_created_at_is_unavailable_without_workflow_surrogate(self):
        row = dict(self.job)
        row.pop("created_at")
        document = self.response([row])
        document["created_at"] = "2026-11-29T00:00:00Z"  # cannot substitute workflow time
        result, _ = self.collect(document)
        self.assertFalse(result["available"])
        self.assertIsNone(result["queue_seconds"])
        self.assertEqual(result["reason"], "created_at_missing_from_job_api")
        self.assertEqual(result["job"]["id"], 71)

    def test_malformed_or_reversed_timestamps_are_not_queue_measurements(self):
        for change in ({"created_at": "yesterday"}, {"created_at": "2026-13-01T00:00:00Z"},
                       {"started_at": "2026-11-30T10:00:00"}, {"started_at": None},
                       {"started_at": "2026-11-30T09:00:00Z"},
                       {"completed_at": "2026-11-30T10:01:00Z"}):
            with self.subTest(change=change):
                result, _ = self.collect(self.response([dict(self.job, **change)]))
                self.assertFalse(result["available"])
                self.assertIsNone(result["queue_seconds"])

    def test_ambiguous_other_runner_or_truncated_job_lists_are_unavailable(self):
        cases = [self.response([self.job, dict(self.job, id=72)]), self.response([dict(self.job, runner_name="other")]),
                 self.response([dict(self.job, name=["invalid"])]), self.response(total=101)]
        for document in cases:
            with self.subTest(document=document):
                result, _ = self.collect(document)
                self.assertFalse(result["available"])

    def test_missing_or_invalid_environment_never_invokes_api(self):
        cases = [{}, dict(self.environment, GITHUB_ACTIONS="false"), dict(self.environment, GITHUB_RUN_ID="0"),
                 dict(self.environment, GITHUB_RUN_ATTEMPT="-1"), dict(self.environment, GITHUB_REPOSITORY="org/repo?token=secret"),
                 dict(self.environment, GITHUB_JOB="gate")]
        for environment in cases:
            with self.subTest(environment=environment), mock.patch.dict(os.environ, environment, clear=True), \
                    mock.patch.object(metrics.subprocess, "run") as call:
                self.assertFalse(metrics.github_job_timing()["available"])
                call.assert_not_called()

    def test_timeout_and_malformed_api_response_remain_optional(self):
        for failure in (subprocess.TimeoutExpired("gh", 8), FileNotFoundError("gh unavailable")):
            with self.subTest(failure=type(failure).__name__), mock.patch.dict(os.environ, self.environment, clear=True), \
                    mock.patch.object(metrics.subprocess, "run", side_effect=failure) as call:
                result = metrics.github_job_timing()
                self.assertFalse(result["available"])
                call.assert_called_once()
        result, _ = self.collect(["invalid response shape"])
        self.assertFalse(result["available"])

    def test_api_response_over_bound_is_not_parsed_or_retained(self):
        def oversized(arguments, **kwargs):
            kwargs["stdout"].write(b"x" * (metrics.MAX_METADATA_BYTES + 1))
            return SimpleNamespace(returncode=0)
        with mock.patch.dict(os.environ, self.environment, clear=True), \
                mock.patch.object(metrics.subprocess, "run", side_effect=oversized):
            result = metrics.github_job_timing()
        self.assertEqual(result["reason"], "response_exceeded_bound")
        self.assertIsNone(result["job"])


class DiagnosticSelection(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.work, self.out = self.root / "work", self.root / "diagnostics"
        self.family = self.work / "family"
        self.family.mkdir(parents=True)

    def write(self, relative, value):
        path = self.work / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value))
        return path

    def collect(self):
        with mock.patch.dict(os.environ, {"GITHUB_ACTIONS": "false"}), contextlib.redirect_stdout(io.StringIO()):
            metrics.main(["--work", str(self.work), "--metrics", str(self.root / "missing.jsonl"), "--out", str(self.out)])

    def test_nested_release_delta_and_only_selected_pilot_attempts_are_preserved(self):
        for name in ("release/validation.json", "release/gates.json", "delta/validation.json", "delta/validation-chain.json"):
            self.write("family/" + name, {"passed": False, "fixture": name})
        pilot = "family/retrieval-pilot/"
        for index in range(5):
            attempt = f"attempt-{index:032x}"
            self.write(pilot + attempt + "/scope.json", {"publication_eligible": False})
            self.write(pilot + attempt + "/retrieval.json", {"passed": index == 1})
            self.write(pilot + attempt + "/release/gates.json", {"passed": True})
            self.write(pilot + attempt + "/plan/books.json", ["do not copy plans"])
            os.utime(self.work / pilot / attempt, ns=(index + 1, index + 1))
        self.write(pilot + "capacity.json", {"passed": False})
        self.write(pilot + "receipt.json", {"format": "otzaria-retrieval-pilot-v1", "passed": True,
            "attempt": "attempt-" + f"{1:032x}", "binding": "a" * 64, "inputs": {"query_texts": ["private"]},
            "outputs": {"plan": "private"}, "counts": {"keys": 64}, "publication_eligible": False})
        self.write("family/retrieval-pilot-config.json", {"argv": ["private"]})
        self.collect()
        retained = self.out / pilot
        self.assertEqual({p.name for p in retained.iterdir() if p.is_dir()}, {f"attempt-{1:032x}", f"attempt-{4:032x}"})
        self.assertTrue((self.out / "family/delta/validation-chain.json").is_file())
        self.assertTrue((retained / "capacity.json").is_file())
        summary = json.loads((retained / "receipt-summary.json").read_text())
        self.assertNotIn("inputs", summary)
        self.assertNotIn("outputs", summary)
        self.assertFalse((self.out / "family/retrieval-pilot-config.json").exists())
        self.assertFalse(any(path.name == "books.json" for path in self.out.rglob("*")))

    def test_latest_recovery_reports_and_stripped_pin_context_keep_layout_without_argv(self):
        self.write("family/recovery-i8.old/release/validation.json", {"passed": False})
        self.write("family/recovery-i8.new/release/validation.json", {"passed": True})
        os.utime(self.family / "recovery-i8.old", ns=(1, 1))
        os.utime(self.family / "recovery-i8.new", ns=(2, 2))
        context = {"format": "otzaria-vector-context-v1", "values": {"passage": "a" * 64, "argv": "private arguments"},
                   "files": {"/private/checkout/pins.env": {"kind": "file", "sha256": "b" * 64, "size": 14}}}
        self.write("checkpoints/run-context.json", context)
        self.write("family/profile-context.json", context)
        self.write("family/worker-metrics.json", {"metrics": {"elapsed_s": 3}, "configuration": {"plan": "/private/plan"}})
        self.collect()
        self.assertTrue((self.out / "family/recovery-i8.new/release/validation.json").is_file())
        self.assertFalse((self.out / "family/recovery-i8.old").exists())
        stripped = json.loads((self.out / "checkpoints/run-context-digests.json").read_text())
        self.assertEqual(stripped["files"][0]["name"], "pins.env")
        self.assertEqual(stripped["pin_digests"], {"passage": "a" * 64})
        self.assertNotIn("private", json.dumps(stripped))
        self.assertNotIn("configuration", json.loads((self.out / "family/worker-metrics.json").read_text()))

    def test_repeat_collection_replaces_stale_diagnostics_and_never_follows_symlinks(self):
        self.out.mkdir()
        (self.out / "stale.json").write_bytes(b"x" * (33 << 20))
        outside = self.root / "outside"
        outside.mkdir()
        (outside / "validation.json").write_text('{"private":true}')
        (self.family / "release").symlink_to(outside, target_is_directory=True)
        self.write("family/estimate.json", {"bytes": 10})
        self.collect()
        self.assertFalse((self.out / "stale.json").exists())
        self.assertFalse((self.out / "family/release").exists())
        self.assertEqual((outside / "validation.json").read_text(), '{"private":true}')
        self.assertLessEqual(sum(path.stat().st_size for path in self.out.rglob("*") if path.is_file()), metrics.MAX_ARTIFACT_BYTES)

    def test_unsafe_output_cannot_replace_source_work(self):
        with mock.patch.dict(os.environ, {"GITHUB_ACTIONS": "false"}), contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit):
                metrics.main(["--work", str(self.work), "--metrics", str(self.root / "missing.jsonl"), "--out", str(self.work)])
        self.assertTrue(self.family.is_dir())

    def test_api_timeout_still_writes_failure_reports_and_summary(self):
        self.write("family/release/validation.json", {"passed": False, "skipped": []})
        environment = {"GITHUB_ACTIONS": "true", "GITHUB_REPOSITORY": "Otzaria/SeforimLibrary",
                       "GITHUB_RUN_ID": "123", "GITHUB_RUN_ATTEMPT": "1", "GITHUB_JOB": "vectors"}
        with mock.patch.dict(os.environ, environment, clear=True), \
                mock.patch.object(metrics.subprocess, "run", side_effect=subprocess.TimeoutExpired("gh", 8)) as call, \
                mock.patch.object(metrics.platform, "platform", return_value="Linux fixture"), \
                contextlib.redirect_stdout(io.StringIO()):
            metrics.main(["--work", str(self.work), "--metrics", str(self.root / "missing.jsonl"), "--out", str(self.out)])
        call.assert_called_once()
        report = json.loads((self.out / "run-metrics.json").read_text())
        self.assertEqual(report["github_job_timing"]["reason"], "api_timeout")
        self.assertTrue((self.out / "family/release/validation.json").exists())
        self.assertIn("Job queue time unavailable", (self.out / "summary.md").read_text())


if __name__ == "__main__":
    unittest.main()
