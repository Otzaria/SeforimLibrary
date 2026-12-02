import contextlib
import io
import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import benchmark_pipeline as benchmark
import publication_policy


class PipelineExperiments(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.input = self.root / "source.bin"
        self.input.write_bytes(bytes(range(256)) * 8192)
        self.scratch = self.root / "scratch"
        self.receipt = self.root / "benchmark.json"
        self.argv = ["--input", str(self.input), "--scratch", str(self.scratch), "--output", str(self.receipt),
                     "--max-sample-mib", "1", "--min-free-mib", "0"]

    def test_bounded_real_storage_sample_is_verified_source_untouched_and_temps_removed(self):
        before = self.input.read_bytes(), benchmark.signature(self.input)
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(benchmark.main([*self.argv, "--skip-compression"]), 0)
        report = json.loads(self.receipt.read_text())
        body = report["body"]
        self.assertEqual(report["seal"], benchmark.digest(body))
        self.assertEqual(body["source"]["sample_bytes"], 1 << 20)
        self.assertEqual(body["cold_cache_status"], "not_measured")
        self.assertEqual(body["status"], "complete")
        self.assertEqual(before, (self.input.read_bytes(), benchmark.signature(self.input)))
        self.assertEqual(list(self.scratch.iterdir()), [])
        points = {p["operation"]: p for p in body["points"]}
        self.assertEqual(points["sequential_read"]["repeats"], 3)
        self.assertEqual(points["copy"]["repeats"], 3)
        for row in body["runs"]:
            if row["operation"] == "reflink":
                self.assertIn(row["status"], ("complete", "unsupported"))

    @unittest.skipUnless(shutil.which("zstd"), "zstd required for actual round-trip experiment")
    def test_real_compression_roundtrip_and_measured_network_cost(self):
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(benchmark.main([*self.argv, "--zstd-level", "1", "--zstd-threads", "1",
                              "--measured-upload-bytes-per-second", "1000000", "--upload-measurement-reference", "fixture-network-measurement",
                              "--measured-download-bytes-per-second", "2000000", "--download-measurement-reference", "fixture-download-measurement"]), 0)
        body = json.loads(self.receipt.read_text())["body"]
        points = [p for p in body["points"] if p["operation"] == "zstd"]
        self.assertEqual(len(points), 1)
        point = points[0]
        self.assertEqual(point["repeats"], 3)
        self.assertAlmostEqual(point["estimated_compress_and_upload_s"], point["median_wall_s"] + point["compressed_bytes"] / 1e6)
        self.assertAlmostEqual(point["estimated_download_and_decompress_s"], point["median_decompress_s"] + point["compressed_bytes"] / 2e6)
        self.assertEqual(list(self.scratch.iterdir()), [])

    def test_missing_network_evidence_invalid_repeat_or_source_overwrite_refused(self):
        for extra in (["--repeats", "2"], ["--measured-upload-bytes-per-second", "100"],
                      ["--output", str(self.input)], ["--sample-offset", str(3 << 20)]):
            with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                benchmark.main([*self.argv, *extra])

    def test_first_observation_or_failed_roundtrip_cannot_become_warm_measurement(self):
        row = {"scratch": "/fixture", "operation": "copy", "wall_s": 1.0, "cpu_s": 0.1, "status": "complete",
               "cache_state": "after_one_complete_read"}
        self.assertEqual(benchmark.summarize([row, row, dict(row, cache_state="first_observation_uncontrolled")]), [])
        self.assertEqual(benchmark.summarize([row, row, dict(row, status="failed")]), [])
        self.assertEqual(benchmark.summarize([row, row, row])[0]["median_wall_s"], 1.0)


class PublicationPolicy(unittest.TestCase):
    release = {"format": "otzaria-vectors-release", "formatVersion": 1, "kind": "base"}

    def test_current_clients_always_keep_base_even_with_unreviewed_capability_claims(self):
        for capabilities in (None, {"verified": True, "supportsDeltaOnly": True, "catalogVersion": 99}):
            result = publication_policy.evaluate(self.release, 1000, 100, capabilities=capabilities)
            self.assertTrue(result["keep_full_base"])
            self.assertFalse(result["delta_only_allowed"])
            self.assertEqual(result["uploaded_artifact_bytes"], 1100)
            self.assertNotIn("estimated_current_upload_s", result)

    def test_economic_estimate_is_explicitly_hypothetical_and_needs_measurement_reference(self):
        got = publication_policy.evaluate(self.release, 1000, 100, 100, "measured network run")
        self.assertEqual(got["estimated_current_upload_s"], 11)
        self.assertEqual(got["hypothetical_delta_only_upload_s"], 1)
        self.assertEqual(got["hypothetical_upload_s_saved"], 10)
        with self.assertRaises(ValueError):
            publication_policy.evaluate(self.release, 1000, 100, 100)

    def test_delta_only_or_unknown_release_schema_cannot_be_published(self):
        for changes in ({"kind": "delta"}, {"formatVersion": 2}, {"formatVersion": True}):
            with self.assertRaises(ValueError):
                publication_policy.evaluate(dict(self.release, **changes), 1000)

    def test_delta_only_request_fails_with_a_reviewable_policy_receipt(self):
        with tempfile.TemporaryDirectory() as folder:
            release, receipt = Path(folder) / "release.json", Path(folder) / "policy.json"
            release.write_text(json.dumps(self.release))
            original = release.read_bytes()
            with contextlib.redirect_stdout(io.StringIO()):
                code = publication_policy.main(["--release-manifest", str(release), "--base-bytes", "1000",
                                                "--output", str(receipt), "--request-delta-only"])
            self.assertEqual(code, 2)
            self.assertEqual(release.read_bytes(), original)
            self.assertFalse(json.loads(receipt.read_text())["delta_only_allowed"])


if __name__ == "__main__":
    unittest.main()
