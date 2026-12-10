"""Behavioral coverage for bounded worker performance changes, without a GPU/model."""
import contextlib
import hashlib
import io
import json
import math
from pathlib import Path
import sys
import tempfile
import types
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import benchmark_worker
import embed_worker
import gpu_autotune
import model_package
import vector_shard as vs
import worker_metrics
import worker_policy
from test_worker_session import SessionFixture, family

try:
    import numpy as np
except ImportError:
    np = None


@unittest.skipIf(np is None, "NumPy is not installed")
class MatrixContracts(unittest.TestCase):
    def test_noncontiguous_big_endian_rows_keep_little_endian_bytes(self):
        rng = np.random.default_rng(442)
        m = rng.standard_normal((31, 8)).astype(np.float32)
        m /= np.linalg.norm(m, axis=1, keepdims=True)
        m = m.astype(">f4")[::2]
        self.assertFalse(m.flags.c_contiguous)
        self.assertEqual(bytes(vs.matrix_buffer(m, 8)), m.astype("<f4").tobytes())

    def test_random_vectors_and_tolerance_edges_match_scalar_reference(self):
        rng = np.random.default_rng(14)
        vectors = rng.standard_normal((257, 384)).astype(np.float32)
        vectors /= np.linalg.norm(vectors, axis=1, keepdims=True)
        expected = b"".join(vs.vector_bytes(v, 384) for v in vectors)
        self.assertEqual(bytes(vs.matrix_buffer(vectors, 384, block_rows=7)), expected)
        for norm in (0.9989, 0.999, 0.9991, 1.0009, 1.001, 1.0011, math.inf, math.nan):
            values = np.zeros((1, 4), dtype=np.float32)
            values[0, 0] = norm
            outcomes = []
            for operation in (lambda: vs.vector_bytes(values[0], 4), lambda: vs.matrix_buffer(values, 4)):
                try:
                    operation()
                    outcomes.append(True)
                except vs.ContractError:
                    outcomes.append(False)
            self.assertEqual(outcomes[0], outcomes[1], norm)


@unittest.skipIf(np is None, "NumPy is not installed")
class PrefetchContracts(SessionFixture):
    def test_bounded_prefetch_preserves_bytes_and_short_tail(self):
        def prepare(texts):
            return [[int(t.rsplit(" ", 1)[1])] for t in texts]

        def embed(ids):
            values = np.array([[1, x[0] / 2000, 0, 0] for x in ids], dtype=np.float32)
            return values / np.linalg.norm(values, axis=1, keepdims=True)
        hashes = []
        for depth in (0, 1, 2):
            metrics = worker_metrics.Metrics()
            result = vs.write_shard(self.plan, self.root / f"prefetch-{depth}", 7, 1179, embed,
                                    {"ep": "cpu", "mode": "onnxruntime"}, chunk=99,
                                    max_chunk_bytes=200, prefetch_chunks=depth,
                                    prepare_batch=prepare, metrics=metrics)
            self.assertEqual(result["records"], 1179)
            self.assertEqual(metrics.report()["counts"]["records"], 1179)
            hashes.append((result["vectors_sha256"], result["keys_sha256"]))
        self.assertEqual(len(set(hashes)), 1)

    def test_producer_failure_never_commits_manifest_or_leaves_threads_running(self):
        calls = 0

        def prepare(texts):
            nonlocal calls
            calls += 1
            if calls == 3:
                raise RuntimeError("tokenizer failure")
            return texts

        with self.assertRaisesRegex(RuntimeError, "tokenizer failure"):
            vs.write_shard(self.plan, self.root / "failed", 0, 1200,
                           lambda texts: [[1, 0, 0, 0]] * len(texts), {"ep": "cpu", "mode": "onnxruntime"},
                           chunk=10, prefetch_chunks=2, prepare_batch=prepare)
        self.assertFalse((self.root / "failed" / vs.SHARD_MANIFEST_FILE).exists())
        import threading
        self.assertFalse(any(t.name.startswith("vector-plan-reader") for t in threading.enumerate()))

    def test_byte_budget_is_enforced_before_inference(self):
        embed = mock.Mock()
        with self.assertRaisesRegex(vs.ContractError, "byte budget"):
            vs.write_shard(self.plan, self.root / "too-large", 0, 1, embed,
                           {"ep": "cpu", "mode": "onnxruntime"}, max_chunk_bytes=2)
        embed.assert_not_called()


class ResourceContracts(unittest.TestCase):
    def test_effective_cpu_and_explicit_memory_budgets_bound_sessions(self):
        with mock.patch.object(worker_metrics, "available_cpus", return_value=16), \
                mock.patch.object(worker_metrics, "available_memory_bytes", return_value=20 << 30):
            procs, threads, receipt = worker_metrics.process_budget(8, 2, 1 << 30, 4096)
            self.assertEqual((procs, threads), (1, 2))
            self.assertEqual(receipt["estimated_session_bytes"], 3 << 30)
        with mock.patch.object(worker_metrics, "available_cpus", return_value=3), \
                mock.patch.object(worker_metrics, "available_memory_bytes", return_value=None):
            self.assertEqual(worker_metrics.process_budget(8, 2, 100)[0:2], (1, 2))
            self.assertEqual(worker_metrics.process_budget(8, 16, 100)[0:2], (1, 3))

    def test_insufficient_memory_fails_before_starting_a_model(self):
        with mock.patch.object(worker_metrics, "available_memory_bytes", return_value=1 << 20):
            with self.assertRaisesRegex(ValueError, "memory budget"):
                worker_metrics.process_budget(8, 2, 1 << 20)

    def test_affinity_and_cgroup_cpu_quota_both_apply(self):
        with mock.patch.object(worker_metrics.os, "sched_getaffinity", return_value=set(range(16)), create=True), \
                mock.patch.object(worker_metrics.Path, "read_text", return_value="250000 100000"):
            self.assertEqual(worker_metrics.available_cpus(), 3)

    def test_driver_cpu_cap_cannot_increase_observed_capacity(self):
        with mock.patch.object(worker_metrics.os, "sched_getaffinity", return_value=set(range(16)), create=True), \
                mock.patch.object(worker_metrics.Path, "read_text", return_value="250000 100000"):
            for configured, expected in (("2", 2), ("20", 3)):
                with mock.patch.dict(worker_metrics.os.environ, {"OTZARIA_VECTOR_THREADS": configured}):
                    self.assertEqual(worker_metrics.available_cpus(), expected)
            for bad in ("0", "-1", "no"):
                with mock.patch.dict(worker_metrics.os.environ, {"OTZARIA_VECTOR_THREADS": bad}):
                    with self.assertRaisesRegex(ValueError, "positive integer"):
                        worker_metrics.available_cpus()

    def test_overlapped_tokenization_reserves_capacity_but_serial_stages_do_not(self):
        with mock.patch.object(worker_metrics, "available_cpus", return_value=16), \
                mock.patch.object(worker_metrics, "available_memory_bytes", return_value=None):
            depth, threads, environment = worker_metrics.host_thread_environment(2)
            self.assertEqual((depth, threads), (2, 2))
            self.assertEqual(environment["OPENBLAS_NUM_THREADS"], "1")
            procs, intra, receipt = worker_metrics.process_budget(8, 2, 100, reserved_threads=threads)
            self.assertEqual((procs, intra), (7, 2))
            self.assertEqual(receipt["reserved_overlapped_host_threads"], 2)
            self.assertEqual(worker_metrics.host_thread_environment(0)[1], 4)
            self.assertEqual(worker_metrics.process_budget(8, 2, 100)[:2], (8, 2))
        with mock.patch.object(worker_metrics, "available_cpus", return_value=1):
            self.assertEqual(worker_metrics.host_thread_environment(2)[:2], (0, 1))


class PolicyContracts(unittest.TestCase):
    def receipt(self):
        rows = []
        for backend, small, large in (("cpu", 100, 1000), ("gpu", 20, 100)):
            for count, seconds in ((1000, small), (10000, large)):
                for repeat in range(3):
                    rows.append({"backend": backend, "records": count, "configuration": {},
                                 "wall_s": seconds + repeat, "status": "complete", "quality_passed": True})
        body = {"format": "otzaria-worker-benchmark", "version": 1, "identity": {"test": 1}, "runs": rows}
        return {"body": body, "seal": worker_policy.digest(body)}

    def test_selects_only_matching_within_range_measured_backends(self):
        receipt = self.receipt()
        got = worker_policy.choose(receipt, {"test": 1}, 5000)
        self.assertEqual((got["backend"], got["measured"]), ("gpu", True))
        self.assertEqual(worker_policy.choose(receipt, {"test": 2}, 5000)["measured"], False)
        self.assertFalse(worker_policy.choose(receipt, {"test": 1}, 20000)["measured"])
        receipt["body"]["runs"][0]["wall_s"] = 0
        self.assertFalse(worker_policy.choose(receipt, {"test": 1}, 5000)["measured"])

    def test_never_selects_uncertifiable_gpu_or_pardes_gpu(self):
        self.assertEqual(worker_policy.choose(None, None, 100, cpu_limit=1)["backend"], "cpu")
        self.assertEqual(worker_policy.choose(self.receipt(), {"test": 1}, 5000, model_kind="pardesqa491")["backend"], "cpu")

    def test_insufficient_failed_and_malformed_measurements_are_not_policy_points(self):
        rows = self.receipt()["body"]["runs"][:2]
        self.assertEqual(worker_policy.summarize(rows), [])
        self.assertEqual(worker_policy.summarize([None, {}, {"status": "failed"}]), [])
        rows = self.receipt()["body"]["runs"][:3]
        rows[0]["wall_s"] = math.nan
        self.assertEqual(worker_policy.summarize(rows), [])

    def test_policy_receipt_cannot_supply_unknown_or_invalid_worker_switches(self):
        for config in ({"cpu_procs": True}, {"cpu_threads": 0}, {"prefetch_chunks": 3}, {"out": "/replace"},
                       {"mode": "int8"}, {"autotune": True}):
            self.assertFalse(worker_policy.valid_configuration("cpu", config))
            self.assertFalse(worker_policy.valid_configuration("gpu", config))
        self.assertTrue(worker_policy.valid_configuration("gpu", {"mode": "mixed", "max_batch": 32, "prefetch_chunks": 0}))


class QualificationContracts(unittest.TestCase):
    @staticmethod
    def row(config=None, **changes):
        return {"config": config or ["mixed", 32768, 256, "eager"], "samples": 1000,
                "seconds": 1.0, "min_cosine": 1.0, "max_abs": 0.0, "peak_bytes": 100,
                "memory_safe": True, **changes}

    def test_nonfinite_unsafe_or_inaccurate_candidates_cannot_be_selected(self):
        for change in ({"seconds": math.nan}, {"min_cosine": 0.99}, {"max_abs": 0.01},
                       {"memory_safe": False}, {"samples": 999}, {"peak_bytes": math.inf}):
            self.assertFalse(gpu_autotune.qualified(self.row(**change)))
        with self.assertRaisesRegex(ValueError, "original configuration"):
            gpu_autotune.select_report([self.row(min_cosine=0.9), self.row()])

    def test_oom_retry_never_changes_precision_or_kernel_without_qualification(self):
        current = ["mixed", 32768, 256, "eager"]
        smaller = ["mixed", 16384, 128, "eager"]
        tuning = {"qualified_configs": [self.row(current), self.row(smaller),
                    self.row(["fp32", 8192, 64, "eager"]), self.row(["mixed", 8192, 64, "sdpa"])]}
        self.assertEqual(gpu_autotune.smaller_qualified(tuning, current), smaller)
        self.assertIsNone(gpu_autotune.smaller_qualified(tuning, smaller))


@unittest.skipIf(np is None, "NumPy is not installed")
class ExactCpuSession(SessionFixture):
    def test_cpu_pool_is_reused_across_atomic_shards_and_needs_no_parity(self):
        self.write_queue()
        (self.root / model_package.DEFAULT_GRAPH).write_bytes(b"fake graph")
        (self.root / model_package.TOKENIZER_FILE).write_text("{}")
        starts, calls = [], []

        class Pool:
            def __init__(self, *args, **kwargs):
                starts.append(kwargs)
            def __enter__(self):
                return self
            def __exit__(self, *args):
                pass
            def embed(self, ids):
                calls.extend(ids)
                return np.tile(np.array([[1, 0, 0, 0]], dtype=np.float32), (len(ids), 1))

        reference = types.SimpleNamespace(version=lambda: "stand-in", load_tokenizer=lambda *a:
            types.SimpleNamespace(encode_batch=lambda texts, **k: [types.SimpleNamespace(ids=[len(t)]) for t in texts]))
        receipt = self.root / "metrics.json"
        with mock.patch.dict(sys.modules, {"reference": reference, "onnx_cpu_worker": types.SimpleNamespace(ExactOnnxPool=Pool)}), \
                mock.patch.object(model_package, "check_family"), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            rc = embed_worker.main(["--plan", str(self.plan), "--shard-jobs", str(self.queue),
                                    "--model-dir", str(self.root), "--device", "cpu", "--exact-cpu",
                                    "--chunk", "100", "--prefetch-chunks", "2", "--timings-json", str(receipt)])
        self.assertEqual(rc, 0)
        self.assertEqual(len(starts), 1)
        self.assertEqual(len(calls), 1200)
        for job in self.jobs:
            manifest = json.loads((Path(job["out"]) / vs.SHARD_MANIFEST_FILE).read_text())
            self.assertNotIn("parity", manifest)
            self.assertTrue(manifest["worker"]["one_text_per_call"])
            self.assertEqual(manifest["worker"]["ep"], "cpu")
        summary = json.loads(receipt.read_text())
        self.assertEqual(summary["status"], "complete")
        self.assertEqual(summary["metrics"]["counts"]["pool_starts"], 1)
        self.assertIn("cpu_pool_session_startup", summary["metrics"]["phase_seconds"])

    def test_failure_receipt_is_written_without_claiming_completed_work(self):
        receipt = self.root / "failure.json"
        with self.assertRaises(vs.ContractError):
            embed_worker.main(["--plan", str(self.plan), "--out", str(self.root / "unused"),
                               "--model-dir", str(self.root), "--timings-json", str(receipt)])
        result = json.loads(receipt.read_text())
        self.assertEqual(result["status"], "failed")
        self.assertIn("error", result)
        self.assertFalse((self.root / "unused" / vs.SHARD_MANIFEST_FILE).exists())


class BenchmarkContracts(SessionFixture):
    def test_benchmark_runs_matched_samples_three_times_and_seals_only_valid_results(self):
        output = self.root / "benchmark.json"

        def child(command, **kwargs):
            def argument(name):
                return Path(command[command.index(name) + 1])
            self.assertIn("--exact-cpu", command)
            vs.write_shard(argument("--plan"), argument("--out"), 0, 1200,
                           lambda texts: [[1, 0, 0, 0]] * len(texts), {"ep": "cpu", "mode": "onnxruntime"})
            argument("--timings-json").write_text(json.dumps({"status": "complete"}))
            return types.SimpleNamespace(returncode=0, stderr="", stdout="")

        with mock.patch.object(benchmark_worker.subprocess, "run", side_effect=child) as calls, \
                mock.patch.object(worker_policy, "identity", return_value={"test": 1}), \
                contextlib.redirect_stdout(io.StringIO()):
            result = benchmark_worker.main(["--plan", str(self.plan), "--model-dir", str(self.root),
                       "--graph", "model.onnx", "--output", str(output), "--counts", "1200",
                       "--backends", "cpu", "--repeats", "3"])
        self.assertEqual(result, 0)
        self.assertEqual(calls.call_count, 3)
        report = json.loads(output.read_text())
        self.assertEqual(report["seal"], worker_policy.digest(report["body"]))
        self.assertEqual(len(report["body"]["points"]), 1)
        self.assertEqual(len({r["sample_sha256"] for r in report["body"]["runs"]}), 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
