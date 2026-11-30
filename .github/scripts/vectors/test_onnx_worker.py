"""Small real ONNX/CPU contracts; never downloads or qualifies a production model."""
import contextlib
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
try:
    import numpy as np
    import onnx
    import onnxruntime
    import tokenizers
except ImportError:
    onnx = None

import embed_worker
import model_package
import shard_jobs
import vector_shard as vs


def tiny_dynamic_graph(path):
    """Global dynamic quantization makes batching observably different here."""
    from onnx import TensorProto, helper, numpy_helper
    nodes = [helper.make_node("Cast", ["input_ids"], ["values"], to=TensorProto.FLOAT),
             helper.make_node("DynamicQuantizeLinear", ["values"], ["quantized", "scale", "zero"]),
             helper.make_node("DequantizeLinear", ["quantized", "scale", "zero"], ["rounded"])]
    for op, name in (("ReduceMean", "mean"), ("ReduceMax", "maximum"), ("ReduceMin", "minimum")):
        nodes.append(helper.make_node(op, ["rounded"], [name], axes=[1], keepdims=1))
    nodes.extend([helper.make_node("Add", ["mean", "one"], ["shifted"]),
                  helper.make_node("Concat", ["mean", "maximum", "minimum", "shifted"], ["features"], axis=1),
                  helper.make_node("ReduceL2", ["features"], ["norm"], axes=[1], keepdims=1),
                  helper.make_node("Div", ["features", "norm"], ["embedding"])])
    inputs = [helper.make_tensor_value_info(name, TensorProto.INT64, ["batch", "sequence"])
              for name in ("input_ids", "attention_mask")]
    output = helper.make_tensor_value_info("embedding", TensorProto.FLOAT, ["batch", 4])
    graph = helper.make_graph(nodes, "one_text_dynamic_quantization_fixture", inputs, [output],
                              [numpy_helper.from_array(np.array([1.0], dtype=np.float32), "one")])
    model = helper.make_model(graph, opset_imports=[helper.make_opsetid("", 17)], ir_version=10)
    onnx.checker.check_model(model)
    onnx.save(model, path)


@unittest.skipIf(onnx is None, "ONNX, ONNX Runtime, tokenizers and NumPy are required")
class RealOnnxContracts(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.graph = self.root / "fixture.onnx"
        tiny_dynamic_graph(self.graph)

    def test_ipc_groups_keep_one_text_dynamic_quantization_and_pool_reuse(self):
        import onnx_cpu_worker as cpu
        import reference
        ids = [[1, 2, 3], [33, 255, 900], [100000, 100001, 120000]]
        session = reference.session(str(self.graph), 1, disable_kleidiai=True)
        expected = np.stack([reference.run_ids(session, row) for row in ids])
        batched_ids = np.asarray(ids, dtype=np.int64)
        incorrectly_batched = session.run(None, {"input_ids": batched_ids, "attention_mask": np.ones_like(batched_ids)})[0]
        self.assertFalse(np.allclose(expected, incorrectly_batched, atol=1e-6),
                         "fixture must detect cross-text activation ranges")
        with cpu.ExactOnnxPool(str(self.graph), processes=2, threads=1, ipc_batch=3, dim=4) as pool:
            self.assertGreater(pool.startup_s, 0)
            np.testing.assert_array_equal(pool.embed(ids), expected)
            np.testing.assert_array_equal(pool.embed([ids[2], ids[0]]), expected[[2, 0]])
            self.assertEqual(pool.embed([]).shape, (0, 4))

    def test_initialization_failure_is_reported_without_hanging_or_reusing_partial_pool(self):
        from onnx_cpu_worker import ExactOnnxPool
        pool = ExactOnnxPool(str(self.root / "missing.onnx"), processes=1, threads=1, startup_timeout=10, dim=4)
        with self.assertRaisesRegex(RuntimeError, "initialization failed"):
            with pool:
                self.fail("a missing graph cannot initialize a worker")
        self.assertIsNone(pool.pool)

    def test_real_worker_interruption_then_different_window_recovery_preserves_commits(self):
        import onnx_cpu_worker as cpu
        import reference
        from tokenizers import Tokenizer, models, pre_tokenizers
        tokenizer = Tokenizer(models.WordLevel({"[UNK]": 0, "passage": 1, **{str(i): i + 2 for i in range(21)}}, unk_token="[UNK]"))
        tokenizer.pre_tokenizer = pre_tokenizers.Whitespace()
        tokenizer.save(str(self.root / model_package.TOKENIZER_FILE))
        package = {"quantization": "fp32", "checksum": model_package.package_checksum(self.root, self.graph.name)}
        model = {"family_id": "fixture/dynamic-quantization", "embedding_dim": 4, "pooling": "in-graph", "max_tokens": 256,
                 "tokenizer_checksum": model_package.tokenizer_checksum(self.root), "embedding_text_version": 2,
                 "normalization_version": 1, "chunking_identity": 7, "query_packages": [package]}
        texts = [f"passage {i}" for i in range(21)]
        plan, shards, jobs = self.root / "plan", self.root / "shards", self.root / "jobs.json"
        vs.write_embed_plan(plan, texts, model, package)
        shard_jobs.build_jobs(plan, shards, 10, jobs)
        original_embed, calls = cpu.ExactOnnxPool.embed, []

        def interrupted(pool, ids):
            calls.append(len(ids))
            if len(calls) == 4:  # first shard (7+3) committed; next shard partial
                raise RuntimeError("injected interruption after one complete shard")
            return original_embed(pool, ids)

        argv = ["--plan", str(plan), "--shard-jobs", str(jobs), "--model-dir", str(self.root),
                "--graph", self.graph.name, "--device", "cpu", "--exact-cpu", "--cpu-procs", "1", "--cpu-threads", "1",
                "--chunk", "7", "--prefetch-chunks", "1", "--timings-json", str(self.root / "metrics.json")]
        with mock.patch.object(cpu.ExactOnnxPool, "embed", interrupted), contextlib.redirect_stdout(io.StringIO()), \
                contextlib.redirect_stderr(io.StringIO()), self.assertRaisesRegex(RuntimeError, "injected interruption"):
            embed_worker.main(argv)
        retained = shards / "s000"
        before = {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in retained.iterdir()}
        self.assertTrue((retained / vs.SHARD_MANIFEST_FILE).exists())
        self.assertFalse((shards / "s001" / vs.SHARD_MANIFEST_FILE).exists())
        self.assertEqual(json.loads((self.root / "metrics.json").read_text())["status"], "failed")
        recovery = shard_jobs.build_jobs(plan, shards, 6, jobs)
        self.assertEqual(recovery["completed_records"], 10)
        self.assertEqual([(j["skip"], j["take"]) for j in recovery["jobs"]], [(10, 6), (16, 6)])
        self.assertEqual(len(recovery["preserved_partial_directories"]), 1)
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(embed_worker.main(argv), 0)
        self.assertEqual(before, {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in retained.iterdir()})
        complete = shard_jobs.build_jobs(plan, shards, 9, jobs)
        self.assertEqual((complete["completed_records"], complete["jobs"]), (21, []))
        ordered = sorted(shards.iterdir(), key=lambda p: json.loads((p / vs.SHARD_MANIFEST_FILE).read_text())["skip"])
        actual = b"".join((p / vs.VECTORS_FILE).read_bytes() for p in ordered)
        session = reference.session(str(self.graph), 1)
        tok = reference.load_tokenizer(str(self.root / model_package.TOKENIZER_FILE), 256)
        expected = np.stack([reference.run_ids(session, tok.encode(text).ids) for text in texts]).astype("<f4").tobytes()
        self.assertEqual(actual, expected)
        receipt = json.loads((self.root / "metrics.json").read_text())
        self.assertEqual(receipt["metrics"]["counts"]["pool_starts"], 1)
        self.assertEqual(receipt["status"], "complete")


if __name__ == "__main__":
    unittest.main()
