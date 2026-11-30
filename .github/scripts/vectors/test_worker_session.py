"""Persistent-worker recovery and parity tests; no model, GPU or network required."""
import contextlib
import copy
import hashlib
import io
import json
from pathlib import Path
import sys
import tempfile
import types
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import embed_worker
import vector_shard as vs
import worker_session as ws

try:
    import numpy as np
except ImportError:
    np = None


def family():
    return {"family_id": "test/session", "tokenizer_checksum": "0" * 64,
            "embedding_dim": 4, "pooling": "in-graph", "max_tokens": 256,
            "embedding_text_version": 2, "normalization_version": 1,
            "chunking_identity": 7,
            "query_packages": [{"checksum": "f" * 64, "quantization": "fp32"}]}


class SessionFixture(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.plan = self.root / "plan"
        self.texts = [f"[PASSAGE] text {i}" for i in range(1200)]
        model = family()
        self.manifest = vs.write_embed_plan(self.plan, self.texts, model, model["query_packages"][0])
        self.jobs = [{"out": str(self.root / f"s{i:03d}"), "skip": i * 500, "take": 500}
                     for i in range(3)]
        self.job_doc = {"format": "otzaria-embed-jobs", "version": 1,
                        "plan_sha256": self.manifest["plan_sha256"], "jobs": self.jobs,
                        "completed_records": 0, "space_checks": []}
        self.queue = self.root / "jobs.json"

    def write_queue(self, doc=None):
        self.queue.write_text(json.dumps(self.job_doc if doc is None else doc), encoding="utf-8")


class JobContracts(SessionFixture):
    def test_missing_windows_preserve_final_nominal_take(self):
        self.write_queue()
        jobs, retained, checks = ws.read_jobs(self.queue, self.manifest)
        self.assertEqual([(j.skip, j.take) for j in jobs], [(0, 500), (500, 500), (1000, 500)])
        self.assertEqual(vs.owed(self.manifest, jobs[-1].skip, jobs[-1].take), 200)
        self.assertEqual((retained, checks), (0, []))

    def test_rejects_foreign_plan_overlaps_duplicate_outputs_and_unaccounted_records(self):
        bad_docs = []
        for change in ({"plan_sha256": "0" * 64}, {"completed_records": 1}, {"completed_records": True},
                       {"version": True}, {"jobs": self.jobs[:2]}, {"space_checks": [False]}):
            bad_docs.append(dict(self.job_doc, **change))
        for field, value in (("skip", 499), ("skip", -1), ("skip", 1200), ("take", 0),
                             ("take", True), ("out", self.jobs[0]["out"]),
                             ("out", str(self.root / "s000" / "nested"))):
            doc = copy.deepcopy(self.job_doc)
            doc["jobs"][1][field] = value
            bad_docs.append(doc)
        for doc in bad_docs:
            with self.subTest(doc=doc):
                self.write_queue(doc)
                with self.assertRaises(vs.ContractError):
                    ws.read_jobs(self.queue, self.manifest)

    def test_storage_reserve_is_checked_each_time_and_missing_volumes_fail(self):
        check = [{"path": str(self.root), "min_free_gb": 2}]
        with mock.patch.object(ws.shutil, "disk_usage", return_value=types.SimpleNamespace(free=3 * 1024 ** 3)) as disk:
            ws.check_space(check)
            disk.return_value.free = 1024 ** 3
            with self.assertRaisesRegex(vs.ContractError, "retained work"):
                ws.check_space(check)
            self.assertEqual(disk.call_count, 2)
        with self.assertRaisesRegex(vs.ContractError, "unavailable"):
            ws.check_space([{"path": str(self.root / "missing"), "min_free_gb": 0}])

    def test_all_retained_queue_loads_no_model(self):
        self.write_queue(dict(self.job_doc, jobs=[], completed_records=1200))
        with mock.patch.object(embed_worker, "resolve_package") as package, contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(embed_worker.main(["--plan", str(self.plan), "--shard-jobs", str(self.queue)]), 0)
        package.assert_not_called()


@unittest.skipIf(np is None, "NumPy is not installed")
class ReferenceContracts(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "model"
        self.path.write_bytes(b"unchanged model")
        self.inputs = ws.ImmutableInputs([self.path])
        self.values = np.tile(np.array([[1, 0, 0, 0]], dtype=np.float32), (3, 1))

    def test_reference_is_computed_once_copied_readonly_and_hashed(self):
        loader = mock.Mock(return_value=self.values)
        reference = ws.CpuReference(loader, 3, 4, self.inputs)
        got = reference.get()
        self.values[0, 0] = 0
        self.assertIs(reference.get(), got)
        self.assertEqual(got[0, 0], 1)
        self.assertEqual(reference.loads, 1)
        loader.assert_called_once()
        self.assertEqual(reference.sha256, hashlib.sha256(got.astype("<f4").tobytes()).hexdigest())
        with self.assertRaises(ValueError):
            got[0, 0] = 0

    def test_modified_inputs_invalidate_even_an_already_computed_reference(self):
        reference = ws.CpuReference(lambda: self.values, 3, 4, self.inputs)
        reference.get()
        self.path.write_bytes(b"different model")
        with self.assertRaisesRegex(vs.ContractError, "changed"):
            reference.get()

    def test_input_replacement_during_reference_computation_is_refused(self):
        def loader():
            self.path.write_bytes(b"modified during reference")
            return self.values
        reference = ws.CpuReference(loader, 3, 4, self.inputs)
        with self.assertRaisesRegex(vs.ContractError, "changed"):
            reference.get()
        self.assertIsNone(reference.values)

    def test_invalid_references_are_never_cached(self):
        for values in (self.values[:1], np.full((3, 4), np.nan), np.zeros((3, 4)),
                       np.full((3, 4), np.inf), self.values * 0.5):
            with self.subTest(values=values):
                reference = ws.CpuReference(lambda: values, 3, 4, self.inputs)
                with self.assertRaises(vs.ContractError):
                    reference.get()
                self.assertIsNone(reference.values)


class ProgressContracts(unittest.TestCase):
    def test_retained_records_never_inflate_measured_rate_or_eta(self):
        progress = ws.Progress(1000, 900, started=0, clock=lambda: 10)
        row = progress.snapshot(10)
        self.assertEqual(row["records"], 910)
        self.assertEqual(row["committed_records"], 900)
        self.assertEqual(row["end_to_end_vec_per_s"], 1)
        self.assertEqual(row["eta_seconds"], 90)
        progress.commit(10)
        self.assertEqual(progress.snapshot()["records"], 910)
        self.assertIn("910 committed, 0 in current shard", progress.message())


@unittest.skipIf(np is None, "NumPy is not installed")
class PersistentWorker(SessionFixture):
    def setUp(self):
        super().setUp()
        self.graph = self.root / embed_worker.model_package.DEFAULT_GRAPH
        self.graph.write_bytes(b"mock immutable graph")
        (self.root / embed_worker.model_package.TOKENIZER_FILE).write_bytes(b"mock immutable tokenizer")
        self.loads, self.parities, self.cpu_calls, self.sample_encodes = 0, 0, 0, 0
        self.fail_parity = None
        self.mutate_input = False

    @staticmethod
    def ids(text):
        return list(hashlib.sha256(text.encode("utf-8")).digest()[:4])

    @staticmethod
    def vectors(ids):
        values = np.asarray(ids, dtype=np.float32) + 1
        return values / np.linalg.norm(values, axis=1, keepdims=True)

    def run_worker(self, pilot=None):
        def load(path):
            self.loads += 1
            return {}

        def encode(texts, **kwargs):
            if len(texts) == 1000:
                self.sample_encodes += 1
            return [types.SimpleNamespace(ids=self.ids(text)) for text in texts]

        def embed(model, ids, *args):
            if len(ids) == 1000:
                self.parities += 1
                if self.parities == self.fail_parity:
                    return -self.vectors(ids)
            if self.mutate_input:
                self.graph.write_bytes(b"changed graph during inference")
            return self.vectors(ids)

        def cpu(graph, ids, procs):
            self.cpu_calls += 1
            return self.vectors(ids)

        torch = types.SimpleNamespace(backends=types.SimpleNamespace(cuda=types.SimpleNamespace(
            matmul=types.SimpleNamespace())), version=types.SimpleNamespace(hip=None))
        bert = types.SimpleNamespace(load_weights=load,
            MeivinTorch=lambda *a, **k: types.SimpleNamespace(dim=4), embed_id_lists=embed)
        reference = types.SimpleNamespace(load_tokenizer=lambda *a: types.SimpleNamespace(encode_batch=encode),
            version=lambda: "stand-in", embed_reference=cpu,
            cosines=lambda a, b: (a.astype(np.float64) * b).sum(1) /
                (np.linalg.norm(a.astype(np.float64), axis=1) * np.linalg.norm(b.astype(np.float64), axis=1)))
        self.write_queue()
        stdout, stderr = io.StringIO(), io.StringIO()
        modules = {"torch": torch, "torch_bert": bert, "reference": reference}
        extra = []
        if pilot is not None:
            config = self.root / "pilot.json"
            if not config.exists():
                config.write_text('{"fixture":"injected pilot"}')
            modules["retrieval_pilot"] = types.SimpleNamespace(run=pilot, __file__=__file__)
            extra = ["--retrieval-pilot-config", str(config)]
        with mock.patch.dict(sys.modules, modules), \
                mock.patch.object(embed_worker.model_package, "check_family"), \
                contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            result = embed_worker.main(["--plan", str(self.plan), "--shard-jobs", str(self.queue),
                "--model-dir", str(self.root), "--device", "cpu", "--chunk", "200", *extra])
        return result, [json.loads(line) for line in stdout.getvalue().splitlines()], stderr.getvalue()

    def test_retrieval_pilot_runs_after_first_verified_commit_before_second_window(self):
        calls = []
        def pilot(config, shard):
            calls.append((config, shard))
            self.assertTrue((shard / vs.SHARD_MANIFEST_FILE).is_file())
            self.assertFalse((self.root / "s001").exists())
            self.assertEqual((self.loads, self.cpu_calls, self.parities), (1, 1, 2))
            return {"passed": True}
        result, reports, _ = self.run_worker(pilot)
        self.assertEqual(result, 0)
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][1], self.root / "s000")
        self.assertEqual((self.loads, self.cpu_calls, self.parities), (1, 1, 4))
        self.assertEqual(len(reports), 3)

    def test_failed_retrieval_pilot_keeps_first_commit_and_stops_later_inference(self):
        def pilot(config, shard):
            raise vs.ContractError("pilot G6 failed")
        with self.assertRaisesRegex(vs.ContractError, "pilot G6 failed"):
            self.run_worker(pilot)
        self.assertTrue((self.root / "s000" / vs.SHARD_MANIFEST_FILE).is_file())
        self.assertFalse((self.root / "s001").exists())
        self.assertEqual((self.loads, self.cpu_calls, self.parities), (1, 1, 2))

    def test_resume_qualifies_verified_paid_shard_before_loading_model(self):
        self.fail_parity = 3
        with self.assertRaises(vs.ContractError):
            self.run_worker()
        retained = self.root / "s000"
        before = {path.name: (path.read_bytes(), path.stat().st_mtime_ns) for path in retained.iterdir()}
        # A failed uncommitted second window is normally archived by the queue
        # generator. Select another empty name here to keep this boundary test
        # independent of recovery's separately tested archive mechanism.
        self.job_doc["jobs"] = [dict(self.jobs[1], out=str(self.root / "retry")), self.jobs[2]]
        self.job_doc.update(completed_records=500, retained_pilot_shard=str(retained))
        self.fail_parity = None
        calls = []
        def pilot(config, shard):
            self.assertEqual(self.loads, 1)  # only the failed prior process
            self.assertFalse((self.root / "retry").exists())
            calls.append(shard)
            return {"passed": True}
        self.run_worker(pilot)
        self.assertEqual(calls, [retained])
        self.assertEqual(self.loads, 2)
        self.assertEqual(before, {path.name: (path.read_bytes(), path.stat().st_mtime_ns) for path in retained.iterdir()})

    def test_all_retained_can_qualify_without_loading_another_embedding_model(self):
        self.run_worker()
        self.job_doc.update(jobs=[], completed_records=1200, retained_pilot_shard=str(self.root / "s000"))
        self.graph.unlink()
        (self.root / embed_worker.model_package.TOKENIZER_FILE).unlink()
        calls = []
        with mock.patch.object(embed_worker, "resolve_package", side_effect=AssertionError("passage package must not be fetched")):
            self.run_worker(lambda config, shard: calls.append(shard) or {"passed": True})
        self.assertEqual((calls, self.loads), ([self.root / "s000"], 1))

    def test_retained_corruption_or_missing_selection_is_refused_before_pilot_and_model(self):
        self.run_worker()
        self.job_doc.update(jobs=[], completed_records=1200)
        pilot = mock.Mock(return_value={"passed": True})
        with self.assertRaisesRegex(vs.ContractError, "retained_pilot_shard"):
            self.run_worker(pilot)
        self.job_doc["retained_pilot_shard"] = str(self.root / "s000")
        vectors = self.root / "s000" / vs.VECTORS_FILE
        vectors.write_bytes(vectors.read_bytes()[:-4])
        with self.assertRaisesRegex(vs.ContractError, "size or digest"):
            self.run_worker(pilot)
        self.assertEqual(self.loads, 1)
        pilot.assert_not_called()

    def test_pilot_configuration_mutation_preserves_first_shard_and_stops_next_window(self):
        def pilot(config, shard):
            config.write_text('{"changed":true}')
            return {"passed": True}
        with self.assertRaisesRegex(vs.ContractError, "immutable worker input changed"):
            self.run_worker(pilot)
        self.assertTrue((self.root / "s000" / vs.SHARD_MANIFEST_FILE).exists())
        self.assertFalse((self.root / "s001").exists())

    def test_one_model_one_cpu_reference_fresh_gpu_parity_for_every_atomic_shard(self):
        result, reports, logs = self.run_worker()
        self.assertEqual(result, 0)
        self.assertEqual((self.loads, self.cpu_calls, self.parities, self.sample_encodes), (1, 1, 4, 1))
        self.assertEqual([row["records"] for row in reports], [500, 500, 200])
        self.assertTrue(all(row["take"] == 500 for row in reports))
        self.assertTrue(all(row["cpu_reference_computations"] == 1 for row in reports))
        self.assertEqual(reports[-1]["progress"]["committed_records"], 1200)
        self.assertEqual(reports[-1]["progress"]["percent"], 100)
        keys = b"".join((Path(job["out"]) / vs.KEYS_FILE).read_bytes() for job in self.jobs)
        self.assertEqual(keys, b"".join(hashlib.sha256(text.encode()).digest() for text in self.texts))
        data = b"".join((Path(job["out"]) / vs.VECTORS_FILE).read_bytes() for job in self.jobs)
        expected = self.vectors([self.ids(text) for text in self.texts]).astype("<f4").tobytes()
        self.assertEqual(data, expected)
        self.assertIn("1,200/1,200 (100.00%)", logs)
        hashes = []
        for job in self.jobs:
            directory = Path(job["out"])
            manifest = json.loads((directory / vs.SHARD_MANIFEST_FILE).read_text())
            certificate = directory / vs.PARITY_DOCUMENT_FILE
            self.assertEqual(vs.sha256_file(certificate), manifest["parity"]["document_sha256"])
            hashes.append(json.loads(certificate.read_text())["cpu_reference_sha256"])
        self.assertEqual(len(set(hashes)), 1)

    def test_noncontiguous_missing_windows_leave_retained_bytes_and_mtimes_unchanged(self):
        retained = Path(self.jobs[1]["out"])
        vs.write_shard(self.plan, retained, 500, 500,
                       lambda texts: self.vectors([self.ids(text) for text in texts]),
                       {"ep": "cpu", "mode": "onnxruntime"})
        before = {path.name: (path.read_bytes(), path.stat().st_mtime_ns) for path in retained.iterdir()}
        self.job_doc["jobs"] = [self.jobs[0], self.jobs[2]]
        self.job_doc["completed_records"] = 500
        _, reports, _ = self.run_worker()
        self.assertEqual((self.loads, self.cpu_calls, self.parities), (1, 1, 3))
        self.assertEqual([report["skip"] for report in reports], [0, 1000])
        self.assertEqual(reports[-1]["progress"]["session_records"], 700)
        self.assertEqual(reports[-1]["progress"]["committed_records"], 1200)
        self.assertEqual(before, {path.name: (path.read_bytes(), path.stat().st_mtime_ns)
                                  for path in retained.iterdir()})

    def test_later_parity_failure_preserves_first_manifest_and_never_starts_third(self):
        self.fail_parity = 3
        with self.assertRaisesRegex(vs.ContractError, "lowest cosine"):
            self.run_worker()
        self.assertEqual((self.loads, self.cpu_calls, self.parities), (1, 1, 3))
        self.assertTrue((self.root / "s000" / vs.SHARD_MANIFEST_FILE).exists())
        self.assertFalse((self.root / "s001" / vs.SHARD_MANIFEST_FILE).exists())
        self.assertFalse((self.root / "s002").exists())

    def test_initial_parity_failure_stops_before_first_shard_inference(self):
        self.fail_parity = 1
        with self.assertRaisesRegex(vs.ContractError, "lowest cosine"):
            self.run_worker()
        self.assertEqual(self.cpu_calls, 1)
        self.assertFalse((self.root / "s000").exists())

    def test_input_mutation_during_embedding_prevents_manifest(self):
        self.mutate_input = True
        with self.assertRaisesRegex(vs.ContractError, "immutable worker input changed"):
            self.run_worker()
        self.assertFalse((self.root / "s000" / vs.SHARD_MANIFEST_FILE).exists())
        self.assertEqual(self.cpu_calls, 0)

    def test_finished_destination_is_refused_before_any_model_load(self):
        self.run_worker()
        loads = self.loads
        before = (self.root / "s000" / vs.VECTORS_FILE).read_bytes()
        with self.assertRaisesRegex(vs.ContractError, "finished shard"):
            self.run_worker()
        self.assertEqual(self.loads, loads)
        self.assertEqual((self.root / "s000" / vs.VECTORS_FILE).read_bytes(), before)

    def test_committed_manifest_with_missing_data_is_preserved_and_refused(self):
        self.run_worker()
        manifest = self.root / "s000" / vs.SHARD_MANIFEST_FILE
        before = manifest.read_bytes(), manifest.stat().st_mtime_ns
        (self.root / "s000" / vs.VECTORS_FILE).unlink()
        loads = self.loads
        with self.assertRaisesRegex(vs.ContractError, "finished shard"):
            self.run_worker()
        self.assertEqual(self.loads, loads)
        self.assertEqual((manifest.read_bytes(), manifest.stat().st_mtime_ns), before)

    def test_low_space_on_second_shard_leaves_first_committed(self):
        self.job_doc["space_checks"] = [{"path": str(self.root), "min_free_gb": 1}]
        enough = types.SimpleNamespace(free=2 * 1024 ** 3)
        low = types.SimpleNamespace(free=0)
        with mock.patch.object(ws.shutil, "disk_usage", side_effect=[enough, enough, low]), \
                self.assertRaisesRegex(vs.ContractError, "retained work"):
            self.run_worker()
        self.assertTrue((self.root / "s000" / vs.SHARD_MANIFEST_FILE).exists())
        self.assertFalse((self.root / "s001").exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)

