"""Recovery contracts: completed work is verified before partial work is moved."""
import copy
import hashlib
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import embed_worker
import shard_jobs
import vector_shard as vs
import worker_session
from test_worker_session import SessionFixture


class RecoveryContracts(SessionFixture):
    def setUp(self):
        super().setUp()
        self.shards = self.root / "shards"
        self.shards.mkdir()
        self.output = self.root / "recovery-jobs.json"

    def shard(self, name, skip, take, cpu=True):
        worker = {"name": "otzaria-semantic-search", "version": "fixture", "device": "CPU",
                  "ep": "cpu", "mode": "onnxruntime"}
        parity = None
        if not cpu:
            worker = {"name": "seforim-gpu-worker", "version": "fixture", "device": "GPU",
                      "ep": "rocm", "mode": "torch-mixed"}
            golden = json.loads(embed_worker.GOLDEN_TEXTS.read_text())["cases"]
            sampled = vs.read_positions(self.plan, vs.sample_positions(self.manifest["plan_sha256"], 1200, 1000 - len(golden)))
            document = {"format": "seforim-gpu-worker-parity", "version": 1,
                        "plan_sha256": self.manifest["plan_sha256"], "passage_package": self.manifest["passage_package"],
                        "worker": worker, "min_cosine": 1.0, "mean_cosine": 1.0,
                        "golden_texts": {"cases": [{"name": g["name"], "input_utf8_sha256": g["input_utf8_sha256"],
                                                    "cosine": 1.0} for g in golden]},
                        "plan_samples": [{"position": r.position, "embedding_text_sha256": r.digest.hex(), "cosine": 1.0}
                                         for r in sampled]}
            parity = lambda plan: ({"samples": 1000, "min_cosine": 1.0, "mean_cosine": 1.0}, document)
        directory = self.shards / name
        vs.write_shard(self.plan, directory, skip, take, lambda texts: [[1, 0, 0, 0]] * len(texts),
                       worker, parity_fn=parity)
        return directory

    def build(self, window=500):
        result = shard_jobs.build_jobs(self.plan, self.shards, window, self.output)
        jobs, retained, _ = worker_session.read_jobs(self.output, self.manifest)
        self.assertEqual(retained, result["completed_records"])
        return result, jobs

    def test_old_window_sizes_are_preserved_and_missing_ranges_are_exact(self):
        first = self.shard("s008", 200, 275)
        last = self.shard("s000", 1000, 500)  # nominal take 500, actual short tail 200
        before = {p: p.read_bytes() for directory in (first, last) for p in directory.iterdir()}
        result, jobs = self.build(400)
        self.assertEqual(result["completed_records"], 475)
        self.assertEqual(result["retained_pilot_shard"], str(first))
        self.assertEqual([(j.skip, j.take) for j in jobs], [(0, 200), (475, 400), (875, 125)])
        self.assertEqual({j.out.name for j in jobs}, {"s001", "s002", "s003"})
        self.assertEqual(before, {p: p.read_bytes() for p in before})

    def test_full_sidecar_cpu_output_is_retained_without_model_loading(self):
        self.shard("cpu", 0, 1200)
        result, jobs = self.build()
        self.assertEqual(jobs, [])
        self.assertEqual((result["completed_records"], result["verified_shards"]), (1200, 1))

    def test_first_pilot_is_small_then_normal_windows_cover_the_complete_plan(self):
        result = shard_jobs.build_jobs(self.plan, self.shards, 500, self.output, pilot_records=100)
        jobs, completed, _ = worker_session.read_jobs(self.output, self.manifest)
        self.assertEqual((completed, result["pilot_records"]), (0, 100))
        self.assertIsNone(result["retained_pilot_shard"])
        self.assertEqual([(j.skip, j.take) for j in jobs], [(0, 100), (100, 500), (600, 500), (1100, 500)])
        capped = shard_jobs.build_jobs(self.plan, self.shards, 500, self.output, pilot_records=1024)
        self.assertEqual(capped["jobs"][0]["take"], 500)

    def test_retained_pilot_is_not_repeated_or_reinterpreted_when_resuming(self):
        retained = self.shard("s000", 0, 100)
        before = {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in retained.iterdir()}
        result = shard_jobs.build_jobs(self.plan, self.shards, 400, self.output, pilot_records=50)
        jobs, completed, _ = worker_session.read_jobs(self.output, self.manifest)
        self.assertEqual((completed, result["pilot_records"]), (100, 0))
        self.assertEqual([(j.skip, j.take) for j in jobs], [(100, 400), (500, 400), (900, 400)])
        self.assertEqual(before, {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in retained.iterdir()})

    def test_parallel_sidecar_children_are_retained_and_only_failed_child_archived(self):
        first = self.shard("cpu/shard-000", 0, 500)
        tail = self.shard("cpu/shard-002", 1000, 200)
        partial = self.shards / "cpu" / "shard-001"
        partial.mkdir()
        (partial / "vectors.f32.partial").write_bytes(b"failed child bytes")
        before = {p: (p.read_bytes(), p.stat().st_mtime_ns) for root in (first, tail) for p in root.iterdir()}
        result, jobs = self.build(300)
        self.assertEqual((result["completed_records"], result["verified_shards"]), (700, 2))
        self.assertEqual(result["retained_pilot_shard"], str(first))
        self.assertEqual([(j.skip, j.take) for j in jobs], [(500, 300), (800, 200)])
        archive = Path(result["preserved_partial_directories"][0])
        self.assertEqual(archive.parts[-2:], ("cpu", "shard-001"))
        self.assertEqual((archive / "vectors.f32.partial").read_bytes(), b"failed child bytes")
        self.assertEqual(before, {p: (p.read_bytes(), p.stat().st_mtime_ns) for p in before})

    def test_fully_incomplete_subtree_is_archived_as_one_intact_directory(self):
        partial = self.shards / "cpu" / "shard-000"
        partial.mkdir(parents=True)
        (partial / "vectors.f32.partial").write_bytes(b"unfinished")
        result, jobs = self.build()
        archive = Path(result["preserved_partial_directories"][0])
        self.assertEqual(archive.name, "cpu")
        self.assertEqual((archive / "shard-000" / "vectors.f32.partial").read_bytes(), b"unfinished")
        self.assertFalse((self.shards / "cpu").exists())
        self.assertEqual(len(jobs), 3)

    def test_incomplete_bytes_are_preserved_after_successful_validation(self):
        completed = self.shard("s000", 0, 500)
        partial = self.shards / "s001"
        partial.mkdir()
        (partial / "vectors.f32.partial").write_bytes(b"partial bytes are retained")
        (partial / "manifest.json.partial").write_bytes(b"uncommitted manifest")
        result, jobs = self.build()
        self.assertTrue((completed / vs.SHARD_MANIFEST_FILE).is_file())
        archived = Path(result["preserved_partial_directories"][0])
        self.assertEqual((archived / "vectors.f32.partial").read_bytes(), b"partial bytes are retained")
        self.assertFalse(partial.exists())
        self.assertNotIn("s001", [j.out.name for j in jobs])
        self.assertEqual([(j.skip, j.take) for j in jobs], [(500, 500), (1000, 500)])

    def test_corrupt_committed_data_refuses_before_archiving_any_partial(self):
        completed = self.shard("z-complete", 0, 500)
        partial = self.shards / "a-partial"
        partial.mkdir()
        (partial / "bytes.partial").write_bytes(b"do not move on failure")
        path = completed / vs.VECTORS_FILE
        path.write_bytes(path.read_bytes()[:-4])
        with self.assertRaisesRegex(vs.ContractError, "size or digest"):
            self.build()
        self.assertEqual((partial / "bytes.partial").read_bytes(), b"do not move on failure")
        self.assertFalse(self.output.exists())
        self.assertFalse((self.root / "recovery-partials").exists())

    def test_rehashed_wrong_keys_still_fail_plan_position_check(self):
        completed = self.shard("s000", 0, 500)
        keyfile = completed / vs.KEYS_FILE
        keyfile.write_bytes(b"0" * (500 * 32))
        path = completed / vs.SHARD_MANIFEST_FILE
        manifest = json.loads(path.read_text())
        manifest["keys_sha256"] = vs.sha256_file(keyfile)
        path.write_text(json.dumps(manifest))
        with self.assertRaisesRegex(vs.ContractError, "key does not match"):
            self.build()

    def test_model_package_plan_count_and_worker_policy_mismatches_are_refused(self):
        completed = self.shard("s000", 0, 500)
        path = completed / vs.SHARD_MANIFEST_FILE
        original = json.loads(path.read_text())
        changes = [{"plan_sha256": "a" * 64}, {"records": 499}, {"dim": 5},
                   {"passage_package": {"checksum": "b" * 64, "quantization": "fp32"}},
                   {"model": dict(original["model"], max_tokens=512)},
                   {"worker": dict(original["worker"], name="unknown")},
                   {"worker": dict(original["worker"], name="seforim-onnx-cpu-worker", one_text_per_call=False)}]
        for changeset in changes:
            with self.subTest(changeset=changeset):
                path.write_text(json.dumps(dict(original, **changeset)))
                with self.assertRaises(vs.ContractError):
                    self.build()
        path.write_text(json.dumps(original))

    def test_overlapping_retained_ranges_are_refused_without_changes(self):
        self.shard("s000", 0, 500)
        self.shard("s001", 499, 500)
        with self.assertRaisesRegex(vs.ContractError, "overlapping"):
            self.build()
        self.assertFalse(self.output.exists())

    def test_symlinks_and_jobs_inside_shards_are_refused(self):
        self.shard("s000", 0, 500)
        (self.shards / "alias").symlink_to(self.shards / "s000", target_is_directory=True)
        with self.assertRaisesRegex(vs.ContractError, "unexpected entry"):
            self.build()
        (self.shards / "alias").unlink()
        for output in (self.shards, self.shards / "jobs.json"):
            with self.assertRaisesRegex(vs.ContractError, "outside the shards tree"):
                shard_jobs.build_jobs(self.plan, self.shards, 500, output)

    def test_gpu_full_parity_evidence_is_checked_not_just_summary(self):
        completed = self.shard("s000", 0, 500, cpu=False)
        result, _ = self.build()
        self.assertEqual(result["completed_records"], 500)
        path = completed / vs.PARITY_DOCUMENT_FILE
        document = json.loads(path.read_text())
        document["plan_samples"][0]["embedding_text_sha256"] = "c" * 64
        vs.write_json_atomic(path, document)
        mpath = completed / vs.SHARD_MANIFEST_FILE
        manifest = json.loads(mpath.read_text())
        manifest["parity"]["document_sha256"] = vs.sha256_file(path)
        vs.write_json_atomic(mpath, manifest)
        with self.assertRaisesRegex(vs.ContractError, "sampled plan input"):
            self.build()

    def test_gpu_summary_cannot_hide_an_individual_failed_sample(self):
        completed = self.shard("s000", 0, 500, cpu=False)
        path = completed / vs.PARITY_DOCUMENT_FILE
        document = json.loads(path.read_text())
        document["plan_samples"][0]["cosine"] = 0.99
        vs.write_json_atomic(path, document)
        mpath = completed / vs.SHARD_MANIFEST_FILE
        manifest = json.loads(mpath.read_text())
        manifest["parity"]["document_sha256"] = vs.sha256_file(path)
        vs.write_json_atomic(mpath, manifest)
        with self.assertRaisesRegex(vs.ContractError, "individual sample cosine"):
            self.build()


if __name__ == "__main__":
    unittest.main()
