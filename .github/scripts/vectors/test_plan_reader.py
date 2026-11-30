"""Indexed reads must return the exact sequential plan rows and fail closed."""
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import plan_reader as reader
import vector_shard as vs


class IndexedPlan(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.plan = Path(self.tmp.name) / "plan"
        self.plan.mkdir()
        self.lines = [json.dumps({"value": i, "text": "ארמית עברית " * (i % 11)},
                                 ensure_ascii=False).encode() + b"\n" for i in range(321)]
        self.source = self.plan / "embed.jsonl"
        self.source.write_bytes(b"".join(self.lines))
        self.manifest = {"records": len(self.lines), "plan_sha256": hashlib.sha256(self.source.read_bytes()).hexdigest()}

    def test_windows_match_sequential_bytes_at_boundaries(self):
        for skip in [0, 1, 63, 64, 65, 127, 128, 319, 320, 321, 500]:
            for take in [0, 1, 2, 64, 130, 500]:
                actual = list(reader.read_window(self.plan, self.manifest, skip, take))
                self.assertEqual(actual, list(enumerate(self.lines))[skip:skip + take])

    def test_samples_match_sequential_bytes_and_deduplicate(self):
        wanted = [320, 128, 65, 0, 63, 64, 64, 127, 129, 319]
        self.assertEqual(reader.read_positions(self.plan, self.manifest, wanted),
                         [(i, self.lines[i]) for i in sorted(set(wanted))])
        self.assertEqual(reader.read_positions(self.plan, self.manifest, []), [])

    def test_cached_read_does_not_rescan_or_rewrite(self):
        reader.load_index(self.plan, self.manifest)
        cache = next((self.plan.parent / ".embed-reader-cache").glob("*.json"))
        before = cache.stat().st_mtime_ns
        with mock.patch.object(reader.hashlib, "sha256", wraps=hashlib.sha256) as h:
            self.assertEqual(reader.read_positions(self.plan, self.manifest, [320]), [(320, self.lines[320])])
            # Cache lookup hashes metadata, never the complete source file.
            self.assertLess(h.call_count, 5)
        self.assertEqual(cache.stat().st_mtime_ns, before)

    def test_corrupt_cache_is_rebuilt(self):
        reader.load_index(self.plan, self.manifest)
        cache = next((self.plan.parent / ".embed-reader-cache").glob("*.json"))
        doc = json.loads(cache.read_text())
        doc["body"]["offsets"][1] += 1
        cache.write_text(json.dumps(doc))
        self.assertEqual(reader.read_positions(self.plan, self.manifest, [64]), [(64, self.lines[64])])
        cache.write_text("broken{")
        self.assertEqual(reader.read_positions(self.plan, self.manifest, [320]), [(320, self.lines[320])])

    def test_changed_source_even_same_size_is_rejected(self):
        reader.load_index(self.plan, self.manifest)
        raw = self.source.read_bytes()
        self.source.write_bytes(raw.replace(b'"value": 0', b'"value": 9', 1))
        with self.assertRaisesRegex(ValueError, "SHA-256"):
            reader.read_positions(self.plan, self.manifest, [0])

    def test_wrong_count_or_digest_rejected_before_index_commit(self):
        for change in [{"records": 322}, {"plan_sha256": "a" * 64}]:
            with self.assertRaisesRegex(ValueError, "count/SHA-256"):
                reader.load_index(self.plan, dict(self.manifest, **change))
        self.assertFalse(list((self.plan.parent / ".embed-reader-cache").glob("*.json")))

    def test_out_of_range_is_rejected(self):
        for positions in [[-1], [321], [0, 500]]:
            with self.assertRaisesRegex(ValueError, "outside"):
                reader.read_positions(self.plan, self.manifest, positions)

    def test_real_shard_keys_and_vectors_equal_sequential_baseline(self):
        from test_vectors_worker import family, fake_embed, good_parity, WORKER
        model = family()
        texts = ["דוגמה " + str(i) for i in range(135)]
        vs.write_embed_plan(self.plan, texts, model, model["query_packages"][1])
        original = vs.read_window
        def sequential(plan, skip, take):
            with (plan / "embed.jsonl").open("rb") as f:
                for i, line in enumerate(f):
                    if skip <= i < skip + take:
                        yield vs.check_record(i, json.loads(line))
        for skip in [0, 63, 64, 127]:
            a = self.plan.parent / ("sequential" + str(skip))
            b = self.plan.parent / ("indexed" + str(skip))
            with mock.patch.object(vs, "read_window", sequential):
                baseline = vs.write_shard(self.plan, a, skip, 70, fake_embed, WORKER, good_parity, chunk=17)
            with mock.patch.dict(os.environ, {"OTZARIA_INDEXED_PLAN_READS": "1"}):
                current = vs.write_shard(self.plan, b, skip, 70, fake_embed, WORKER, good_parity, chunk=17)
            self.assertEqual(baseline, current)
            for name in [vs.VECTORS_FILE, vs.KEYS_FILE]:
                self.assertEqual((a / name).read_bytes(), (b / name).read_bytes())
        self.assertIs(vs.read_window, original)


if __name__ == "__main__":
    unittest.main()

