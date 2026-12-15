"""Reviewed Mikraot source subsets and conversion retain the canonical payloads."""
import contextlib
import hashlib
import json
from pathlib import Path
import sqlite3
import unittest
from unittest import mock

import zstandard

import fixed_pages as fp
import mikraot_gedolot as mg
import test_fixed_pages as fixtures


class EngineSourceTest(unittest.TestCase):
    def setUp(self):
        self.fixture = fixtures.FixedPagesTest()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)

    def test_subset_keeps_selected_preparer_data_and_fingerprints(self):
        source = self.fixture.db
        source.executescript("""
            CREATE TABLE book_version(id INTEGER PRIMARY KEY,bookId INTEGER,versionTitle TEXT);
            CREATE TABLE version_line(versionId INTEGER,lineId INTEGER,content TEXT,PRIMARY KEY(versionId,lineId));
            INSERT INTO book_version VALUES(1,101,'Version'),(2,103,'Unrelated');
            INSERT INTO version_line VALUES(1,1001,NULL),(2,3001,'outside');
            INSERT INTO link VALUES(2,101,103);
            INSERT INTO line_note VALUES(1001,0,0,'source note');
        """)
        self.fixture.artifact()
        self.fixture.sync()
        path = self.fixture.base / "engine.db"
        receipt = mg.export_engine_source(source, self.fixture.registry, path)
        with contextlib.closing(sqlite3.connect(path)) as subset, subset:
            self.assertEqual([(101,), (102,)], subset.execute("SELECT id FROM book ORDER BY id").fetchall())
            self.assertEqual([(1, 101, 102)], subset.execute("SELECT * FROM link").fetchall())
            self.assertEqual([(1, 101, 'Version')], subset.execute("SELECT * FROM book_version").fetchall())
            self.assertEqual([(1, 1001, None)], subset.execute("SELECT * FROM version_line").fetchall())
            self.assertEqual(1, subset.execute("SELECT count(*) FROM line_note").fetchone()[0])
            self.assertEqual(2, subset.execute("SELECT count(*) FROM alt_toc_entry").fetchone()[0])
            self.assertEqual(3, subset.execute("SELECT count(*) FROM tocText").fetchone()[0])
            self.assertEqual(0, subset.execute("SELECT count(*) FROM fixed_page_dependency").fetchone()[0])
            self.assertEqual(0, subset.execute("SELECT count(*) FROM fixed_page_page").fetchone()[0])
            self.assertEqual(receipt['sourceFingerprints'], mg.source_fingerprints(subset, [101, 102]))
            self.assertEqual([], subset.execute("PRAGMA foreign_key_check").fetchall())
        self.assertEqual(3, source.execute("SELECT count(*) FROM book").fetchone()[0])

    def test_existing_output_is_never_overwritten(self):
        path = self.fixture.base / "existing.db"
        path.write_bytes(b"keep")
        with self.assertRaises(FileExistsError):
            mg.export_engine_source(self.fixture.db, self.fixture.registry, path)
        self.assertEqual(b"keep", path.read_bytes())

    def test_missing_source_cannot_leave_a_partial_database(self):
        path = self.fixture.base / "missing.db"
        registry = {"editions": [{**self.fixture.spec, "books": [999]}]}
        with self.assertRaisesRegex(ValueError, "Missing source book"):
            mg.export_engine_source(self.fixture.db, registry, path)
        self.assertFalse(path.exists())
        self.assertEqual([], list(path.parent.glob("engine-source-*.db")))


class ReviewedConversionTest(unittest.TestCase):
    def setUp(self):
        self.fixture = fixtures.FixedPagesTest()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.root = self.fixture.base / "reviewed"
        self.book = self.root / "Genesis"
        self.book.mkdir(parents=True)
        self.record = self.fixture.record()
        payload = self.record["payload"]
        sources = [c["source"] for c in self.record["coverage"]]
        payload["srcs"] = [{"ref": str(i), "title": s["title"], "lineIndex": 0} for i, s in enumerate(sources)]
        for i, run in enumerate(payload["els"][0]["runs"]):
            run.append([i, 0, len(run[0].split())])
        mg.write_json(self.book / "pages.ndjson", {"ordinal": 0, "payload": payload, "audit": {"private": "not exported"}})
        prepared = {"bookTitle": "בראשית", "streams": [
            {"title": s["title"], "bookId": s["bookId"], "segments": [{"lineIndex": 0, "coverage": s}]}
            for s in sources]}
        mg.write_json(self.book / "source-input.json", prepared)
        mg.write_json(self.book / "manifest.json", {"pageCount": 1})
        sequence = hashlib.sha256((fp.canonical([payload["tract"], payload["page"], 0,
                                               fp.digest(fp.canonical(payload))]) + "\n").encode()).hexdigest()
        self.baseline = self.fixture.base / "baseline.json"
        mg.write_json(self.baseline, {"sourceFingerprints": mg.source_fingerprints(self.fixture.db, [101, 102]),
            "books": {"Genesis": {"editionId": self.fixture.spec["id"], "books": [101, 102], "pageCount": 1,
                "pagesSha256": mg.file_sha256(self.book / "pages.ndjson"),
                "inputSha256": mg.file_sha256(self.book / "source-input.json"),
                "payloadSequenceSha256": sequence, "requiredRenderer": "0.2.0", "pageWidth": 600,
                "pageHeight": 900, "approvedTypographySha256": "b" * 64}}})
        self.fonts = self.fixture.base / "fonts"
        self.fonts.mkdir()
        (self.fonts / "Font.ttf").write_bytes(b"font")
        self.font_manifest = self.fixture.base / "font-manifest.json"
        mg.write_json(self.font_manifest, {"files": [{"file": "Font.ttf", "license": "OFL-1.1",
                        "sha256": hashlib.sha256(b"font").hexdigest(), "size": 4}]})
        license_directory = self.fixture.base / "empty-licenses"
        license_directory.mkdir()
        (license_directory / "LICENSE").write_text("Original layout license\n", encoding="utf-8")

    def convert(self, **options):
        with mock.patch.object(mg, "DATA", self.fixture.base / "empty-licenses"):
            return mg.convert_all(self.fixture.db, self.root, self.fixture.base / "bundle", "a" * 40,
                                  font_directory=self.fonts, book_keys=["Genesis"], baseline_path=self.baseline,
                                  font_manifest_path=self.font_manifest, **options)

    def test_compressed_bundle_import_preserves_every_payload_field(self):
        result = self.convert()
        artifact_path = Path(result["artifactFiles"][0])
        artifact, sha = fp.read_artifact(artifact_path, None)
        self.assertEqual(self.record["payload"], artifact["pages"][0]["payload"])
        self.assertNotIn("audit", artifact["pages"][0])
        self.assertEqual(sha, result["manifest"]["files"][artifact_path.name]["sha256"])
        self.assertEqual("Original layout license\n", (artifact_path.parent / "LICENSE").read_text(encoding="utf-8"))
        self.assertIn("LICENSE", result["manifest"]["files"])
        spec = result["registry"]["editions"][0]
        self.assertEqual({"approvedTypographySha256": "b" * 64}, spec["recipe"]["rules"])
        self.assertFalse(fp.sync(self.fixture.db, result["registry"], artifact_path.parent)[0]["needsBuild"])
        stored = json.loads(self.fixture.db.execute("SELECT payload FROM fixed_page_page").fetchone()[0])
        self.assertEqual(self.record["payload"], stored)

    def test_old_pages_cannot_be_stamped_for_changed_source(self):
        self.fixture.db.execute("UPDATE line SET content='changed' WHERE id=1001")
        with self.assertRaisesRegex(ValueError, "canonical source content changed"):
            self.convert()
        self.assertFalse((self.fixture.base / "bundle/registry.json").exists())
        self.assertEqual([], list((self.fixture.base / "bundle").glob("*.json.zst")))

    def test_changed_pages_need_a_new_producer_receipt(self):
        data = json.loads((self.book / "pages.ndjson").read_text(encoding="utf-8"))
        data["payload"]["w"] = 601
        mg.write_json(self.book / "pages.ndjson", data)
        with self.assertRaisesRegex(ValueError, "new layouts need exact producer"):
            self.convert()

    def test_changed_font_is_rejected(self):
        (self.fonts / "Font.ttf").write_bytes(b"different")
        with self.assertRaisesRegex(ValueError, "reviewed font manifest"):
            self.convert()

    def test_source_update_changes_input_hash_without_changing_the_recipe(self):
        first = self.convert()
        spec = first["registry"]["editions"][0]
        self.fixture.db.execute("UPDATE line SET content='new next paragraph' WHERE id=1002")
        prepared = json.loads((self.book / "source-input.json").read_text(encoding="utf-8"))
        prepared["producerSourceRevision"] = "new-source"
        mg.write_json(self.book / "source-input.json", prepared)
        prior = first["manifest"]["editions"][0]
        producer = {"engineCommit": "a" * 40, "pageCount": 1, "requiredRenderer": "0.2.0",
                    "sourceFingerprints": mg.source_fingerprints(self.fixture.db, [101, 102]),
                    "pagesSha256": mg.file_sha256(self.book / "pages.ndjson"),
                    "inputSha256": mg.file_sha256(self.book / "source-input.json"),
                    "payloadSequenceSha256": prior["payloadSequenceSha256"]}
        mg.write_json(self.book / "manifest.json", producer)
        with mock.patch.object(mg, "DATA", self.fixture.base / "empty-licenses"):
            result = mg.convert_all(self.fixture.db, self.root, self.fixture.base / "second", "a" * 40,
                                    font_directory=self.fonts, book_keys=["Genesis"], registry=first["registry"],
                                    baseline_path=self.baseline, font_manifest_path=self.font_manifest)
        updated = result["registry"]["editions"][0]
        self.assertEqual(spec["recipe"], updated["recipe"])
        self.assertNotEqual(first["manifest"]["editions"][0]["inputHash"], result["manifest"]["editions"][0]["inputHash"])
        self.assertEqual(fp.input_state(self.fixture.db, spec, {})[0], result["manifest"]["editions"][0]["inputHash"])
        self.assertEqual(fp.input_state(self.fixture.db, updated, {})[0], result["manifest"]["editions"][0]["inputHash"])


if __name__ == "__main__":
    unittest.main()
