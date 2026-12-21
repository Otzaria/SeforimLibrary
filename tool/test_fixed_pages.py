"""Independent synthetic contract tests for fixed-page publication."""
import contextlib
import copy
import hashlib
import io
import importlib.util
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
import unittest.mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import fixed_pages as fp

try:
    import zstandard
except ImportError:
    zstandard = None


def source_hash(rows):
    return hashlib.sha256(json.dumps(rows, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()


class FixedPagesTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name)
        self.path = self.base / "seforim.db"
        self.db = sqlite3.connect(self.path)
        self.addCleanup(self.db.close)
        self.db.executescript("""
            PRAGMA foreign_keys=ON;
            CREATE TABLE schema_meta(key TEXT PRIMARY KEY,value TEXT);
            INSERT INTO schema_meta VALUES('db_schema_version','8');
            CREATE TABLE book(id INTEGER PRIMARY KEY,title TEXT NOT NULL,contentHash INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE line(id INTEGER PRIMARY KEY,bookId INTEGER NOT NULL REFERENCES book(id),lineIndex INTEGER NOT NULL,heRef TEXT,content TEXT NOT NULL);
            CREATE TABLE line_note(lineId INTEGER NOT NULL,noteIndex INTEGER NOT NULL,charPos INTEGER NOT NULL,body TEXT,PRIMARY KEY(lineId,noteIndex));
            CREATE TABLE tocEntry(id INTEGER PRIMARY KEY,bookId INTEGER NOT NULL,text TEXT NOT NULL,textId INTEGER);
            CREATE TABLE tocText(id INTEGER PRIMARY KEY,text TEXT NOT NULL);
            CREATE TABLE line_toc(lineId INTEGER PRIMARY KEY,tocEntryId INTEGER NOT NULL);
            CREATE TABLE alt_toc_structure(id INTEGER PRIMARY KEY,bookId INTEGER NOT NULL,key TEXT NOT NULL,title TEXT);
            CREATE TABLE alt_toc_entry(id INTEGER PRIMARY KEY,structureId INTEGER NOT NULL,parentId INTEGER,textId INTEGER NOT NULL,level INTEGER NOT NULL,lineId INTEGER);
            CREATE TABLE line_alt_toc(lineId INTEGER NOT NULL,structureId INTEGER NOT NULL,altTocEntryId INTEGER NOT NULL,PRIMARY KEY(lineId,structureId));
            CREATE TABLE alt_toc_entry_number(altTocEntryId INTEGER PRIMARY KEY,number INTEGER NOT NULL);
            CREATE TABLE link(id INTEGER PRIMARY KEY,sourceBookId INTEGER NOT NULL,targetBookId INTEGER NOT NULL);
            CREATE TABLE link_anchor(linkId INTEGER NOT NULL,side INTEGER NOT NULL,charStart INTEGER NOT NULL,charEnd INTEGER NOT NULL,PRIMARY KEY(linkId,side,charStart));
            INSERT INTO book VALUES(101,'משנה תורה, הלכות תשובה',11),(102,'כסף משנה על משנה תורה, הלכות תשובה',22),(103,'ספר עתידי',33);
            INSERT INTO line VALUES(1001,101,0,'תשובה א א','כל מצות שבתורה'),(1002,101,1,'תשובה א ב','כיצד מתודין'),(2001,102,0,'תשובה א א','כתב רבינו'),(3001,103,0,'א','מקור עתידי');
            INSERT INTO tocText VALUES(1,'פרק ראשון'),(2,'הלכות תשובה'),(3,'פרק שני');
            INSERT INTO tocEntry VALUES(1,101,'פרק ראשון',1);
            INSERT INTO line_toc VALUES(1001,1);
            INSERT INTO alt_toc_structure VALUES(1,101,'Chapters','פרקים');
            INSERT INTO alt_toc_entry VALUES(1,1,NULL,2,0,1001),(2,1,1,3,1,1002);
            INSERT INTO line_alt_toc VALUES(1001,1,1),(1002,1,2);
            INSERT INTO alt_toc_entry_number VALUES(1,1);
            INSERT INTO link VALUES(1,101,102);
            INSERT INTO link_anchor VALUES(1,0,0,4);
        """)
        self.spec = {
            "id": "rambam-teshuva", "title": "רמב״ם עם מפרשיו", "books": [101, 102],
            "recipe": {"generator": "sha-generator", "rules": {"rev": 1}, "renderer": "0.9.0+sha-renderer", "fonts": {"vilna": "sha-font"}, "width": 600},
            "artifact": "reviewed.json",
        }
        self.registry = {"editions": [self.spec]}
        fp.ensure_schema(self.db)
        self.db.commit()

    def state(self, spec=None):
        return fp.input_state(self.db, spec or self.spec, {})[0]

    def record(self, page="א", volume="הלכות תשובה"):
        texts = ["כל מצות שבתורה", "כתב רבינו"]
        return {"payload": {"v": 1, "tract": volume, "page": page, "w": 600, "h": 900,
                            "boldEm": 1, "leadEm": 1, "els": [{"c": ["line", "t"], "runs": [[texts[0], []], [texts[1], []]]}]},
                "coverage": [{"element": 0, "run": i, "textSha256": fp.digest(text), "source": {
                    "bookId": book_id, "title": title, "firstLine": 0, "lastLine": 0,
                    "contentSha256": source_hash([[0, text]])}}
                    for i, (book_id, title, text) in enumerate([
                        (101, "משנה תורה, הלכות תשובה", texts[0]),
                        (102, "כסף משנה על משנה תורה, הלכות תשובה", texts[1])])]}

    def artifact(self, pages=None, state=None, spec=None):
        spec = spec or self.spec
        artifact = {"editionId": spec["id"], "inputHash": state or self.state(spec), "pages": pages or [self.record()]}
        (self.base / spec["artifact"]).write_text(json.dumps(artifact, ensure_ascii=False), encoding="utf-8")
        return artifact

    def sync(self, registry=None):
        with self.db:
            return fp.sync(self.db, registry or self.registry, self.base)

    def test_contract_file_matches_three_table_schema(self):
        self.assertEqual(fp.SCHEMA["version"], 8)
        for table in fp.SCHEMA["tables"]:
            actual = self.db.execute(f'PRAGMA table_info("{table["name"]}")').fetchall()
            self.assertEqual([r[1] for r in sorted(actual, key=lambda r: r[5]) if r[5]], table["pk"])
        self.assertEqual(self.db.execute("PRAGMA foreign_key_check").fetchall(), [])

    def test_no_artifact_reports_build_needed_without_publishing_pages(self):
        self.spec.pop("artifact")
        self.assertTrue(self.sync()[0]["needsBuild"])
        self.assertEqual(self.db.execute("SELECT count(*) FROM fixed_page_page").fetchone()[0], 0)

    def test_general_rambam_and_kesef_sources_import_together(self):
        self.artifact()
        report = self.sync()
        self.assertFalse(report[0]["needsBuild"])
        row = self.db.execute("SELECT payload,payloadSha256,coverageJson FROM fixed_page_page").fetchone()
        self.assertEqual(row[1], fp.digest(row[0]))
        self.assertEqual({r["source"]["bookId"] for r in json.loads(row[2])}, {101, 102})
        self.assertEqual(self.db.execute("SELECT bookId,contentHash FROM fixed_page_dependency ORDER BY bookId").fetchall(), [(101, "11"), (102, "22")])
        self.assertFalse(self.sync()[0]["needsBuild"])

    def test_page_order_is_per_volume_and_edition(self):
        self.artifact([self.record("א"), self.record("ב"), self.record("א", "הלכות שבת")])
        self.sync()
        self.assertEqual(self.db.execute("SELECT volume,page,ordinal FROM fixed_page_page ORDER BY volume,ordinal").fetchall(), [("הלכות שבת", "א", 0), ("הלכות תשובה", "א", 0), ("הלכות תשובה", "ב", 1)])

    def test_future_book_requires_no_named_book_special_case(self):
        self.spec.update(id="future", books=[103])
        self.artifact(pages=[{"payload": {"v": 1,"tract": "כל ספר", "page": "פתיחה", "w": 300,"h": 400,"boldEm": 1,"leadEm": 1,"els": [{"c": ["line", "t"],"runs": [["מקור עתידי", []]]}]}, "coverage": [{"element": 0,"run": 0,"textSha256": fp.digest("מקור עתידי"),"source": {"bookId": 103,"title": "ספר עתידי","firstLine": 0,"lastLine": 0,"contentSha256": source_hash([[0,"מקור עתידי"]])}}]}])
        self.assertFalse(self.sync()[0]["needsBuild"])

    def test_source_changes_invalidate_and_stale_artifact_is_not_reimported(self):
        self.artifact()
        self.sync()
        original = self.db.execute("SELECT payload FROM fixed_page_page").fetchone()[0]
        self.db.execute("UPDATE line SET content='מקור שהשתנה' WHERE id=1001")
        report = self.sync()[0]
        self.assertTrue(report["needsBuild"])
        self.assertNotEqual(report["inputHash"], report["previousInputHash"])
        self.assertEqual(self.db.execute("SELECT payload FROM fixed_page_page").fetchone()[0], original)
        self.assertEqual(self.db.execute("SELECT count(*) FROM fixed_page_edition WHERE inputHash=builtInputHash").fetchone()[0], 0)

    def test_large_format_1_edition_is_refused(self):
        self.artifact()
        size = (self.base / self.spec["artifact"]).stat().st_size
        with unittest.mock.patch.object(fp, "MAX_FORMAT_1_ARTIFACT_BYTES", size - 1):
            with self.assertRaisesRegex(ValueError, "limit of formatVersion 1; publish this edition in formatVersion 2"):
                self.sync()
        self.assertFalse(self.sync()[0]["needsBuild"])
        self.assertEqual(self.db.execute("SELECT bookId FROM fixed_page_source_book ORDER BY bookId").fetchall(),
                         sorted({(c["source"]["bookId"],) for c in self.record()["coverage"] if "source" in c}))

    def test_composition_fonts_are_part_of_the_recipe(self):
        self.artifact()
        self.sync()
        spec = copy.deepcopy(self.spec)
        spec["recipe"]["composeFonts"] = {"Taamey_D.ttf": "8" * 64}
        self.assertTrue(self.sync({"editions": [spec]})[0]["needsBuild"])
        for value in ({}, {"Taamey_D.ttf": "short"}, {"../x.ttf": "8" * 64}, ["Taamey_D.ttf"]):
            with self.subTest(value=value):
                spec["recipe"]["composeFonts"] = value
                with self.assertRaisesRegex(ValueError, "composeFonts"):
                    fp.validate_recipe(spec)

    def test_recipe_changes_invalidate_without_source_change(self):
        self.artifact()
        self.sync()
        for key, value in [("renderer", "0.9.0+next-renderer"), ("fonts", {"vilna": "next-font"}), ("rules", {"rev": 2}), ("width", 601)]:
            with self.subTest(key=key):
                spec = copy.deepcopy(self.spec)
                spec["recipe"][key] = value
                self.assertTrue(self.sync({"editions": [spec]})[0]["needsBuild"])

    def test_note_reference_toc_and_link_geometry_changes_invalidate(self):
        original = self.state()
        statements = ["INSERT INTO line_note VALUES(1001,0,2,'הערה חדשה')", "UPDATE line SET heRef='תשובה א ג' WHERE id=1001", "UPDATE tocEntry SET text='כותרת שונה' WHERE id=1", "UPDATE link_anchor SET charEnd=5 WHERE linkId=1"]
        for statement in statements:
            with self.subTest(statement=statement):
                self.db.execute("SAVEPOINT mutation")
                self.db.execute(statement)
                self.assertNotEqual(original, self.state())
                self.db.execute("ROLLBACK TO mutation")
                self.db.execute("RELEASE mutation")

    def test_nested_toc_metadata_changes_invalidate(self):
        original = self.state()
        statements = [
            "UPDATE tocText SET text='כותרת פרק מתוקנת' WHERE id=1",
            "UPDATE tocText SET text='כותרת חלופית מתוקנת' WHERE id=2",
            "UPDATE line_toc SET tocEntryId=2 WHERE lineId=1001",
            "UPDATE alt_toc_entry SET level=2 WHERE id=2",
            "UPDATE line_alt_toc SET altTocEntryId=2 WHERE lineId=1001",
            "UPDATE alt_toc_entry_number SET number=3 WHERE altTocEntryId=1",
        ]
        for statement in statements:
            with self.subTest(statement=statement):
                self.db.execute("SAVEPOINT mutation")
                self.db.execute(statement)
                self.assertNotEqual(original, self.state())
                self.db.execute("ROLLBACK TO mutation")
                self.db.execute("RELEASE mutation")

    def test_removed_source_is_reported_for_rebuild_and_cannot_remain_ready(self):
        self.artifact(); self.sync()
        self.db.execute("DELETE FROM line WHERE bookId=102")
        self.db.execute("DELETE FROM book WHERE id=102")
        self.db.commit()
        report = self.sync()
        self.assertTrue(report[0]["needsBuild"])
        self.assertEqual(self.db.execute("SELECT count(*) FROM fixed_page_edition WHERE inputHash=builtInputHash").fetchone()[0], 0)

    def test_unrelated_book_change_does_not_invalidate(self):
        original = self.state()
        self.db.execute("UPDATE line SET content='טקסט אחר' WHERE bookId=103")
        self.assertEqual(original, self.state())

    def test_content_hash_storage_field_does_not_change_fingerprint(self):
        original = self.state()
        self.db.execute("UPDATE book SET contentHash=1234 WHERE id=101")
        self.assertEqual(original, self.state())

    def test_split_and_inline_text_have_same_fingerprint(self):
        original = self.state()
        self.db.executescript("CREATE TABLE line_content(id INTEGER PRIMARY KEY,content TEXT NOT NULL); INSERT INTO line_content SELECT id,content FROM line; ALTER TABLE line DROP COLUMN content;")
        self.assertEqual(original, self.state())

    @unittest.skipIf(zstandard is None, "Requires real zstandard decoder")
    def test_compression_is_neutral_for_line_and_note_fingerprints(self):
        self.db.execute("INSERT INTO line_note VALUES(1001,0,2,'הערה חדשה')")
        original = self.state()
        compressor = zstandard.ZstdCompressor()
        for row in self.db.execute("SELECT id,content FROM line").fetchall():
            self.db.execute("UPDATE line SET content=? WHERE id=?", (compressor.compress(row[1].encode()), row[0]))
        self.db.execute("UPDATE line_note SET body=?", (compressor.compress("הערה חדשה".encode()),))
        self.assertEqual(original, self.state())

    def test_missing_duplicate_extra_and_changed_coverage_are_rejected(self):
        valid = self.record()
        variants = []
        missing = copy.deepcopy(valid); missing["coverage"].pop(); variants.append(missing)
        duplicate = copy.deepcopy(valid); duplicate["coverage"].append(copy.deepcopy(duplicate["coverage"][0])); variants.append(duplicate)
        extra = copy.deepcopy(valid); extra["coverage"][0]["element"] = 99; variants.append(extra)
        changed = copy.deepcopy(valid); changed["payload"]["els"][0]["runs"][0][0] += "!"; variants.append(changed)
        for record in variants:
            with self.subTest(record=record):
                with self.assertRaises(ValueError):
                    fp.verify_page(self.db, record, {101,102})

    def test_payload_must_be_readable_by_dart_page_parser(self):
        mutations = [
            lambda p: p.pop("boldEm"),
            lambda p: p.pop("leadEm"),
            lambda p: p["els"][0].pop("c"),
            lambda p: p["els"][0].update(c=[4]),
            lambda p: p["els"][0]["runs"][0].__setitem__(1, "not-flags"),
            lambda p: p["els"][0]["runs"][0].__setitem__(1, [4]),
            lambda p: p.update(v=True),
            lambda p: p.update(tract=42),
            lambda p: p.update(w=True),
            lambda p: p["els"][0].update(fs="large"),
            lambda p: p["els"][0].update(so="first"),
            lambda p: p["els"][0].update(ta=42),
            lambda p: p["els"][0].update(db=True),
            lambda p: p["els"][0].update(r=float("inf")),
        ]
        for number, mutate in enumerate(mutations):
            with self.subTest(mutation=number):
                record = self.record()
                mutate(record["payload"])
                with self.assertRaises(ValueError):
                    fp.verify_page(self.db, record, {101,102})

    def test_dart_integer_element_fields_use_signed_int64(self):
        for field in ("db", "so"):
            for value in (-(1 << 63), (1 << 63) - 1):
                with self.subTest(field=field, value=value):
                    record = self.record()
                    record["payload"]["els"][0][field] = value
                    fp.verify_page(self.db, record, {101, 102})
            for value in (-(1 << 63) - 1, 1 << 63, 1 << 73):
                with self.subTest(field=field, value=value):
                    record = self.record()
                    record["payload"]["els"][0][field] = value
                    with self.assertRaisesRegex(ValueError, field):
                        fp.verify_page(self.db, record, {101, 102})

    def test_wrong_source_identity_range_hash_and_dependency_are_rejected(self):
        variants = [{"title": "כותרת אחרת"}, {"firstLine": -1}, {"lastLine": 4}, {"firstLine": True}, {"contentSha256": "0"*64}, {"bookId": 103}, {"bookId": 101.0}, {"bookId": True}]
        for mutation in variants:
            with self.subTest(mutation=mutation):
                record = self.record()
                record["coverage"][0]["source"].update(mutation)
                with self.assertRaises(ValueError):
                    fp.verify_page(self.db, record, {101,102})

    def test_coverage_run_identity_requires_exact_integers(self):
        for field in ("element", "run"):
            for value in (False, 0.0, "0", -1):
                with self.subTest(field=field, value=value):
                    record = self.record()
                    record["coverage"][0][field] = value
                    with self.assertRaises(ValueError):
                        fp.verify_page(self.db, record, {101,102})

    def test_synthetic_run_requires_explicit_review_classification(self):
        record = self.record()
        run = record["coverage"][0]
        del run["source"]
        with self.assertRaises(ValueError):
            fp.verify_page(self.db, record, {101,102})
        run["reviewedUnrestricted"] = True
        fp.verify_page(self.db, record, {101,102})
        run["source"] = self.record()["coverage"][0]["source"]
        with self.assertRaises(ValueError):
            fp.verify_page(self.db, record, {101,102})

    def test_empty_artifact_and_wrong_edition_are_rejected(self):
        for changes in ({"editionId": "other"}, {"pages": []}):
            with self.subTest(changes=changes):
                artifact = self.artifact(); artifact.update(changes)
                (self.base / self.spec["artifact"]).write_text(json.dumps(artifact), encoding="utf-8")
                with self.assertRaises(ValueError):
                    self.sync()

    def test_invalid_later_page_rolls_back_metadata_and_prior_page(self):
        self.artifact(); self.sync()
        before = self.db.execute("SELECT * FROM fixed_page_edition").fetchall(), self.db.execute("SELECT * FROM fixed_page_page").fetchall()
        self.spec["recipe"]["rules"] = {"rev": 2}
        bad = self.record("ב"); bad["coverage"].pop()
        self.artifact([self.record(), bad])
        with self.assertRaises(ValueError):
            self.sync()
        self.assertEqual(before, (self.db.execute("SELECT * FROM fixed_page_edition").fetchall(), self.db.execute("SELECT * FROM fixed_page_page").fetchall()))

    def test_duplicate_page_rolls_back_deleted_prior_pages(self):
        self.artifact(); self.sync()
        before = self.db.execute("SELECT * FROM fixed_page_page").fetchall()
        self.artifact([self.record("ב"), self.record("ב")])
        with self.assertRaises(sqlite3.IntegrityError):
            self.sync()
        self.assertEqual(before, self.db.execute("SELECT * FROM fixed_page_page").fetchall())

    def test_removing_recipe_cascades_pages_and_dependencies(self):
        self.artifact(); self.sync()
        with self.db:
            self.assertEqual(fp.sync(self.db, {"editions": []}, self.base), [])
        for table in fp.SCHEMA["tables"]:
            self.assertEqual(self.db.execute(f'SELECT count(*) FROM {table["name"]}').fetchone()[0], 0)

    def test_undeclared_missing_and_duplicate_recipe_sources_fail(self):
        for ids in ([], [101,101], [999], [True], ["101"]):
            with self.subTest(ids=ids):
                spec = copy.deepcopy(self.spec); spec["books"] = ids
                with self.assertRaises(ValueError):
                    fp.input_state(self.db, spec, {})

    def test_artifact_path_cannot_escape_registry(self):
        self.spec["artifact"] = "../outside.json"
        with self.assertRaises(ValueError):
            self.sync()

    def test_cli_commits_data_and_writes_report(self):
        self.artifact()
        registry = self.base / "editions.json"; registry.write_text(json.dumps(self.registry), encoding="utf-8")
        report = self.base / "report.json"
        result = subprocess.run([sys.executable, str(Path(fp.__file__)), "--db", str(self.path), "--registry", str(registry), "--report", str(report)], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(json.loads(report.read_text(encoding="utf-8"))[0]["needsBuild"])
        self.assertEqual(self.db.execute("SELECT count(*) FROM fixed_page_page").fetchone()[0], 1)


    # ── input contract 3 ──────────────────────────────────────────────────────
    def contract3(self):
        spec = copy.deepcopy(self.spec)
        spec["recipe"]["contract"] = 3
        return spec

    def assert_mutations(self, spec, statements, changes):
        original = self.state(spec)
        for statement in statements:
            with self.subTest(statement=statement):
                self.db.execute("SAVEPOINT mutation")
                self.db.execute(statement)
                if changes:
                    self.assertNotEqual(original, self.state(spec))
                else:
                    self.assertEqual(original, self.state(spec))
                self.db.execute("ROLLBACK TO mutation")
                self.db.execute("RELEASE mutation")

    def test_contract3_ignores_links_toc_notes_and_metadata(self):
        self.assert_mutations(self.contract3(), [
            "UPDATE link_anchor SET charEnd=5 WHERE linkId=1",
            "INSERT INTO link VALUES(2,102,101)",
            "DELETE FROM link",
            "INSERT INTO line_note VALUES(1001,0,2,'note')",
            "UPDATE tocText SET text='other heading' WHERE id=1",
            "UPDATE tocEntry SET text='other heading' WHERE id=1",
            "UPDATE line_toc SET tocEntryId=2 WHERE lineId=1001",
            "UPDATE alt_toc_entry SET level=2 WHERE id=2",
            "UPDATE alt_toc_structure SET title='other' WHERE id=1",
            "UPDATE book SET contentHash=1234 WHERE id=101",
        ], changes=False)

    def test_contract3_tracks_title_line_index_reference_and_content(self):
        self.assert_mutations(self.contract3(), [
            "UPDATE line SET content='changed text' WHERE id=1001",
            "UPDATE line SET heRef='other reference' WHERE id=1002",
            "UPDATE line SET heRef=NULL WHERE id=2001",
            "UPDATE line SET lineIndex=5 WHERE id=1002",
            "UPDATE book SET title='other title' WHERE id=102",
            "INSERT INTO line VALUES(1003,101,2,NULL,'added line')",
            "DELETE FROM line WHERE id=1002",
        ], changes=True)

    def test_contract3_is_neutral_to_split_storage(self):
        spec = self.contract3()
        original = self.state(spec)
        self.db.executescript("CREATE TABLE line_content(id INTEGER PRIMARY KEY,content TEXT NOT NULL); INSERT INTO line_content SELECT id,content FROM line; ALTER TABLE line DROP COLUMN content;")
        self.assertEqual(original, self.state(spec))

    @unittest.skipIf(zstandard is None, "Requires real zstandard decoder")
    def test_contract3_hashes_decoded_content(self):
        spec = self.contract3()
        original = self.state(spec)
        compressor = zstandard.ZstdCompressor()
        for row in self.db.execute("SELECT id,content FROM line").fetchall():
            self.db.execute("UPDATE line SET content=? WHERE id=?", (compressor.compress(row[1].encode()), row[0]))
        self.assertEqual(original, self.state(spec))

    def test_undeclared_and_contract2_recipes_keep_the_previous_signature(self):
        sources = [[book, fp.fingerprint(self.db, book)] for book in self.spec["books"]]
        expected = fp.digest(fp.canonical({"contract": 2, "recipe": self.spec["recipe"], "inputs": sources}))
        self.assertEqual(expected, self.state())
        explicit = copy.deepcopy(self.spec)
        explicit["recipe"]["contract"] = 2
        self.assert_mutations(explicit, ["UPDATE link_anchor SET charEnd=5 WHERE linkId=1"], changes=True)
        self.assert_mutations(self.spec, ["UPDATE link_anchor SET charEnd=5 WHERE linkId=1"], changes=True)
        self.assertNotEqual(self.state(self.contract3()), self.state(explicit))

    def test_unknown_contract_is_rejected(self):
        for value in (1, 5, "3", True, 3.0, None):
            with self.subTest(value=value):
                spec = copy.deepcopy(self.spec)
                spec["recipe"]["contract"] = value
                with self.assertRaises(ValueError):
                    fp.input_state(self.db, spec, {})

    def test_contract3_edition_stays_ready_after_a_link_change(self):
        for contract in (2, 3):
            with self.subTest(contract=contract):
                self.db.execute("DELETE FROM fixed_page_edition")
                self.db.execute("UPDATE link_anchor SET charEnd=4 WHERE linkId=1")
                self.spec["recipe"]["contract"] = contract
                self.artifact()
                self.assertFalse(self.sync()[0]["needsBuild"])
                self.db.execute("UPDATE link_anchor SET charEnd=5 WHERE linkId=1")
                self.assertEqual(self.sync()[0]["needsBuild"], contract == 2)

    def test_contract3_artifact_refreshes_a_changed_dependency_hash(self):
        self.spec["recipe"]["contract"] = 3
        self.artifact()
        self.assertFalse(self.sync()[0]["needsBuild"])
        # contentHash is not a contract 3 input. When it changes, the unchanged
        # artifact still matches and its import records the new dependency hash.
        self.db.execute("UPDATE book SET contentHash=12 WHERE id=101")
        self.assertFalse(self.sync()[0]["needsBuild"])
        self.assertEqual(self.db.execute("SELECT contentHash FROM fixed_page_dependency WHERE bookId=101").fetchone(), ("12",))

    # ── declared empty pages ──────────────────────────────────────────────────
    def empty_record(self, page="ב", volume="הלכות תשובה"):
        record = self.record(page, volume)
        record["payload"]["els"] = []
        record["coverage"] = []
        return record

    def test_undeclared_empty_page_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "Empty or malformed page"):
            fp.verify_page(self.db, self.empty_record(), {101, 102})
        self.artifact([self.record(), self.empty_record()])
        with self.assertRaisesRegex(ValueError, "Empty or malformed page"):
            self.sync()
        self.assertEqual(self.db.execute("SELECT count(*) FROM fixed_page_page").fetchone()[0], 0)

    def test_declared_empty_page_is_imported(self):
        self.spec["emptyPages"] = [{"tract": "הלכות תשובה", "page": "ב"}]
        self.artifact([self.record(), self.empty_record()])
        self.assertFalse(self.sync()[0]["needsBuild"])
        rows = self.db.execute("SELECT page,ordinal,coverageJson FROM fixed_page_page ORDER BY ordinal").fetchall()
        self.assertEqual(rows, [("א", 0, rows[0][2]), ("ב", 1, "[]")])
        self.assertFalse(self.sync()[0]["needsBuild"])

    def test_empty_page_declaration_must_match_the_artifact(self):
        for declared in ([{"tract": "הלכות תשובה", "page": "ג"}], [{"tract": "הלכות תשובה", "page": "א"}]):
            with self.subTest(declared=declared):
                self.spec["emptyPages"] = declared
                self.artifact()
                with self.assertRaisesRegex(ValueError, "absent or not empty"):
                    self.sync()

    def test_malformed_empty_page_declaration_is_rejected(self):
        entry = {"tract": "הלכות תשובה", "page": "ב"}
        for declared in ({}, [["הלכות תשובה", "ב"]], [{"tract": "הלכות תשובה"}], [{**entry, "x": 1}],
                         [{"tract": "", "page": "ב"}], [entry, dict(entry)]):
            with self.subTest(declared=declared):
                self.spec["emptyPages"] = declared
                self.artifact()
                with self.assertRaises(ValueError):
                    self.sync()

    def test_malformed_page_identity_is_a_value_error_with_declared_empty_pages(self):
        declared = frozenset({("הלכות תשובה", "ב")})
        for identity in ({"tract": ["הלכות תשובה"]}, {"page": {"x": 1}}, {"tract": 7}):
            for record in (self.record(), self.empty_record()):
                with self.subTest(identity=identity, empty=not record["payload"]["els"]):
                    record["payload"].update(identity)
                    with self.assertRaises(ValueError):
                        fp.verify_page(self.db, record, {101, 102}, empty_pages=declared)

    def test_withdrawn_declaration_reverifies_an_unchanged_artifact(self):
        self.spec["emptyPages"] = [{"tract": "הלכות תשובה", "page": "ב"}]
        self.artifact([self.record(), self.empty_record()])
        self.sync()
        del self.spec["emptyPages"]
        with self.assertRaisesRegex(ValueError, "Empty or malformed page"):
            self.sync()
        self.assertEqual(self.db.execute("SELECT count(*) FROM fixed_page_page").fetchone()[0], 2)

    # ── pinned artifact directory ─────────────────────────────────────────────
    def directory_artifact(self, state=None, editions_dir="built"):
        directory = self.base / editions_dir
        directory.mkdir(exist_ok=True)
        artifact = {"editionId": self.spec["id"], "inputHash": state or self.state(), "pages": [self.record()]}
        (directory / f"{self.spec['id']}.json").write_text(json.dumps(artifact, ensure_ascii=False), encoding="utf-8")
        return directory

    def sync_dir(self, directory, registry=None):
        with self.db:
            return fp.sync(self.db, registry or self.registry, self.base, artifact_dir=directory)

    def test_directory_artifact_is_imported(self):
        self.spec.pop("artifact")
        directory = self.directory_artifact()
        self.assertTrue(self.sync()[0]["needsBuild"])
        self.assertFalse(self.sync_dir(directory)[0]["needsBuild"])
        self.assertEqual(self.db.execute("SELECT count(*) FROM fixed_page_page").fetchone()[0], 1)

    def test_directory_artifact_takes_precedence_over_the_registry_artifact(self):
        self.artifact(state="0" * 64)
        directory = self.directory_artifact()
        self.assertTrue(self.sync()[0]["needsBuild"])
        self.assertFalse(self.sync_dir(directory)[0]["needsBuild"])

    def test_mismatched_directory_artifact_fails_instead_of_being_ignored(self):
        directory = self.directory_artifact(state="0" * 64)
        with self.assertRaisesRegex(ValueError, "does not match its input state"):
            self.sync_dir(directory)
        self.assertEqual(self.db.execute("SELECT count(*) FROM fixed_page_edition").fetchone()[0], 0)

    def test_artifact_directory_must_exist(self):
        with self.assertRaisesRegex(ValueError, "does not exist"):
            self.sync_dir(self.base / "absent")

    def test_every_registry_edition_id_is_a_plain_file_name(self):
        for edition_id in ("../escape", "a/b", ".hidden", "-option", "with space", "x" * 129, "מהדורה"):
            with self.subTest(edition_id=edition_id):
                spec = copy.deepcopy(self.spec)
                spec["id"] = edition_id
                with self.assertRaisesRegex(ValueError, "must match"):
                    self.sync({"editions": [spec]})
        for edition_id in ("a", "A.b_c-1", "x" * 128):
            with self.subTest(edition_id=edition_id):
                self.assertEqual(list(fp.registry_editions({"editions": [{"id": edition_id}]})), [edition_id])

    def test_registry_artifact_is_used_and_announced_when_the_directory_has_none(self):
        self.artifact()
        directory = self.base / "built"
        directory.mkdir()
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            self.assertFalse(self.sync_dir(directory)[0]["needsBuild"])
        self.assertIn("::notice::artifact directory has no rambam-teshuva.json", output.getvalue())

    def test_cli_accepts_an_artifact_directory(self):
        self.spec.pop("artifact")
        directory = self.directory_artifact()
        registry = self.base / "editions.json"; registry.write_text(json.dumps(self.registry), encoding="utf-8")
        report = self.base / "report.json"
        result = subprocess.run([sys.executable, str(Path(fp.__file__)), "--db", str(self.path), "--registry", str(registry),
                                 "--artifact-dir", str(directory), "--report", str(report)], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(json.loads(report.read_text(encoding="utf-8"))[0]["needsBuild"])


if __name__ == "__main__":
    unittest.main()
