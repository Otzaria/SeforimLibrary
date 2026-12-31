"""Reviewed Mikraot source subsets and conversion retain the canonical payloads."""
import collections
import contextlib
import copy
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
import test_fixed_pages_v2 as fixtures_v2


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
    def write_book(self, contents=None, runs=None):
        """Write a frozen one-page book; `contents` replaces source lines 0, `runs` the anchored runs."""
        for book_id, content in (contents or {}).items():
            self.fixture.db.execute("UPDATE line SET content=? WHERE bookId=? AND lineIndex=0", (content, book_id))
        self.record = self.fixture.record()
        payload = self.record["payload"]
        sources = [c["source"] for c in self.record["coverage"]]
        for source in sources:
            line = [[0, self.fixture.db.execute("SELECT content FROM line WHERE bookId=? AND lineIndex=0",
                                                (source["bookId"],)).fetchone()[0]]]
            source["contentSha256"] = fixtures.source_hash(line)
        payload["srcs"] = [{"ref": self.fixture.db.execute("SELECT heRef FROM line WHERE bookId=? AND lineIndex=0",
                                                           (s["bookId"],)).fetchone()[0],
                            "title": s["title"], "lineIndex": 0} for s in sources]
        if runs is None:
            for i, run in enumerate(payload["els"][0]["runs"]):
                run.append([i, 0, len(run[0].split())])
        else:
            payload["els"][0]["runs"] = runs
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
        self.sequence = sequence

    def setUp(self):
        self.fixture = fixtures.FixedPagesTest()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        # The converter writes format 2, whose import compresses each page with the library's dictionary.
        dictionary = fixtures_v2.DICTIONARY.read_bytes()
        self.fixture.db.execute("CREATE TABLE zstd_dict(id INTEGER PRIMARY KEY, dict BLOB NOT NULL)")
        self.fixture.db.execute("INSERT INTO zstd_dict VALUES (?,?)",
                                (zstandard.ZstdCompressionDict(dictionary).dict_id(), dictionary))
        self.fixture.db.commit()
        self.root = self.fixture.base / "reviewed"
        self.book = self.root / "Genesis"
        self.book.mkdir(parents=True)
        self.write_book()
        self.fonts = self.fixture.base / "fonts"
        self.fonts.mkdir()
        (self.fonts / "Font.ttf").write_bytes(b"font")
        self.font_manifest = self.fixture.base / "font-manifest.json"
        mg.write_json(self.font_manifest, {"files": [{"file": "Font.ttf", "license": "OFL-1.1",
                        "sha256": hashlib.sha256(b"font").hexdigest(), "size": 4}]})
        license_directory = self.fixture.base / "empty-licenses"
        license_directory.mkdir()
        (license_directory / "LICENSE").write_text("Original layout license\n", encoding="utf-8")

    def convert(self, database=None, **options):
        with mock.patch.object(mg, "DATA", self.fixture.base / "empty-licenses"):
            return mg.convert_all(self.fixture.db if database is None else database,
                                  self.root, self.fixture.base / "bundle", "a" * 40,
                                  font_directory=self.fonts, book_keys=["Genesis"], baseline_path=self.baseline,
                                  font_manifest_path=self.font_manifest, **options)

    def test_compressed_bundle_import_preserves_every_payload_field(self):
        result = self.convert()
        artifact_path = Path(result["artifactFiles"][0])
        artifact, sha = fp.read_artifact(artifact_path, None)
        with artifact_path.open("rb") as stream, zstandard.ZstdDecompressor().stream_reader(stream) as reader:
            self.assertEqual(fp.canonical(artifact).encode(), reader.read())
        self.assertEqual(self.record["payload"], artifact["pages"][0]["payload"])
        self.assertNotIn("audit", artifact["pages"][0])
        self.assertEqual(sha, result["manifest"]["files"][artifact_path.name]["sha256"])
        self.assertEqual("Original layout license\n", (artifact_path.parent / "LICENSE").read_text(encoding="utf-8"))
        self.assertIn("LICENSE", result["manifest"]["files"])
        spec = result["registry"]["editions"][0]
        self.assertEqual({"approvedTypographySha256": "b" * 64}, spec["recipe"]["rules"])
        self.assertFalse(fp.sync(self.fixture.db, result["registry"], artifact_path.parent)[0]["needsBuild"])
        frame = self.fixture.db.execute("SELECT payload FROM fixed_page_page").fetchone()[0]
        dictionary = zstandard.ZstdCompressionDict(self.fixture.db.execute("SELECT dict FROM zstd_dict").fetchone()[0])
        stored = json.loads(zstandard.ZstdDecompressor(dict_data=dictionary).decompress(frame))
        self.assertEqual(self.record["payload"], stored)
        self.assertEqual(2, artifact["formatVersion"])
        self.assertEqual(sorted(c["source"]["bookId"] for c in self.record["coverage"]),
                         [c["bookId"] for c in artifact["pages"][0]["coverage"]])

    def test_books_converted_together_are_the_artifacts_converted_one_by_one(self):
        with mock.patch.object(mg, "_convert_books", wraps=mg._convert_books) as convert:
            self.convert()
        (directory, first, *rest), = convert.call_args.args[1]
        self.fixture.db.commit()
        jobs = [(directory, first.with_name(f"together-{number}"), *rest) for number in range(3)]
        path = self.fixture.db.execute("PRAGMA database_list").fetchone()[2]
        receipts = mg._convert_books(path, jobs)
        self.assertEqual(receipts, mg._convert_books(self.fixture.db, [(directory, first.with_name("alone"), *rest)]) * 3)
        for _, together, *_ in jobs:
            self.assertEqual(together.read_bytes(), first.read_bytes())
        with self.assertRaisesRegex(ValueError, "changed the reviewed page payload sequence"):
            mg._convert_books(path, [jobs[0], (*jobs[1][:-1], "0" * 64)])

    def test_sources_are_rechecked_in_the_conversion_snapshot(self):
        self.fixture.db.commit()
        convert_books = mg._convert_books

        def change_source_then_convert(database, jobs):
            # This signed line is not printed on the fixture's page, so page checks cannot catch it.
            with self.fixture.db:
                self.fixture.db.execute("UPDATE line SET content='changed' WHERE bookId=101 AND lineIndex=1")
            return convert_books(database, jobs)

        with mock.patch.object(mg, "_convert_books", side_effect=change_source_then_convert):
            with self.assertRaisesRegex(ValueError, "source content changed"):
                self.convert(database=self.fixture.path)
        self.assertFalse((self.fixture.base / "bundle" / "registry.json").exists())
        self.assertEqual([], list((self.fixture.base / "bundle").glob("*.json.zst*")))

    def test_a_reviewed_run_without_a_source_gets_an_explicit_null_anchor(self):
        runs = [["כל מצות שבתורה", [], [0, 0, 3]], [" ", []], ["(א)", ["small"]], ["כתב רבינו", [], [1, 0, 2]]]
        self.write_book(runs=runs)
        result = self.convert()
        artifact, _ = fp.read_artifact(Path(result["artifactFiles"][0]), None)
        page = artifact["pages"][0]
        self.assertEqual([[0, 0, 3], None, None, [1, 0, 2]],
                         [run[2] if len(run) > 2 else None for run in page["payload"]["els"][0]["runs"]])
        self.assertEqual([3, 2, 3, 3], [len(run) for run in page["payload"]["els"][0]["runs"]])
        self.assertEqual(1, result["manifest"]["editions"][0]["anchorWords"]["unsourcedRuns"])
        self.assertEqual([101, 102], [source["bookId"] for source in page["coverage"]])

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

    def test_private_build_accepts_a_registry_with_release_pins(self):
        # prepare hands editions.json as is; its pin is not part of the recipe or the input.
        first = self.convert()
        pinned = {k: v for k, v in first["registry"]["editions"][0].items() if k != "artifact"}
        entry = first["manifest"]["editions"][0]
        pinned["releaseAsset"] = {"repo": "Otzaria/tzurat-hadaf-editions", "tag": "seed-1",
                                  "name": pinned["id"] + ".json.zst", "sha256": entry["sha256"],
                                  "bytes": entry["size"], "decodedSha256": entry["decodedSha256"],
                                  "inputHash": entry["inputHash"]}
        pinned["presentation"] = {"group": {"id": "mikraot-gedolot", "title": "מקראות גדולות", "order": 1},
                                  "primaryBooks": [101], "firstSide": "right"}
        fp.release_asset_pin(pinned)
        self.assertEqual(entry["inputHash"], fp.input_state(self.fixture.db, pinned, {})[0])
        with mock.patch.object(mg, "DATA", self.fixture.base / "empty-licenses"):
            result = mg.convert_all(self.fixture.db, self.root, self.fixture.base / "second", "a" * 40,
                                    font_directory=self.fonts, book_keys=["Genesis"],
                                    registry={"editions": [pinned]},
                                    baseline_path=self.baseline, font_manifest_path=self.font_manifest)
        candidate = result["registry"]["editions"][0]
        self.assertNotIn("releaseAsset", candidate)
        self.assertEqual(pinned["id"] + ".json.zst", candidate["artifact"])
        self.assertEqual(pinned["recipe"], candidate["recipe"])
        self.assertEqual(pinned["presentation"], candidate["presentation"])
        self.assertEqual(entry["inputHash"], result["manifest"]["editions"][0]["inputHash"])
        self.assertEqual(entry["sha256"], result["manifest"]["editions"][0]["sha256"])
        # The returned bundle does not share mutable UI metadata with its input registry.
        candidate["presentation"]["primaryBooks"].append(102)
        self.assertEqual([101], pinned["presentation"]["primaryBooks"])

    def test_invalid_presentation_is_rejected_before_conversion(self):
        spec = {**self.fixture.spec, "presentation": {"primaryBooks": [999]}}
        with self.assertRaisesRegex(ValueError, "primaryBooks must be distinct books of the edition"):
            self.convert(registry={"editions": [spec]})
        self.assertFalse((self.fixture.base / "bundle").exists())

    def test_engine_anchors_become_daf_format_words(self):
        # The engine split בְּרֵאשִׁית at its large letter; DAF-FORMAT keeps one word.
        runs = [["בְּ", ["cap"], [0, 0, 1]], ["רֵאשִׁית בָּרָא", [], [0, 1, 2]], ["כתב רבינו", [], [1, 0, 2]]]
        self.write_book({101: "<big>בְּ</big>רֵאשִׁית בָּרָא"}, runs)
        result = self.convert()
        artifact, _ = fp.read_artifact(Path(result["artifactFiles"][0]), None)
        payload = artifact["pages"][0]["payload"]
        self.assertEqual([[0, 0, 1], [0, 0, 2], [1, 0, 2]], [run[2] for run in payload["els"][0]["runs"]])
        stored = copy.deepcopy(payload)
        frozen = json.loads((self.book / "pages.ndjson").read_text(encoding="utf-8"))["payload"]
        for run in frozen["els"][0]["runs"]:
            run[2] = None
        for run in payload["els"][0]["runs"]:
            run[2] = None
        self.assertEqual(frozen, payload)
        entry = result["manifest"]["editions"][0]
        self.assertEqual(self.sequence, entry["payloadSequenceSha256"])
        self.assertNotEqual(self.sequence, entry["artifactPayloadSequenceSha256"])
        self.assertEqual({"words": "DAF-FORMAT", "anchoredRuns": 3, "changedAnchors": 1}, entry["anchorWords"])
        coverage = artifact["pages"][0]["coverage"]
        engine = json.loads((self.book / "pages.ndjson").read_text(encoding="utf-8"))["payload"]
        fp.verify_page_v2(self.fixture.db, {"payload": stored, "coverage": coverage}, {101, 102})
        with self.assertRaisesRegex(ValueError, "exceed the line's 2 words"):
            fp.verify_page_v2(self.fixture.db, {"payload": engine, "coverage": coverage}, {101, 102})

    def test_anchor_beyond_the_line_stops_conversion(self):
        self.write_book(runs=[["כל מצות שבתורה", [], [0, 1, 3]], ["כתב רבינו", [], [1, 0, 2]]])
        with self.assertRaisesRegex(mg.AnchorError, "element 0, run 0, line 0 .*exceeds the line's 3 tokens"):
            self.convert()
        self.assertEqual([], list((self.fixture.base / "bundle").glob("*.json.zst*")))

    def test_anchor_with_other_text_stops_conversion(self):
        self.write_book(runs=[["כל מצות", [], [0, 1, 2]], ["כתב רבינו", [], [1, 0, 2]]])
        with self.assertRaisesRegex(mg.AnchorError, "differs from its anchored words"):
            self.convert()
        self.assertEqual([], list((self.fixture.base / "bundle").glob("*.json.zst*")))


class AnchorWordsTest(unittest.TestCase):
    """Each way a tag splits an engine token, mapped onto DAF-FORMAT words."""

    def check(self, content, engine, daf, anchors):
        words = mg.AnchorWords(content)
        self.assertEqual(engine, mg.engine_tokens(content))
        self.assertEqual(daf, words.words)
        for (first, count), expected in anchors.items():
            self.assertEqual(expected, words.convert(first, count))

    def test_large_and_small_letters(self):
        self.check("<big>בְּ</big>רֵאשִׁית בָּרָא", ["בְּ", "רֵאשִׁית", "בָּרָא"], ["בְּרֵאשִׁית", "בָּרָא"],
                   {(0, 1): (0, 1, 0, 8, False), (1, 2): (0, 2, 3, 0, False), (0, 3): (0, 2, 0, 0, False)})
        self.check("וַיִּקְרָ<small>א</small> אֶל", ["וַיִּקְרָ", "א", "אֶל"], ["וַיִּקְרָא", "אֶל"],
                   {(1, 1): (0, 1, 9, 0, False), (2, 1): (1, 1, 0, 0, False)})

    def test_partly_bold_word(self):
        self.check("<b>וַיֹּא</b>מֶר משה", ["וַיֹּא", "מֶר", "משה"], ["וַיֹּאמֶר", "משה"],
                   {(0, 2): (0, 1, 0, 0, False), (2, 1): (1, 1, 0, 0, False)})

    def test_superscript_inside_a_word(self):
        self.check("עמוד<sup>א</sup> שני", ["עמוד", "א", "שני"], ["עמודא", "שני"],
                   {(1, 2): (0, 2, 4, 0, False)})

    def test_italic_word_with_its_comma(self):
        self.check("<i>שלום</i>, עולם", ["שלום", ",", "עולם"], ["שלום,", "עולם"],
                   {(1, 1): (0, 1, 4, 0, False), (2, 1): (1, 1, 0, 0, False)})

    def test_line_breaks(self):
        # br is a space in both; hr is a space only to the engine.
        self.check("א<br>ב<hr>ג ד", ["א", "ב", "ג", "ד"], ["א", "בג", "ד"],
                   {(0, 1): (0, 1, 0, 0, False), (2, 2): (1, 2, 1, 0, False)})

    def test_entities_and_tag_like_text(self):
        self.check("א&nbsp;ב <מילה> ג", ["א", "ב", "<", "מילה>", "ג"], ["א", "ב", "ג"],
                   {(1, 1): (1, 1, 0, 0, False), (2, 2): (2, 1, 0, 0, True)})

    def test_anchor_beyond_the_tokens_is_an_error(self):
        with self.assertRaisesRegex(mg.AnchorError, "exceeds the line's 2 tokens"):
            mg.AnchorWords("א ב").convert(1, 2)

    def test_other_character_differences_are_errors(self):
        with mock.patch.object(mg, "engine_tokens", return_value=["א", "x"]):
            with self.assertRaisesRegex(mg.AnchorError, "disagree"):
                mg.AnchorWords("א ב")

    def test_reviewed_display_differences(self):
        words = mg.AnchorWords("(יד) וַיֹּאמֶר {פ} בָּאת? הָאָרֶץ")
        self.assertIsNone(mg.check_anchor(words, ["וַיֹּאמֶר", [], [0, 1, 1]]))
        self.assertEqual("punctuation", mg.check_anchor(words, ["יד", [], [0, 0, 1]]))
        self.assertEqual("punctuation", mg.check_anchor(words, ["באת", [], [0, 3, 1]]))
        self.assertEqual("punctuation", mg.check_anchor(words, ["הָאָרֶץ:", [], [0, 4, 1]]))
        self.assertEqual("parasha-marker", mg.check_anchor(words, [" פפפ", [], [0, 2, 1]]))
        with self.assertRaisesRegex(mg.AnchorError, "differs"):
            mg.check_anchor(words, ["ססס", [], [0, 2, 1]])
        with self.assertRaisesRegex(mg.AnchorError, "the run has 2 words but its anchor names 1"):
            mg.check_anchor(words, ["יד וַיֹּאמֶר", [], [0, 0, 1]])
        with self.assertRaisesRegex(mg.AnchorError, "exceed the line's 5 words"):
            mg.check_anchor(words, ["הָאָרֶץ", [], [0, 4, 2]])

    def test_each_source_of_a_page_is_covered_once(self):
        passage = {"bookId": 7, "title": "ספר", "firstLine": 3, "lastLine": 4, "contentSha256": "x"}
        other = {"bookId": 7, "title": "ספר", "firstLine": 1, "lastLine": 1, "contentSha256": "y"}
        # The two lines of the passage carry equal copies of its range, as in a parsed input.
        coverage = {("ספר", 3): passage, ("ספר", 4): dict(passage), ("ספר", 1): other}
        payload = {"srcs": [{"title": "ספר", "lineIndex": line} for line in (3, 4, 1)],
                   "els": [{"runs": [["א", [], [0, word, 1]] for word in range(5)]},
                           {"runs": [["א", [], [1, 0, 1]], ["א", [], [2, 0, 1]], ["א", [], [0, 9, 1]], ["ב", []], [" ", []]]}]}
        tally = collections.Counter()
        with mock.patch.object(mg.fp, "canonical", wraps=mg.fp.canonical) as canonical:
            self.assertEqual([other, passage], mg.format_2_coverage(payload, coverage, tally))
        self.assertEqual(3, canonical.call_count)
        self.assertEqual({"unsourcedRuns": 1}, dict(tally))
        self.assertIsNone(payload["els"][1]["runs"][3][2])

    def test_normalized_page_changes_only_anchor_words(self):
        payload = {"tract": "ת", "page": "א", "srcs": [{"ref": "0", "title": "ס", "lineIndex": 0}],
                   "els": [{"runs": [["בְּ", ["big"], [0, 0, 1]], ["רֵאשִׁית", [], [0, 1, 1]], [" ", []],
                                     ["בלי מקור", [], None]]}]}
        words = mg.AnchorWords("<big>בְּ</big>רֵאשִׁית")
        normalized, tally = mg.normalize_page_anchors(payload, lambda source: words)
        self.assertEqual([[0, 0, 1], [0, 0, 1]], [run[2] for run in normalized["els"][0]["runs"][:2]])
        self.assertEqual([0, 1, 1], payload["els"][0]["runs"][1][2])
        self.assertEqual({"anchoredRuns": 2, "changedAnchors": 1}, dict(tally))


class ConversionResourcesTest(unittest.TestCase):
    def test_books_share_the_cpu_budget_and_keep_receipt_order(self):
        jobs = list(range(5))
        for cpus in (None, 1, 2, 3, 4, 10, 32):
            with self.subTest(cpus=cpus), \
                    mock.patch.object(mg.os, "process_cpu_count", return_value=cpus, create=True), \
                    mock.patch.object(mg, "_convert_book", side_effect=lambda db, job, threads: job) as convert, \
                    mock.patch.object(mg, "ProcessPoolExecutor") as executor:
                executor.return_value.__enter__.return_value.map.side_effect = map
                self.assertEqual(jobs, mg._convert_books("source.db", jobs))
                workers = executor.call_args.args[0] if executor.called else 1
                threads = {call.args[2] for call in convert.call_args_list}
                self.assertEqual(1, len(threads))
                self.assertGreaterEqual(next(iter(threads)), 1)
                self.assertLessEqual(workers * (1 + next(iter(threads))), max(2, cpus or 1))

    def test_caller_connection_stays_in_the_current_process(self):
        with contextlib.closing(sqlite3.connect(":memory:")) as db, \
                mock.patch.object(mg, "_convert_book", side_effect=lambda db, job, threads: job), \
                mock.patch.object(mg, "ProcessPoolExecutor") as executor:
            self.assertEqual([1, 2], mg._convert_books(db, [1, 2]))
            executor.assert_not_called()


class DeclaredEditionsTest(unittest.TestCase):
    """The five declared books retain reviewed provenance, including any remaining R031 seed editions."""

    def test_declarations_match_their_reviewed_recipes(self):
        registry = json.loads((mg.ROOT / "fixed-pages/editions.json").read_text(encoding="utf-8"))
        baseline = json.loads((mg.DATA / "approved-r031.json").read_text(encoding="utf-8"))
        manifest = json.loads((mg.DATA / "fonts.json").read_text(encoding="utf-8"))
        fonts = manifest["files"]
        import private_fixed_page_engine as bridge
        adopted = json.loads((mg.DATA / "bundle-manifest.json").read_text(encoding="utf-8"))
        self.assertEqual(bridge.verify_adopted(mg.ROOT / "fixed-pages")["editions"], 5)
        engine = bridge.SEED_ENGINE["sha"]
        # Other books may be registered beside this family.
        specs = {k: v for k, v in fp.registry_editions(registry).items() if k.startswith("mikra-")}
        self.assertEqual([baseline["books"][key]["editionId"] for key in mg.BOOKS], list(specs))
        for key in mg.BOOKS:
            approved = baseline["books"][key]
            spec = specs[approved["editionId"]]
            with self.subTest(edition=spec["id"]):
                # Every edition is a reviewed release asset, never an artifact in the tree.
                self.assertEqual({"id", "title", "books", "formatVersion", "recipe", "embedFonts",
                                  "productionReceipt", "releaseAsset", "presentation"}, set(spec))
                order = list(mg.BOOKS).index(key) + 1
                self.assertEqual({"group": {"id": "mikraot-gedolot", "title": "מקראות גדולות", "order": order},
                                  "primaryBooks": [order]}, fp.declared_presentation(spec))
                pin = fp.release_asset_pin(spec)
                self.assertEqual((pin["repo"], pin["name"]),
                                 (bridge.EDITIONS_REPO, spec["id"] + ".json.zst"))
                self.assertTrue(spec["id"].startswith("mikra-"))
                self.assertTrue(spec["title"].startswith("מקראות גדולות — ספר "))
                self.assertEqual(2, fp.edition_format(spec))
                fp.validate_recipe(spec)
                if adopted["reviews"][spec["id"]] == bridge.SEED_ORIGIN:
                    self.assertEqual(approved["pagesSha256"], spec["productionReceipt"]["pagesSha256"])
                    self.assertEqual(sorted(approved["books"]), spec["books"])
                    self.assertTrue({str(book) for book in spec["books"]} <= set(baseline["sourceFingerprints"]))
                    self.assertEqual({"contract": 3, "generator": engine,
                                      "rules": {"approvedTypographySha256": approved["approvedTypographySha256"]},
                                      "renderer": approved["requiredRenderer"] + "+" + engine,
                                      "fonts": {font["file"]: font["sha256"] for font in fonts},
                                      "pageWidth": approved["pageWidth"], "pageHeight": approved["pageHeight"],
                                      "composeFonts": manifest["composeFonts"]},
                                     spec["recipe"])
                    self.assertEqual([{k: font[k] for k in ("file", "license", "bold") if k in font} for font in fonts],
                                     spec["embedFonts"])
                for file, _ in fp.declared_fonts(spec).values():
                    self.assertEqual(spec["recipe"]["fonts"][file],
                                     mg.file_sha256(mg.ROOT / "fixed-pages/fonts" / file))

    def test_adopted_tree_is_verified_and_has_no_local_artifacts(self):
        import private_fixed_page_engine as bridge
        self.assertEqual(bridge.verify_adopted(mg.ROOT / "fixed-pages")["editions"], 5)
        self.assertEqual(list(mg.DATA.rglob("*.json.zst")), [])


if __name__ == "__main__":
    unittest.main()
