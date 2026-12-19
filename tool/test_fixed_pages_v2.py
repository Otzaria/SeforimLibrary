"""Format 2 fixed pages: one Zstd frame per page and a per-page source list."""
import contextlib
import copy
import hashlib
import io
import json
from pathlib import Path
import re
import sqlite3
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import fixed_pages as fp
import fixed_page_gate as gate

try:
    import zstandard
except ImportError:
    zstandard = None

ROOT = Path(__file__).resolve().parents[1]
CODEC = ROOT / "generator/common/src/jvmMain/kotlin/io/github/kdroidfilter/seforimlibrary/common/db/LineContentCompression.kt"
DICTIONARY = ROOT / "generator/common/src/jvmMain/resources/zstd/line_content.zdict"
RAMBAM = "משנה תורה, הלכות תשובה"
KESEF = "כסף משנה על משנה תורה, הלכות תשובה"


def source_hash(rows):
    return hashlib.sha256(json.dumps(rows, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()


def source(book_id, title, first, rows):
    return {"bookId": book_id, "title": title, "firstLine": first, "lastLine": first + len(rows) - 1,
            "contentSha256": source_hash([[first + i, text] for i, text in enumerate(rows)])}


class DictionaryPinTest(unittest.TestCase):
    def test_pinned_dictionary_matches_the_line_codec(self):
        constant = re.search(r'DICT_SHA256: String = "([0-9a-f]{64})"', CODEC.read_text(encoding="utf-8")).group(1)
        self.assertEqual(fp.LINE_DICTIONARY_SHA256, constant)
        self.assertEqual(hashlib.sha256(DICTIONARY.read_bytes()).hexdigest(), constant)

    def test_schema_accepts_format_1_and_2_and_stores_payload_as_blob(self):
        with contextlib.closing(sqlite3.connect(":memory:")) as db:
            db.execute("CREATE TABLE book(id INTEGER PRIMARY KEY,title TEXT,contentHash INTEGER)")
            fp.ensure_schema(db)
            for version in (1, 2):
                db.execute("INSERT INTO fixed_page_edition VALUES (?,?,?,?,?,?)", (f"e{version}", "t", version, "{}", "i", None))
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute("INSERT INTO fixed_page_edition VALUES ('e3','t',3,'{}','i',NULL)")
            columns = {row[1]: row[2] for row in db.execute("PRAGMA table_info(fixed_page_page)")}
            self.assertEqual(columns["payload"], "BLOB")
            fp.require_current_schema(db)


@unittest.skipIf(zstandard is None, "zstandard is required for format 2")
class FormatTwoTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name)
        self.db = self.connect(self.base / "seforim.db")
        self.spec = {
            "id": "rambam-teshuva", "title": "רמב״ם עם מפרשיו", "books": [101, 102], "formatVersion": 2,
            "recipe": {"generator": "g", "rules": {"rev": 1}, "renderer": "0.9.0", "fonts": {"f": "1"}, "contract": 3},
            "artifact": "reviewed.json",
        }
        self.registry = {"editions": [self.spec]}

    def connect(self, path, dictionary=True):
        db = sqlite3.connect(path)
        self.addCleanup(db.close)
        db.executescript("""
            PRAGMA foreign_keys=ON;
            CREATE TABLE schema_meta(key TEXT PRIMARY KEY,value TEXT);
            INSERT INTO schema_meta VALUES('db_schema_version','8');
            CREATE TABLE book(id INTEGER PRIMARY KEY,title TEXT NOT NULL,contentHash INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE line(id INTEGER PRIMARY KEY,bookId INTEGER NOT NULL REFERENCES book(id),lineIndex INTEGER NOT NULL,heRef TEXT,content TEXT NOT NULL);
        """)
        db.executemany("INSERT INTO book VALUES (?,?,?)", [(101, RAMBAM, 11), (102, KESEF, 22)])
        db.executemany("INSERT INTO line VALUES (?,?,?,?,?)", [
            (1001, 101, 0, "תשובה א א", "כל מצות שבתורה"), (1002, 101, 1, "תשובה א ב", "כיצד מתודין"),
            (2001, 102, 0, "כסף משנה א א", "כתב רבינו")])
        if dictionary:
            data = DICTIONARY.read_bytes()
            db.execute("CREATE TABLE zstd_dict(id INTEGER PRIMARY KEY, dict BLOB NOT NULL)")
            db.execute("INSERT INTO zstd_dict VALUES (?,?)", (zstandard.ZstdCompressionDict(data).dict_id(), data))
        db.commit()
        return db

    def record(self, page="א", volume="הלכות תשובה"):
        payload = {"v": 1, "tract": volume, "page": page, "w": 600, "h": 900, "boldEm": 1, "leadEm": 1,
                   "srcs": [{"ref": "תשובה א א", "title": RAMBAM, "lineIndex": 0},
                            {"ref": "תשובה א ב", "title": RAMBAM, "lineIndex": 1},
                            {"ref": "כסף משנה א א", "title": KESEF, "lineIndex": 0}],
                   "els": [{"c": ["line", "t"], "runs": [
                       ["כל מצות", [], [0, 0, 2]], [" ", []], ["שבתורה", ["b"], [0, 2, 1]], ["", []],
                       ["כיצד מתודין", [], [1, 0, 2]]]},
                           {"c": ["line", "r"], "runs": [["כתב רבינו", [], [2, 0, 2]], ["  ", []], ["ציון", [], None]]}]}
        coverage = [source(101, RAMBAM, 0, ["כל מצות שבתורה", "כיצד מתודין"]), source(102, KESEF, 0, ["כתב רבינו"])]
        return {"payload": payload, "coverage": coverage}

    def artifact(self, pages=None, spec=None, **extra):
        spec = spec or self.spec
        artifact = {"editionId": spec["id"], "inputHash": fp.input_state(self.db, spec, {})[0],
                    "formatVersion": spec.get("formatVersion", 1), "pages": pages or [self.record()], **extra}
        (self.base / spec["artifact"]).write_text(json.dumps(artifact, ensure_ascii=False), encoding="utf-8")
        return artifact

    def sync(self, db=None, registry=None):
        db = db or self.db
        with db:
            return fp.sync(db, registry or self.registry, self.base)

    @staticmethod
    def pages(db):
        """Pages stored; a rolled-back first import leaves no fixed-page tables at all."""
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='fixed_page_page'").fetchone():
            return 0
        return db.execute("SELECT count(*) FROM fixed_page_page").fetchone()[0]

    def verify(self, record):
        return fp.verify_page_v2(self.db, record, {101, 102})

    def decode(self, frame):
        data = self.db.execute("SELECT dict FROM zstd_dict").fetchone()[0]
        return zstandard.ZstdDecompressor(dict_data=zstandard.ZstdCompressionDict(data)).decompress(frame)

    # ── storage ───────────────────────────────────────────────────────────────
    def test_coverage_and_its_hash_precede_the_payload_blob(self):
        self.artifact()
        self.sync()
        columns = [row[1] for row in self.db.execute("PRAGMA table_info(fixed_page_page)")]
        self.assertEqual(columns, ["editionId", "volume", "page", "ordinal", "coverageJson", "payloadSha256", "payload"])

    def test_source_books_list_the_books_the_pages_cover(self):
        self.artifact()
        self.sync()
        self.assertEqual(self.db.execute("SELECT editionId,bookId FROM fixed_page_source_book ORDER BY bookId").fetchall(),
                         [(self.spec["id"], 101), (self.spec["id"], 102)])
        # A new artifact whose pages no longer cover a book drops that row; the edition's dependency stays.
        record = self.record()
        record["payload"]["els"].pop()
        record["coverage"].pop()
        self.artifact([record])
        self.sync()
        self.assertEqual(self.db.execute("SELECT bookId FROM fixed_page_source_book").fetchall(), [(101,)])
        self.assertEqual(self.db.execute("SELECT count(*) FROM fixed_page_dependency").fetchone(), (2,))
        self.registry = {"editions": []}
        self.sync()
        self.assertEqual(self.db.execute("SELECT count(*) FROM fixed_page_source_book").fetchone(), (0,))

    def test_kept_pages_of_an_older_database_get_their_source_books(self):
        self.artifact()
        self.sync()
        self.db.execute("DELETE FROM fixed_page_source_book")
        self.db.commit()
        self.assertFalse(self.sync()[0]["needsBuild"])
        self.assertEqual(self.db.execute("SELECT bookId FROM fixed_page_source_book ORDER BY bookId").fetchall(),
                         [(101,), (102,)])

    def test_mikraot_gedolot_markers_are_part_of_the_format(self):
        record = self.record()
        record["payload"]["els"][0]["c"].append("short-translation")
        record["payload"]["els"][1]["runs"][2][1] = ["cap", "chapter", "b"]
        record["payload"]["els"][1]["runs"].append([" (א)", ["small", "commentary-verse"], None])
        self.verify(record)
        record["payload"]["els"][1]["runs"][3][1] = ["verse"]
        with self.assertRaisesRegex(ValueError, "unknown run flag 'verse'"):
            self.verify(record)

    def test_page_is_one_dictionary_frame_of_the_canonical_payload(self):
        artifact = self.artifact()
        self.assertFalse(self.sync()[0]["needsBuild"])
        payload, payload_hash, coverage = self.db.execute(
            "SELECT payload,payloadSha256,coverageJson FROM fixed_page_page").fetchone()
        self.assertIsInstance(payload, bytes)
        parameters = zstandard.get_frame_parameters(payload)
        self.assertEqual(parameters.dict_id, self.db.execute("SELECT id FROM zstd_dict").fetchone()[0])
        self.assertFalse(parameters.has_checksum)
        decoded = self.decode(payload)
        self.assertEqual(parameters.content_size, len(decoded))
        self.assertEqual(decoded.decode(), fp.canonical(artifact["pages"][0]["payload"]))
        self.assertEqual(payload_hash, hashlib.sha256(decoded).hexdigest())
        self.assertEqual(coverage, fp.canonical(artifact["pages"][0]["coverage"]))
        self.assertEqual(self.db.execute("SELECT formatVersion FROM fixed_page_edition").fetchone(), (2,))
        self.assertEqual(gate.ready_editions(self.base / "seforim.db"), {"rambam-teshuva"})
        self.assertFalse(self.sync()[0]["needsBuild"])

    def test_frames_are_reproducible(self):
        self.artifact()
        self.sync()
        other = self.connect(self.base / "other.db")
        self.sync(other)
        first = self.db.execute("SELECT payload FROM fixed_page_page").fetchone()[0]
        self.assertEqual(first, other.execute("SELECT payload FROM fixed_page_page").fetchone()[0])
        # The same bytes on every platform and every run of the pinned encoder.
        self.assertEqual(hashlib.sha256(first).hexdigest(),
                         "48469611de89af8777881679ad28a92db6da2086d96c037535c0b81f03f36b9f")

    def test_unchanged_reimport_writes_nothing(self):
        self.artifact()
        self.sync()
        self.db.commit()
        changes = self.db.total_changes
        self.sync()
        self.assertEqual(self.db.total_changes, changes)

    def test_format_1_and_2_editions_share_a_database(self):
        legacy = {"id": "legacy", "title": "ישן", "books": [101], "artifact": "legacy.json",
                  "recipe": {"generator": "g", "rules": {"rev": 1}, "renderer": "0.9.0", "fonts": {"f": "1"}}}
        text = "כל מצות שבתורה"
        record = {"payload": {"v": 1, "tract": "ישן", "page": "א", "w": 1, "h": 1, "boldEm": 1, "leadEm": 1,
                              "els": [{"c": ["line"], "runs": [[text, [], [0, 0]]]}]},
                  "coverage": [{"element": 0, "run": 0, "textSha256": fp.digest(text),
                                "source": source(101, RAMBAM, 0, [text])}]}
        self.artifact()
        self.artifact([record], spec=legacy)
        report = self.sync(registry={"editions": [self.spec, legacy]})
        self.assertEqual([r["needsBuild"] for r in report], [False, False])
        rows = dict(self.db.execute(
            "SELECT e.formatVersion,typeof(p.payload) FROM fixed_page_edition e JOIN fixed_page_page p ON p.editionId=e.id"))
        self.assertEqual(rows, {1: "text", 2: "blob"})
        self.assertEqual(gate.ready_editions(self.base / "seforim.db"), {"legacy", "rambam-teshuva"})

    def test_format_1_signature_is_unchanged_and_format_2_is_signed(self):
        legacy = {k: v for k, v in self.spec.items() if k != "formatVersion"}
        sources = [[book, fp.consumed_fingerprint(self.db, book)] for book in (101, 102)]
        historical = fp.digest(fp.canonical({"contract": 3, "recipe": legacy["recipe"], "inputs": sources}))
        self.assertEqual(fp.input_state(self.db, legacy, {})[0], historical)
        self.assertEqual(fp.input_state(self.db, dict(legacy, formatVersion=1), {})[0], historical)
        self.assertNotEqual(fp.input_state(self.db, self.spec, {})[0], historical)
        for value in (0, 3, "2", 2.0, True, None):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "formatVersion"):
                fp.input_state(self.db, dict(self.spec, formatVersion=value), {})

    def test_switching_formats_keeps_stored_pages_until_an_artifact_replaces_them(self):
        legacy = {k: v for k, v in self.spec.items() if k != "formatVersion"}
        text = "כל מצות שבתורה"
        record = {"payload": {"v": 1, "tract": "הלכות תשובה", "page": "א", "w": 1, "h": 1, "boldEm": 1, "leadEm": 1,
                              "els": [{"c": ["line"], "runs": [[text, []]]}]},
                  "coverage": [{"element": 0, "run": 0, "textSha256": fp.digest(text),
                                "source": source(101, RAMBAM, 0, [text])}]}
        self.artifact([record], spec=legacy)
        self.assertFalse(self.sync(registry={"editions": [legacy]})[0]["needsBuild"])
        # The format 1 artifact no longer matches the signed format 2 state.
        self.assertTrue(self.sync()[0]["needsBuild"])
        self.assertEqual(self.db.execute("SELECT e.formatVersion,typeof(p.payload) FROM fixed_page_edition e "
                                         "JOIN fixed_page_page p ON p.editionId=e.id").fetchone(), (1, "text"))
        self.assertEqual(gate.ready_editions(self.base / "seforim.db"), set())
        self.artifact()
        self.assertFalse(self.sync()[0]["needsBuild"])
        self.assertEqual(self.db.execute("SELECT e.formatVersion,typeof(p.payload) FROM fixed_page_edition e "
                                         "JOIN fixed_page_page p ON p.editionId=e.id").fetchone(), (2, "blob"))

    def test_artifact_must_declare_the_registry_format(self):
        for declared in (None, 1, 3):
            with self.subTest(declared=declared):
                artifact = self.artifact()
                if declared is None:
                    artifact.pop("formatVersion")
                else:
                    artifact["formatVersion"] = declared
                (self.base / "reviewed.json").write_text(json.dumps(artifact, ensure_ascii=False), encoding="utf-8")
                with self.assertRaisesRegex(ValueError, "not in format 2"):
                    self.sync()
                self.assertEqual(self.pages(self.db), 0)

    def test_declared_empty_page(self):
        self.spec["emptyPages"] = [{"tract": "הלכות תשובה", "page": "ב"}]
        empty = self.record("ב")
        empty["payload"]["els"], empty["payload"]["srcs"], empty["coverage"] = [], [], []
        self.artifact([self.record(), empty])
        self.assertFalse(self.sync()[0]["needsBuild"])
        self.assertEqual(self.db.execute("SELECT coverageJson FROM fixed_page_page WHERE page='ב'").fetchone(), ("[]",))

    def test_diagram_and_element_track_pages_record_their_renderer(self):
        record = self.record()
        record["payload"]["v"] = 2
        record["payload"]["els"][1]["track"] = 0
        record["payload"]["els"].append({
            "c": ["diagram"], "l": 10, "t": 10, "w": 20, "h": 10, "runs": [["איור", [], None]],
            "diagram": {"w": 8, "h": 1, "bits": "8A==", "source": "scan:1a"}})
        self.spec["recipe"]["renderer"] = "0.8.0"
        self.artifact([record])
        with self.assertRaisesRegex(ValueError, "need renderer 0.9.0, but its recipe pins 0.8.0"):
            self.sync()
        self.assertEqual(self.pages(self.db), 0)
        self.spec["recipe"]["renderer"] = "0.9.0"
        self.artifact([record])
        self.assertFalse(self.sync()[0]["needsBuild"])
        self.assertEqual(self.db.execute("SELECT json_extract(recipeJson,'$.reviewedArtifact.requiredRenderer') "
                                         "FROM fixed_page_edition").fetchone(), ("0.9.0",))
        frame = self.db.execute("SELECT payload FROM fixed_page_page").fetchone()[0]
        self.assertEqual(json.loads(self.decode(frame))["v"], 2)

    # ── dictionary and encoder ────────────────────────────────────────────────
    def test_dictionary_is_required_and_must_be_the_approved_one(self):
        cases = {
            "no table": ("DROP TABLE zstd_dict", "require compressed line text"),
            "two": ("INSERT INTO zstd_dict VALUES (1, x'00')", "exactly one line dictionary"),
            "other": ("UPDATE zstd_dict SET dict=CAST(dict||x'00' AS BLOB)", "approved line dictionary"),
        }
        for name, (statement, message) in cases.items():
            with self.subTest(name), tempfile.TemporaryDirectory() as directory:
                # Close before the directory is removed: Windows cannot delete an open SQLite file.
                with contextlib.closing(self.connect(Path(directory) / "seforim.db")) as db:
                    db.execute(statement)
                    db.commit()
                    self.artifact()
                    with self.assertRaisesRegex(ValueError, message):
                        self.sync(db)
                    self.assertEqual(self.pages(db), 0)

    def test_encoder_version_is_pinned(self):
        self.artifact()
        with mock.patch.object(zstandard, "__version__", "0.24.0"), self.assertRaisesRegex(RuntimeError, "zstandard==0.25.0"):
            self.sync()

    def test_oversized_payload_is_rejected(self):
        self.artifact()
        with mock.patch.object(fp, "MAX_PAYLOAD_BYTES", 64), self.assertRaisesRegex(ValueError, "exceeds 64 bytes"):
            self.sync()

    def test_draft_ddl_cannot_hold_format_2(self):
        self.db.execute("CREATE TABLE fixed_page_edition (id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL, "
                        "formatVersion INTEGER NOT NULL CHECK(formatVersion=1), recipeJson TEXT NOT NULL, "
                        "inputHash TEXT NOT NULL, builtInputHash TEXT)")
        self.db.commit()
        self.artifact()
        with self.assertRaisesRegex(ValueError, "predates fixed-page format 2"):
            self.sync()

    # ── run classification ────────────────────────────────────────────────────
    def test_reviewed_record_is_accepted(self):
        self.assertEqual(self.verify(self.record()), fp.canonical(self.record()["payload"]))

    def test_every_text_run_is_classified_exactly_once(self):
        def runs(record):
            return record["payload"]["els"][1]["runs"]
        cases = [
            ("unclassified", lambda r: runs(r)[2].pop(), "exactly one reviewed source classification"),
            ("space anchored", lambda r: runs(r)[1].append(None), "carries no source classification"),
            ("empty anchored", lambda r: r["payload"]["els"][0]["runs"][3].append([0, 0, 1]), "carries no source"),
            ("nbsp is text", lambda r: runs(r).__setitem__(1, [" ", []]), "exactly one reviewed"),
            ("two-part anchor", lambda r: runs(r)[0].__setitem__(2, [2, 0]), r"\[srcIndex, firstWord, nWords\]"),
            ("no words", lambda r: runs(r)[0].__setitem__(2, [2, 0, 0]), "nWords of at least 1"),
            ("negative", lambda r: runs(r)[0].__setitem__(2, [2, -1, 1]), "nWords"),
            ("boolean", lambda r: runs(r)[0].__setitem__(2, [2, 0, True]), "nWords"),
            ("float", lambda r: runs(r)[0].__setitem__(2, [2, 0, 1.0]), "nWords"),
            ("false marker", lambda r: runs(r)[2].__setitem__(2, False), "nWords"),
            ("too long", lambda r: runs(r)[0].append(None), "a run is|Invalid text run"),
            ("missing source", lambda r: runs(r)[0].__setitem__(2, [3, 0, 1]), "missing page source"),
            ("source without line", lambda r: r["payload"]["srcs"][2].pop("lineIndex"), "title and a lineIndex"),
            ("bad source", lambda r: r["payload"]["srcs"].append({"title": KESEF}), "string ref"),
            ("srcs not a list", lambda r: r["payload"].__setitem__("srcs", {}), "srcs must be an array"),
        ]
        for name, change, message in cases:
            with self.subTest(name):
                record = self.record()
                change(record)
                with self.assertRaisesRegex(ValueError, message):
                    self.verify(record)

    def test_page_coverage_lists_exactly_the_anchored_sources(self):
        cases = [
            ("line outside", lambda r: r["coverage"].__setitem__(0, source(101, RAMBAM, 0, ["כל מצות שבתורה"])),
             "outside the page's covered sources"),
            ("extraneous", lambda r: r["payload"]["els"][1]["runs"][0].__setitem__(2, None), "Extraneous"),
            ("overlap", lambda r: r["coverage"].append(source(101, RAMBAM, 1, ["כיצד מתודין"])), "overlapping"),
            ("duplicate", lambda r: r["coverage"].append(copy.deepcopy(r["coverage"][1])), "overlapping"),
            ("format 1 record", lambda r: r["coverage"].__setitem__(1, {"element": 1, "run": 0, "source": r["coverage"][1]}),
             "exactly bookId, title"),
            ("changed source", lambda r: r["coverage"][1].__setitem__("contentSha256", "0" * 64), "Source content changed"),
            ("undeclared book", lambda r: r["coverage"][1].__setitem__("bookId", 103), "Undeclared source"),
            ("not a list", lambda r: r.__setitem__("coverage", {}), "array of covered sources"),
        ]
        for name, change, message in cases:
            with self.subTest(name):
                record = self.record()
                change(record)
                with self.assertRaisesRegex(ValueError, message):
                    self.verify(record)

    def test_split_ranges_of_one_book_are_allowed(self):
        record = self.record()
        record["coverage"][0:1] = [source(101, RAMBAM, 0, ["כל מצות שבתורה"]), source(101, RAMBAM, 1, ["כיצד מתודין"])]
        self.verify(record)

    def test_two_books_cannot_share_a_title_on_one_page(self):
        self.db.execute("INSERT INTO book VALUES (103,?,33)", (KESEF,))
        self.db.execute("INSERT INTO line VALUES (3001,103,5,'ה','כתב רבינו')")
        record = self.record()
        record["coverage"].append(source(103, KESEF, 5, ["כתב רבינו"]))
        with self.assertRaisesRegex(ValueError, "share a title"):
            fp.verify_page_v2(self.db, record, {101, 102, 103})

    def test_unrestricted_and_space_runs_need_no_coverage(self):
        record = self.record()
        for element in record["payload"]["els"]:
            element["runs"] = [[text, flags] + ([None] if text.strip(" ") else []) for text, flags, *_ in element["runs"]]
        record["payload"]["srcs"], record["coverage"] = [], []
        self.verify(record)

    # ── anchor words ──────────────────────────────────────────────────────────
    def test_source_words_follow_the_daf_format_contract(self):
        cases = [
            ("tag inside a word", "כ<b>ל</b> מצות", ["כל", "מצות"]),
            ("block tags separate", "כל<br>מצות<p>שבתורה</p><h2>א</h2>", ["כל", "מצות", "שבתורה", "א"]),
            ("nbsp entity", "כל&nbsp;מצות", ["כל", "מצות"]),
            ("other entities", "a&amp;b &lt;c&gt;", ["a&b", "<c>"]),
            ("U+0085", "כל\u0085מצות", ["כל", "מצות"]),
            ("U+001C is not a space", "כל\u001cמצות", ["כל\u001cמצות"]),
            ("maqaf joins", "על־פי התורה", ["על־פי", "התורה"]),
            ("standalone dash", "כל - מצות", ["כל", "-", "מצות"]),
        ]
        for name, content, words in cases:
            with self.subTest(name):
                self.assertEqual(fp.source_words(content), words)

    def anchored(self, content, text, first, count):
        """Line 1 of the Rambam holds `content`; the page anchors one run to it."""
        self.db.execute("UPDATE line SET content=? WHERE id=1002", (content,))
        record = self.record()
        record["payload"]["els"][0]["runs"][4] = [text, [], [1, first, count]]
        record["coverage"][0] = source(101, RAMBAM, 0, ["כל מצות שבתורה", content])
        return record

    def test_anchor_must_fit_the_line_words(self):
        self.verify(self.anchored("כי<i>צד</i>&nbsp;מתודין - על־פי", "על־פי", 3, 1))
        record = self.anchored("כיצד&nbsp;מתודין - על־פי", "על פי", 3, 2)
        with self.assertRaisesRegex(ValueError, r"Page הלכות תשובה א, element 0, run 4, line 1 of .*: "
                                                r"anchor words 3\.\.4 exceed the line's 4 words"):
            self.verify(record)

    def test_anchor_words_are_counted_in_compressed_lines(self):
        data = self.db.execute("SELECT dict FROM zstd_dict").fetchone()[0]
        frame = zstandard.ZstdCompressor(dict_data=zstandard.ZstdCompressionDict(data)).compress("כיצד מתודין".encode())
        self.db.execute("UPDATE line SET content=? WHERE id=1002", (frame,))
        self.verify(self.record())
        record = self.record()
        record["payload"]["els"][0]["runs"][4][2] = [1, 1, 2]
        with self.assertRaisesRegex(ValueError, "exceed the line's 2 words"):
            self.verify(record)

    def test_a_run_must_have_as_many_words_as_its_anchor(self):
        record = self.record()
        run = record["payload"]["els"][1]["runs"][0]
        run[2] = [run[2][0], 0, len(fp.WORD.findall(run[0])) + 1]
        with self.assertRaisesRegex(ValueError, "element 1, run 0, line 0 of .*the run has \\d+ words but its anchor names"):
            self.verify(record)

    def test_out_of_range_anchor_fails_the_import(self):
        record = self.record()
        record["payload"]["els"][1]["runs"][0][2] = [2, 1, 2]
        self.artifact([record])
        with self.assertRaisesRegex(ValueError, "element 1, run 0, line 0 of .*exceed the line's 2 words"):
            self.sync()
        self.assertEqual(self.pages(self.db), 0)

    def test_run_text_check_only_warns(self):
        record = self.anchored("כִּיצַד מִתְוַדִּין", "כיצד מתודינ", 0, 2)
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            self.verify(record)
            with mock.patch.object(fp.SourceInputs, "check_run_text", True):
                self.verify(record)
                record["payload"]["els"][0]["runs"][4][0] = "כיצד מתודה"
                self.verify(record)
        self.assertEqual(output.getvalue().count("::warning::"), 1)
        self.assertIn("run 4, line 1", output.getvalue())


if __name__ == "__main__":
    unittest.main()
