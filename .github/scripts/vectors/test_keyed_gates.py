"""keyed_gates.py on a tiny library: real key files, extras, warehouse and FAISS indexes, a stand-in engine.

With IVF_TOOLS=<engine>/tools/ivf the engine's own build_ivf.py and retrain_ivf.py are used in place of
the stand-ins below.
"""
import contextlib
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import sqlite3
import struct
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import faiss
import numpy as np

import keyed_gates

D, NLIST = 32, 4

BUILD_IVF = '''
import json
import numpy as np

NPROBE = 64

class BuildError(Exception):
    pass

def require_faiss():
    import faiss
    return faiss

def list_ids(faiss, index):
    lists = index.invlists
    return [faiss.rev_swig_ptr(lists.get_ids(i), lists.list_size(i)).copy() for i in range(index.nlist)]

class WarehouseSource:
    def __init__(self, directory, segment, keys, threads):
        records = {bytes(key[:8]): i for i, key in enumerate(np.fromfile(directory / "keys.bin", np.uint8).reshape(-1, 32))}
        self.vectors = np.fromfile(directory / "vectors.f32", "<f4").reshape(-1, segment.dim)
        try:
            self.slot_records = np.array([records[bytes(key)] for key in keys])
        except KeyError as error:
            raise BuildError(f"no record in the warehouse of {error}") from error

    def rows(self, which):
        return self.vectors[self.slot_records[which]]
'''
RETRAIN_IVF = '''
import numpy as np

def read_index(faiss, path):
    return faiss.read_index(str(path), faiss.IO_FLAG_MMAP_IFC)

def read_extras(path):
    data = path.read_bytes()
    return np.frombuffer(data, "<u8", 2 * int.from_bytes(data[16:24], "little"), 32).reshape(-1, 2)
'''
# The engine's tool: installs as it does, and counts codes from the key file window by window.
KEY_DELTA = '''#!{python}
import json, os, struct, sys
from pathlib import Path
import faiss
import numpy as np
command, arguments = sys.argv[1], dict(zip(sys.argv[2::2], sys.argv[3::2]))
device = Path(arguments["--vectors"])
with open(os.environ["CALLS"], "a") as calls: calls.write(command + "\\n")
current = device / "CURRENT"
segments = json.loads((device / "gen-000001/set.json").read_text())["segments"] if current.exists() else []
if command == "install":
    index, name = Path(arguments["--index"]), f"{{len(segments):032x}}"
    assert index.parent == device / "incoming", index
    (device / "segments").mkdir(exist_ok=True); (device / "gen-000001").mkdir(exist_ok=True)
    index.rename(device / "segments" / f"{{name}}.ivf.faiss")
    segments.append({{"id": name, "index": {{"file": f"segments/{{name}}.ivf.faiss"}}}})
    (device / "gen-000001/set.json").write_text(json.dumps({{"segments": segments}}))
    current.write_text(json.dumps({{"generation": 1}}))
elif command == "retrain":
    assert next((device / "keys").glob("v*.olk")).is_file(), "a retrain reads the key file"
elif command == "directory":
    keys = next((device / "keys").glob("v*.olk")).read_bytes()
    table, _, _, books, _ = struct.unpack("<QQQII", keys[-64:-32])
    windows = []
    for book in range(books):
        _, at, _, count, _, _ = struct.unpack_from("<qQIIII", keys, table + 32 * book)
        windows += struct.unpack_from(f"<{{count}}Q", keys, at)
    extras = next((device / "keys").glob("v*.oka")).read_bytes()
    pairs = struct.unpack_from(f"<{{2 * int.from_bytes(extras[16:24], 'little')}}Q", extras, 32)
    owners = dict(zip(pairs[::2], pairs[1::2]))
    newest, total = {{}}, 0
    for segment in segments:
        index = faiss.read_index(str(device / segment["index"]["file"]))
        for number in range(index.nlist):
            for key in faiss.rev_swig_ptr(index.invlists.get_ids(number), index.invlists.list_size(number)).tolist():
                newest[key % 2 ** 64] = total; total += 1
    used = {{newest.get(key, newest.get(owners.get(key))) for key in windows}} - {{None}}
    print(f"keys.okd: 10 bytes, built in 0.10 s; {{len(windows)}} windows, {{total}} codes, {{total - len(used) + int(os.environ.get('DEAD', 0))}} dead")
elif command == "resolve":
    count = Path(arguments["--queries"]).stat().st_size // {width}
    print(os.environ.get("RESOLVE", f"""{{count}} queries x top 100: {{100 * count}} hits, 0 unresolved, 900 lines
checked against the key file: 900 lines, 0 wrong
checked against the text: 40 lines in 3 books of 20 queries, 0 wrong"""))
'''


def key_of(text):
    return int.from_bytes(hashlib.sha256(text.encode()).digest()[:8], "big")


def vector_of(text):
    vector = np.random.default_rng(key_of(text)).standard_normal(D).astype("<f4")
    return vector / np.linalg.norm(vector)


class KeyedGates(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tools = Path(tempfile.mkdtemp())
        cls.addClassCleanup(shutil.rmtree, cls.tools)
        (cls.tools / "build_ivf.py").write_text(BUILD_IVF)
        (cls.tools / "retrain_ivf.py").write_text(RETRAIN_IVF)

    def setUp(self):
        self.root = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root)
        self.calls = self.root / "calls"
        self.engine = self.root / "key-delta"
        self.engine.write_text(KEY_DELTA.format(python=sys.executable, width=4 * D))
        self.engine.chmod(0o755)
        # Books 1, 2 and 10: "id:10" sorts before "id:2" in a plan. Every third line has two windows.
        self.books = {book: [[f"{book} {line} {window}" for window in range(1 + (line % 3 == 0))] for line in range(90)]
                      for book in (1, 2, 10)}
        self.texts = [text for lines in self.books.values() for windows in lines for text in windows]
        self.aliases = {}
        self.write_library()

    def write_library(self):
        records, names = [], sorted(f"id:{book}" for book in self.books)
        for number, name in enumerate(names):
            for line, windows in enumerate(self.books[int(name[3:])]):
                for window, text in enumerate(windows):
                    records.append(struct.pack("<IIBBxx", number, line, window, 0) + hashlib.sha256(text.encode()).digest())
        plan = self.root / "plan"
        plan.mkdir(exist_ok=True)
        (plan / "records.bin").write_bytes(b"OXVREC2\n" + struct.pack("<Q", len(records)) + b"".join(records))
        (plan / "books.json").write_text(json.dumps(names))
        self.write_key_files()
        warehouse = self.root / "warehouse"
        warehouse.mkdir(exist_ok=True)
        texts = sorted(set(self.texts))
        shas = [hashlib.sha256(text.encode()).digest() for text in texts]
        (warehouse / "keys.bin").write_bytes(b"".join(shas))
        np.stack([vector_of(text) for text in texts]).tofile(warehouse / "vectors.f32")
        entries = b"".join(sha + struct.pack("<Q", row) for sha, row in sorted((sha, row) for row, sha in enumerate(shas)))
        (warehouse / "index.bin").write_bytes(b"OXVWIDX1" + struct.pack("<Q", len(shas)) + entries)
        (warehouse / "warehouse.json").write_text(json.dumps({"format": "otzaria-vector-warehouse", "version": 1,
            "records": len(shas), "identity": {"embedding_dim": D}}))
        (self.root / "seforim.db").unlink(missing_ok=True)
        with contextlib.closing(sqlite3.connect(self.root / "seforim.db")) as db, db:
            db.executescript("CREATE TABLE line (id INTEGER PRIMARY KEY, bookId INTEGER, lineIndex INTEGER);"
                             "CREATE TABLE line_content (id INTEGER PRIMARY KEY, content TEXT);"
                             "CREATE TABLE zstd_dict (id INTEGER PRIMARY KEY, dict BLOB);")
            db.execute("INSERT INTO zstd_dict VALUES (1, ?)", (b"a dictionary of raw content",))
            row = 0
            for book, lines in self.books.items():
                for line in range(len(lines)):
                    row += 1
                    db.execute("INSERT INTO line VALUES (?, ?, ?)", (row, book, line))
                    db.execute("INSERT INTO line_content VALUES (?, ?)",
                               (row, f"<b>b{book}</b> l{line} " + " ".join(f"w{word}" for word in range(12))))

    def write_key_files(self):
        body, table = bytearray(b"OTZKEYS\0" + struct.pack("<II", 1, 2)), b""
        for book, lines in self.books.items():
            texts = [text for windows in lines for text in windows]
            table += struct.pack("<qQIIII", book, len(body), len(lines), len(texts), 2, 0)
            body += b"".join(struct.pack("<Q", key_of(text)) for text in texts)
            starts = np.cumsum([0] + [len(windows) for windows in lines])
            body += starts[:-1][::64].astype("<u4").tobytes()
            body += bytes(len(windows) for windows in lines)
            body += bytes(window for windows in lines for window in range(len(windows)))
            body += bytes(-len(body) % 8)
        at = len(body)
        body += table + struct.pack("<QQQII", at, 0, sum(len(w) for b in self.books.values() for w in b), len(self.books), 2)
        (self.root / "keys.olk").write_bytes(bytes(body) + hashlib.sha256(bytes(body)).digest())
        pairs = b"".join(struct.pack("<QQ", key_of(short), key_of(owner)) for short, owner in sorted(self.aliases.items()))
        body = b"OTZKEXT\0" + struct.pack("<IIQQ", 1, 2, len(self.aliases), 0) + pairs
        (self.root / "keys.oka").write_bytes(body + hashlib.sha256(body).digest())

    def index(self, name, texts, vectors=None, nprobe=NLIST):
        """A release of `texts`: its manifest and the index beside it, under `vectors` in place of their own."""
        vectors = np.stack([vector_of(text) for text in texts]) if vectors is None else vectors
        index = faiss.IndexIVFScalarQuantizer(faiss.IndexFlatIP(D), D, NLIST, faiss.ScalarQuantizer.QT_8bit, faiss.METRIC_INNER_PRODUCT)
        index.by_residual = False
        index.nprobe = nprobe
        index.train(np.stack([vector_of(str(i)) for i in range(400)]))
        index.add_with_ids(vectors, np.array([key_of(text) for text in texts], np.uint64).view(np.int64))
        faiss.write_index(index, str(self.root / f"{name}.ivf.faiss"))
        manifest = {"kind": "base" if name == "base" else "delta", "identityDigest": "a" * 64,
                    "libraryReleaseTag": "v2-20260101000000", "toLibraryVersion": 2}
        (self.root / f"{name}.manifest.json").write_text(json.dumps(manifest))
        return self.root / f"{name}.manifest.json", self.root / f"{name}.ivf.faiss"

    def run_gates(self, *releases, retrain=None, options=("--sample-queries", "40"), **environment):
        """(exit code, report or None, output) of a device that took `releases`."""
        report = self.root / "validation.json"
        report.unlink(missing_ok=True)
        arguments = ["--report", "validation.json", "--plan", "plan", "--keys", "keys.olk", "--extras", "keys.oka",
                     "--seforim-db", "seforim.db", "--warehouse", "warehouse", "--query-model", "model.onnx",
                     "--model-identity", "model.json", "--key-delta", "key-delta", "--work", "work"]
        arguments = [value if value.startswith("--") else str(self.root / value) for value in arguments]
        for manifest, index in releases:
            arguments += ["--release", str(manifest), str(index)]
        if retrain:
            arguments += ["--retrain", retrain]
        out = io.StringIO()
        with patch.dict(os.environ, {"CALLS": str(self.calls), **environment}), \
             patch.object(keyed_gates, "embed", lambda queries, args: np.stack([vector_of(query) for query in queries])), \
             patch.object(keyed_gates, "BLOCK", 100), contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            code = keyed_gates.main([*arguments, "--ivf-tools", os.environ.get("IVF_TOOLS", str(self.tools)),
                                     "--threads", "2", *options])
        return code, json.loads(report.read_text()) if report.exists() else None, out.getvalue()

    def failed(self, report):
        return [gate["gate"] for gate in report["gates"] if gate["status"] != "passed"]

    def test_a_base_passes_and_its_report_is_the_one_a_publication_reads(self):
        code, report, out = self.run_gates(self.index("base", self.texts))
        self.assertEqual((code, report["passed"], report["skipped"], self.failed(report)), (0, True, [], []), out)
        self.assertEqual((report["tool"], report["reportVersion"], [gate["gate"] for gate in report["gates"]]),
                         ("keyed_gates", 1, ["G3", "G4", "G6"]))
        self.assertEqual(report["set"], {"generation": 1, "identityDigest": "a" * 64, "libraryReleaseTag": "v2-20260101000000",
                                         "libraryVersion": 2, "segments": 1, "slotsDead": 0, "slotsLive": len(self.texts)})
        recall = report["gates"][2]["metrics"]
        self.assertEqual((recall["queries"], recall["minRecallAt10"], recall["minRecallAt50"]), (40, 0.98, 0.98))
        self.assertEqual(self.calls.read_text().split(), ["install", "directory", "resolve"])
        self.assertFalse((self.root / "work" / "set").exists())
        self.assertTrue((self.root / "base.ivf.faiss").is_file())   # the install moved another name of it
        # One query a line, for another tool to read
        queries = (self.root / "work" / "queries.txt").read_text().splitlines()
        self.assertEqual(len(queries), 40)
        self.assertEqual(recall["queryTextSha256"], hashlib.sha256(("\n".join(queries) + "\n").encode()).hexdigest())

    def test_the_gates_ask_200_queries_unless_told_otherwise(self):
        code, report, out = self.run_gates(self.index("base", self.texts), options=())
        self.assertEqual((code, report["gates"][2]["metrics"]["queries"]), (0, 200), out)

    def test_a_delta_serves_a_key_shipped_again_by_its_newest_code(self):
        gone, again, new = ["gone 1", "gone 2"], self.texts[:60], self.texts[-50:]
        held = self.texts[:-50] + gone
        vectors = np.stack([vector_of(text) for text in held])
        vectors[:60] = vectors[:60][::-1].copy()   # wrong codes, which only the delta's newer ones hide
        base = self.index("base", held, vectors)
        code, report, out = self.run_gates(base, self.index("delta", new + again), retrain="r.retrain.json")
        self.assertEqual((code, self.failed(report)), (0, []), out)
        self.assertEqual((report["set"]["segments"], report["set"]["slotsDead"], report["set"]["slotsLive"]),
                         (2, len(gone) + len(again), len(self.texts)))
        self.assertEqual(self.calls.read_text().split(), ["install", "install", "retrain", "directory", "resolve"])
        # Without the delta's codes the same base fails
        code, report, _ = self.run_gates(base)
        self.assertEqual((code, self.failed(report)), (1, ["G3", "G4", "G6"]))

    def test_a_short_line_uses_its_alias_owners_code(self):
        short, owner = self.texts[5], self.texts[6]
        self.aliases = {short: owner}
        self.write_key_files()
        base = self.index("base", [text for text in self.texts if text != short])
        code, report, out = self.run_gates(base)
        self.assertEqual((code, report["set"]["slotsLive"]), (0, len(self.texts) - 1), out)
        # Its owner has no code either
        code, report, _ = self.run_gates(self.index("base", [text for text in self.texts if text not in (short, owner)]))
        self.assertEqual((code, self.failed(report)), (1, ["G3"]))
        self.assertEqual(report["gates"][0]["metrics"]["keysWithoutCode"], 2)
        # The extras name no owner for it
        self.aliases = {}
        self.write_key_files()
        code, report, _ = self.run_gates(base)
        self.assertEqual((code, self.failed(report), report["passed"]), (1, ["G3"], False))

    def test_a_key_file_that_is_not_the_plans(self):
        base = self.index("base", self.texts)
        original = json.loads(json.dumps(self.books))
        for label, change in (("another key", lambda lines: lines.__setitem__(4, ["1 5 0"])),
                              ("a window moved to the next line", lambda lines: (lines[3].pop(), lines[4].append("1 3 1"))),
                              ("a window missing", lambda lines: lines[3].pop())):
            with self.subTest(label):
                self.books = {int(book): lines for book, lines in json.loads(json.dumps(original)).items()}
                change(self.books[1])
                self.write_key_files()
                code, report, _ = self.run_gates(base)
                self.assertIn("G3", self.failed(report))
                self.assertEqual((code, report["gates"][0]["metrics"]["differingBooks"]), (1, 1))
                self.assertIn("1 book(s) differ: book 1: ", report["gates"][0]["detail"])

    def test_a_delta_brings_the_extras_as_a_device_of_the_library_before_rebuilds_them(self):
        def extras(version, aliases, books):
            body = b"OTZKEXT\0" + struct.pack("<IIQQ", 1, version, len(aliases), len(books))
            body += b"".join(struct.pack("<QQ", *pair) for pair in aliases) + b"".join(struct.pack("<qQ", *book) for book in books)
            return body + hashlib.sha256(body).digest()

        def rows(layout, *values):
            return struct.pack("<Q", len(values)) + b"".join(struct.pack(layout, *value) for value in values)

        pairs = sorted((key_of(f"short {number}"), key_of("owner")) for number in range(5))
        gone, books = (key_of("gone"), key_of("owner")), [(-1, 5), (1, 10), (2, 21), (8, 80)]
        old = extras(1, sorted([*pairs[1:], gone]), [(1, 10), (2, 20), (7, 70)])
        new = extras(2, pairs, books)
        body = b"OTZKXDL\0" + struct.pack("<IIII", 1, 1, 2, 0) + old[-32:] + new[-32:] + rows("<QQ", gone) + rows("<QQ", pairs[0])
        body += rows("<q", (7,)) + rows("<qQ", (-1, 5), (2, 21), (8, 80))
        delta = body + hashlib.sha256(body).digest()
        (self.root / "keys.oka").write_bytes(new)
        (self.root / "v1.oka").write_bytes(old)
        releases = self.index("base", self.texts[:-50]), self.index("delta", self.texts[-50:])
        for label, sent, code in (("the delta of these files", delta, 0), ("cut", delta[:-1], 2),
                                  ("of another file before", delta.replace(old[-32:], bytes(32)), 2),
                                  ("to another file", delta.replace(new[-32:], bytes(32)), 2)):
            with self.subTest(label):
                if len(sent) == len(delta):
                    sent = sent[:-32] + hashlib.sha256(sent[:-32]).digest()
                (self.root / "keys.okadelta").write_bytes(sent)
                options = ("--sample-queries", "40", "--extras-delta", str(self.root / "v1.oka"), str(self.root / "keys.okadelta"))
                got, report, out = self.run_gates(*releases, options=options)
                self.assertEqual((got, report is None), (code, code == 2), out)
                self.assertEqual("keys.okadelta" in out, code == 2, out)
        # the files are the published ones, whichever way the device got them
        (self.root / "keys.okadelta").write_bytes(delta)
        (self.root / "keys.oka").write_bytes(extras(2, pairs, books[1:]))
        got, report, out = self.run_gates(*releases, options=options)
        self.assertEqual((got, report), (2, None), out)

    def test_a_window_under_another_number(self):
        books = keyed_gates.book_windows(self.root / "keys.olk")
        self.assertEqual(keyed_gates.plan_differences(self.root / "plan", books), (len(self.texts), []))
        lines, windows, keys = books[1]
        windows = windows.copy()
        windows[[4, 5]] = windows[[5, 4]]   # of line 3, the first after line 0 that has two
        self.assertEqual(keyed_gates.plan_differences(self.root / "plan", {**books, 1: (lines, windows, keys)}),
                         (len(self.texts), ["book 1: 2 window(s) differ, the first on line 3"]))

    def test_a_dead_code_in_a_base(self):
        code, report, _ = self.run_gates(self.index("base", self.texts + ["of no line"]))
        self.assertEqual((code, self.failed(report), report["set"]["slotsDead"]), (1, ["G4"], 1))

    def test_a_base_with_no_code_in_use_fails_with_a_report(self):
        code, report, out = self.run_gates(self.index("base", [f"of no line {number}" for number in range(60)]))
        self.assertEqual((code, self.failed(report)), (1, ["G3", "G4", "G6"]), out)
        self.assertEqual((report["set"]["slotsLive"], report["gates"][2]["metrics"]["recallAt10"]), (0, 0))

    def test_a_search_is_as_wide_as_a_devices_and_returns_no_dead_code(self):
        query = vector_of("a query")
        away = vector_of("another direction")
        for k, width in ((50, 200), (10, 74)):
            for dead, found in ((width - 1, [[0]]), (width, [[]])):
                with self.subTest(k=k, dead=dead):
                    # Key 0 is in use, behind `dead` codes no line uses
                    index = faiss.IndexIDMap(faiss.IndexFlatIP(D))
                    index.add_with_ids(np.stack([away * 0.1 + query * 0.1] + [query] * dead), np.arange(dead + 1))
                    self.assertEqual(keyed_gates.device_top([(index, None)], np.array([0], np.uint64), query[None], k), found)

    def test_a_search_is_as_wide_as_the_engines_whatever_the_file_stores(self):
        code, report, out = self.run_gates(self.index("base", self.texts, nprobe=1))
        self.assertEqual((code, self.failed(report), report["gates"][2]["metrics"]["nprobe"]), (0, [], NLIST), out)

    def test_recall_counts_only_the_first_k_of_what_was_found(self):
        exact = list(range(50))
        self.assertEqual(keyed_gates.recall([exact[10:] + exact[:10]], [exact], 10), [0])
        self.assertEqual(keyed_gates.recall([exact[10:] + exact[:10]], [exact], 50), [1])

    def test_what_the_engine_resolves_is_held_to_the_key_file_and_the_text(self):
        base = self.index("base", self.texts)
        good = ("40 queries x top 100: 4000 hits, 0 unresolved, 900 lines\n"
                "checked against the key file: 900 lines, 0 wrong\nchecked against the text: 40 lines in 3 books of 20 queries, 0 wrong")
        for change in ({"RESOLVE": good.replace("0 unresolved", "1 unresolved")}, {"DEAD": "1"},
                       {"RESOLVE": good.replace("900 lines, 0 wrong", "900 lines, 2 wrong")},
                       {"RESOLVE": good.replace("queries, 0 wrong", "queries, 3 wrong")},
                       {"RESOLVE": good.replace("text: 40 lines", "text: 0 lines")},
                       {"RESOLVE": good.replace("4000 hits", "0 hits")}):
            with self.subTest(change):
                code, report, _ = self.run_gates(base, **change)
                self.assertEqual((code, self.failed(report)), (1, ["G4"]))

    def test_output_nobody_can_read_is_no_verdict(self):
        code, report, out = self.run_gates(self.index("base", self.texts), RESOLVE="40 queries: all well")
        self.assertEqual((code, report), (2, None))
        self.assertIn("::error::keyed gates: key-delta printed nothing like", out)

    def test_a_vector_the_warehouse_lacks_and_a_library_of_no_window_are_errors(self):
        extra = self.index("base", self.texts)
        self.books[1][0] = ["never embedded"]
        self.write_library()
        code, report, out = self.run_gates(self.index("base", self.texts[2:] + ["never embedded"]))
        self.assertEqual((code, report), (2, None), out)
        self.books = {1: [[]]}
        self.write_library()
        self.assertEqual(self.run_gates(extra)[:2], (2, None))

    def test_codes_that_rank_wrongly_lose_recall(self):
        code, report, out = self.run_gates(self.index("base", self.texts, np.stack([vector_of(text + "!") for text in self.texts])))
        self.assertEqual((code, self.failed(report)), (1, ["G6"]), out)
        self.assertLess(report["gates"][2]["metrics"]["recallAt10"], 0.5)

    def test_queries_are_words_of_the_library_and_the_same_every_time(self):
        with contextlib.closing(sqlite3.connect(self.root / "seforim.db")) as db, db:
            (self.root / "raw").write_bytes(b"a dictionary of raw content")
            for row, content in db.execute("SELECT id, content FROM line_content WHERE id % 2").fetchall():
                packed = subprocess.run(["zstd", "-qc", "-D", str(self.root / "raw")], input=content.encode(), capture_output=True, check=True)
                db.execute("UPDATE line_content SET content = ? WHERE id = ?", (packed.stdout, row))
        with contextlib.closing(sqlite3.connect(self.root / "seforim.db")) as db:
            queries, again = (keyed_gates.sample_queries(db, 60, self.root / "dictionary", "zstd") for _ in range(2))
        self.assertEqual((queries, len(queries)), (again, 60))
        lines = {" ".join([f"b{book}", f"l{line}", *(f"w{word}" for word in range(12))]) for book in self.books for line in range(90)}
        for query in queries:
            self.assertTrue(3 <= len(query.split()) <= 10 and any(query in line for line in lines), query)
        self.assertGreater(len(set(queries)), 30)
        self.assertEqual({query.split()[0] for query in queries if query[0] == "b"}, {"b1", "b2", "b10"})   # of every book

    def test_a_query_is_cleaned_and_given_as_the_recipe_says(self):
        self.assertEqual(keyed_gates.clean("<b>הֲלָכָה</b>\u00a0ב״ש  ׳א"), "הלכה ב\"ש 'א")
        (self.root / "model.json").write_text(json.dumps({"family_id": "otzaria/Daas-P256-v1", "query_max_tokens": 128}))

        class Tokenizer:
            def encode(self, text):
                return type("Encoding", (), {"ids": [len(text)]})
        args = type("Args", (), {"model_identity": self.root / "model.json", "query_model": self.root / "model.onnx", "threads": 3})
        with patch.object(keyed_gates, "reference") as reference:
            reference.load_tokenizer.return_value = Tokenizer()
            reference.run_ids.side_effect = lambda session, ids: np.full(D, ids[0], np.float32)
            vectors = keyed_gates.embed(["אבג", "אב"], args)
        reference.load_tokenizer.assert_called_once_with(str(self.root / "tokenizer.json"), 128)
        self.assertEqual((vectors.dtype, vectors[:, 0].tolist()), (np.float32, [len("query: אבג"), len("query: אב")]))
        (self.root / "model.json").write_text(json.dumps({"family_id": "otzaria/Meivin", "query_max_tokens": 128}))
        with self.assertRaisesRegex(ValueError, "no query recipe here for otzaria/Meivin"):
            keyed_gates.embed(["א"], args)


if __name__ == "__main__":
    unittest.main()
