"""G3, G4 and G6 of releases in the keyed layout, as a device holds them, with no search engine.

    keyed_gates.py --release MANIFEST INDEX [--release ...] [--retrain FILE] --keys keys.olk --extras keys.oka
                   [--extras-delta OLD_OKA keys.okadelta]
                   --plan DIR --seforim-db DB --warehouse DIR --query-model GRAPH --model-identity model.json
                   --ivf-tools DIR --key-delta BIN --work DIR --report FILE

key-delta installs the releases, oldest first, and the retrain that ships in the last of them into
one set, beside the key files of the plan's library version, and then:

  G3 coverage    the key file holds the plan's windows, each on its line, and no other; every
                 window has a code, its own or, for a short line, its alias owner's
  G4 resolution  the engine counts as dead exactly the codes no window uses, none of a base's;
                 every hit of its search resolves to a line whose text holds it
  G6 retrieval   recall of the indexes, searched as a device searches them, against an exact
                 scan of the warehouse's f32 vectors of the same codes

Exit 0: every gate passed. 1: one failed, as the report says. 2: an input or a tool failed, and there is no report.
"""
import argparse
import bisect
import contextlib
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import struct
import subprocess
import sys
from types import SimpleNamespace
import unicodedata

import numpy as np

from pipeline_state import atomic_json
import reference

RECORD = np.dtype([("book", "<u4"), ("line", "<u4"), ("window", "u1"), ("flags", "u1"), ("pad", "V2"),
                   ("key", ">u8"), ("rest", "V24")])
BOOK = np.dtype([("id", "<i8"), ("offset", "<u8"), ("lines", "<u4"), ("windows", "<u4"), ("release", "<u4"), ("pad", "<u4")])
BLOCK = 1 << 16
TEXT_CHECKED = 20   # queries whose hits are held to the database's text, one book at a time


def book_windows(path):
    """{book id: (line, window, key) of each of its windows}, in the key file's order."""
    data = np.memmap(path, np.uint8, "r")
    table, _, windows, books, _ = struct.unpack("<QQQII", data[-64:-32].tobytes())
    if bytes(data[:8]) != b"OTZKEYS\0" or table + 32 * books + 64 != len(data):
        raise ValueError(f"{path} is not a key file")
    out = {}
    for entry in data[table:table + 32 * books].view(BOOK):
        n, lines, at = int(entry["windows"]), int(entry["lines"]), int(entry["offset"])
        if not n:
            continue
        counts = data[at + 8 * n + 4 * ((lines + 63) // 64):][:lines + n]
        out[int(entry["id"])] = (np.repeat(np.arange(lines), counts[:lines]), counts[lines:], data[at:at + 8 * n].view("<u8"))
    if sum(len(keys) for _, _, keys in out.values()) != windows:
        raise ValueError(f"{path}: its books do not hold its windows")
    return out


def plan_differences(plan, books):
    """How many windows the plan has, and the books in which the key file's differ."""
    data = np.memmap(plan / "records.bin", np.uint8, "r")
    if bytes(data[:8]) != b"OXVREC2\n" or len(data) != 16 + RECORD.itemsize * int(data[8:16].view("<u8")[0]):
        raise ValueError(f"{plan / 'records.bin'} is not a plan of windows")
    records = data[16:].view(RECORD)
    names = json.loads((plan / "books.json").read_text())
    ends = np.searchsorted(records["book"], np.arange(len(names)), "right")
    planned = {int(name.removeprefix("id:")): records[start:end] for name, start, end in zip(names, [0, *ends], ends)}
    none, differences = np.empty(0, np.uint64), []
    for book in sorted(planned.keys() | books.keys()):
        plan_rows = planned.get(book, records[:0])
        lines, windows, keys = books.get(book, (none, none, none))
        if len(plan_rows) != len(keys):
            differences.append(f"book {book}: {len(plan_rows)} window(s) in the plan, {len(keys)} in the key file")
            continue
        differ = (plan_rows["line"] != lines) | (plan_rows["window"] != windows) | (plan_rows["key"] != keys)
        if differ.any():
            differences.append(f"book {book}: {int(differ.sum())} window(s) differ, the first on line {plan_rows['line'][differ.argmax()]}")
    return len(records), differences


def clean(text):
    """The Daas recipe's text (the engine's tests/data/daas_clean_parity.py)."""
    text = unicodedata.normalize("NFKC", re.sub(r"<[^>]+>", " ", text))
    text = "".join(c for c in text if not "\u0591" <= c <= "\u05c7")
    return " ".join(text.split()).replace("״", '"').replace("׳", "'")


def sample_queries(db, want, dictionary, zstd):
    """3 to 10 words in a row from lines drawn over the whole library, the same for the same database."""
    books = db.execute("SELECT bookId, count(*) FROM line GROUP BY bookId ORDER BY bookId").fetchall()
    ends = np.cumsum([lines for _, lines in books]).tolist()
    (row,) = db.execute("SELECT dict FROM zstd_dict").fetchall()
    dictionary.write_bytes(row[0])
    state, mask, queries = 0x005EED0F0E1A7CA5, (1 << 64) - 1, []

    def draw(below):
        nonlocal state
        state ^= (state << 13) & mask
        state ^= state >> 7
        state ^= (state << 17) & mask
        return state % below

    for _ in range(50 * want):
        if len(queries) == want:
            break
        at = draw(ends[-1])
        book = bisect.bisect_right(ends, at)
        (content,), = db.execute(
            "SELECT c.content FROM line l JOIN line_content c ON c.id = l.id WHERE l.bookId = ? "
            "ORDER BY l.lineIndex, l.id LIMIT 1 OFFSET ?", (books[book][0], at - (ends[book - 1] if book else 0)))
        if isinstance(content, bytes):
            content = subprocess.run([zstd, "-dc", "-D", str(dictionary)], input=content, capture_output=True, check=True).stdout.decode()
        words = clean(content).split()
        if len(words) >= 3:
            length = min(3 + draw(8), len(words))
            start = draw(len(words) - length + 1)
            queries.append(" ".join(words[start:start + length]))
    if len(queries) < want:
        raise ValueError(f"the database gave only {len(queries)} of {want} queries")
    return queries


def embed(queries, args):
    model = json.loads(args.model_identity.read_text())
    if model["family_id"] != "otzaria/Daas-P256-v1":
        raise ValueError(f"no query recipe here for {model['family_id']}")
    tokenizer = reference.load_tokenizer(str(args.query_model.parent / "tokenizer.json"), model["query_max_tokens"])
    session = reference.session(str(args.query_model), args.threads)
    return np.stack([reference.run_ids(session, tokenizer.encode("query: " + query).ids) for query in queries]).astype("<f4")


def key_delta(args, command, *arguments):
    done = subprocess.run([str(args.key_delta), command, *map(str, arguments)], stdout=subprocess.PIPE, text=True)
    print(done.stdout, end="", flush=True)
    if done.returncode:
        raise ValueError(f"key-delta {command} exited {done.returncode}")
    return done.stdout


def numbers(pattern, output):
    found = re.search(pattern, output)
    if not found:
        raise ValueError(f"key-delta printed nothing like {pattern!r}")
    return [int(number) for number in found.groups()]


def apply_extras(old, delta):
    """The file `delta` makes of the extras file `old`: the engine's crates/line-keys/src/extras.rs, apply_delta."""
    old, delta = old.read_bytes(), delta.read_bytes()
    if (delta[:12] != b"OTZKXDL\0\1\0\0\0" or hashlib.sha256(delta[:-32]).digest() != delta[-32:]
            or delta[12:16] != old[12:16] or delta[24:56] != old[-32:]):
        raise ValueError("keys.okadelta is damaged, or not made from the extras of the library before")
    at, aliases = 88, int.from_bytes(old[16:24], "little")

    def rows(kinds):
        nonlocal at
        out = np.frombuffer(delta, kinds, int.from_bytes(delta[at:at + 8], "little"), at + 8)
        at += 8 + out.nbytes
        return out.tolist()

    removed, added, gone, changed = rows("<u8,<u8"), rows("<u8,<u8"), set(rows("<i8")), rows("<i8,<u8")
    pairs = sorted(set(np.frombuffer(old, "<u8,<u8", aliases, 32).tolist()) - set(removed) | set(added))
    books = {**dict(np.frombuffer(old[32 + 16 * aliases:-32], "<i8,<u8").tolist()), **dict(changed)}
    books = sorted(book for book in books.items() if book[0] not in gone)
    body = (b"OTZKEXT\0\1\0\0\0" + delta[16:20] + struct.pack("<QQ", len(pairs), len(books))
            + np.array(pairs, "<u8,<u8").tobytes() + np.array(books, "<i8,<u8").tobytes())
    if hashlib.sha256(body).digest() != delta[56:88]:
        raise ValueError("keys.okadelta does not lead to the file it names")
    return body + delta[56:88]


def install(args):
    """The set of a device that took the releases: its directory, and the last manifest."""
    device = args.work / "set"
    shutil.rmtree(device, ignore_errors=True)
    (device / "incoming").mkdir(parents=True)
    for number, (manifest, source) in enumerate(args.release):
        index = device / "incoming" / f"{number}.ivf.faiss"
        try:
            os.link(source, index)   # which the install moves into place
        except OSError:
            index = source           # another filesystem: the install copies it
        key_delta(args, "install", "--vectors", device, "--manifest", manifest, "--index", index)
    manifest = json.loads(manifest.read_text())
    (device / "keys").mkdir(exist_ok=True)
    for source, suffix in ((args.keys, "olk"), (args.extras, "oka")):
        os.link(source, device / "keys" / f"v{manifest['toLibraryVersion']}.{suffix}")
    if args.retrain:
        key_delta(args, "retrain", "--vectors", device, "--release", args.retrain)
    return device, manifest


def open_indexes(device, tools):
    """The generation, and its indexes with the keys each holds, oldest first."""
    generation = json.loads((device / "CURRENT").read_text())["generation"]
    document = json.loads((device / f"gen-{generation:06}" / "set.json").read_text())
    out = []
    for segment in document["segments"]:
        index = tools.read_index(tools.faiss, device / segment["index"]["file"])
        # The engine searches at its own width, whatever width the file stores
        index.nprobe = min(tools.ivf.NPROBE, index.nlist)
        out.append((index, np.concatenate(tools.ivf.list_ids(tools.faiss, index)).view(np.uint64)))
    return generation, out


def used_codes(windows, extras, codes):
    """Of the distinct window keys: those with no code, and the codes the rest use, their own or an alias owner's."""
    own = np.isin(windows, codes)
    borrowed = extras[np.isin(extras[:, 0], windows[~own]) & np.isin(extras[:, 1], codes)]
    return np.setdiff1d(windows[~own], borrowed[:, 0]), np.union1d(windows[own], borrowed[:, 1])


def device_top(indexes, live, queries, k):
    """Each query's `k` best keys, as the engine's KeyedSet::search ranks them before its penalties."""
    found = [index.search(queries, max(4 * k, k + 64)) for index, _ in indexes]
    # Once for all queries: each `isin` sorts the whole of the array it looks in
    live = np.intersect1d(np.concatenate([ids.ravel() for _, ids in found]).view(np.uint64), live)
    out = []
    for query in range(len(queries)):
        best = {}
        for scores, ids in reversed(found):   # a key shipped again is served by its newest code
            for score, key in zip(scores[query].tolist(), ids[query].tolist()):
                if key != -1:
                    best.setdefault(key % (1 << 64), score)
        keys = np.array(sorted(best, key=lambda key: (-best[key], key)), np.uint64)
        out.append(keys[np.isin(keys, live)][:k].tolist())
    return out


def exact_top(vectors, live, queries, k):
    """Each query's `k` best of the `live` keys by their f32 vectors, read in the warehouse's order."""
    order = np.argsort(vectors.slot_records)
    scores, keys = np.empty((len(queries), 0), np.float32), np.empty((len(queries), 0), np.uint64)
    for start in range(0, len(order), BLOCK):
        rows = order[start:start + BLOCK]
        block = queries @ vectors.rows(rows).T
        at = np.argpartition(-block, min(k, len(rows)) - 1, axis=1)[:, :k]
        scores = np.hstack([scores, np.take_along_axis(block, at, 1)])
        keys = np.hstack([keys, live[rows][at]])
        best = np.lexsort((keys, -scores))[:, :k]
        scores, keys = np.take_along_axis(scores, best, 1), np.take_along_axis(keys, best, 1)
    return keys.tolist()


def recall(found, exact, k):
    """Of each query's `k` best, the share found; 0 when no code is in use."""
    return [len(set(a[:k]) & set(b[:k])) / max(len(b[:k]), 1) for a, b in zip(found, exact)]


def check(queries, tools, args):
    if args.extras_delta and apply_extras(*args.extras_delta) != args.extras.read_bytes():
        raise ValueError("keys.okadelta leads to another file than the keys.oka of its library")
    device, manifest = install(args)
    books = book_windows(args.keys)
    planned, differences = plan_differences(args.plan, books)
    windows = np.concatenate([keys for _, _, keys in books.values()])
    keys = np.unique(windows)
    generation, indexes = open_indexes(device, tools)
    codes = np.unique(np.concatenate([held for _, held in indexes]))
    uncovered, live = used_codes(keys, tools.read_extras(args.extras), codes)
    total = sum(index.ntotal for index, _ in indexes)
    dead = total - len(live)

    listed = numbers(r"; (\d+) windows, (\d+) codes, (\d+) dead", key_delta(args, "directory", "--vectors", device))
    resolved = key_delta(args, "resolve", "--vectors", device, "--queries", args.work / "queries.f32", "--k", 100,
                         "--seforim-db", args.seforim_db, "--check", TEXT_CHECKED)
    hits, unresolved, lines = numbers(r"top 100: (\d+) hits, (\d+) unresolved, (\d+) lines", resolved)
    wrong_key, = numbers(r"checked against the key file: \d+ lines, (\d+) wrong", resolved)
    text_lines, wrong_text = numbers(r"checked against the text: (\d+) lines in \d+ books of \d+ queries, (\d+) wrong", resolved)

    held = live.astype(">u8").view(np.uint8).reshape(-1, 8)
    vectors = tools.ivf.WarehouseSource(args.warehouse, SimpleNamespace(dim=indexes[0][0].d), held, args.threads)
    found, exact = device_top(indexes, live, queries, 50), exact_top(vectors, live, queries, 50)
    at10, at50 = recall(found, exact, 10), recall(found, exact, 50)
    scores = {"recallAt10": float(np.mean(at10)), "recallAt50": float(np.mean(at50))}

    gates = [
        ("G3", "coverage", planned > 0 and not differences and not len(uncovered),
         f"{planned} window(s) in the plan, {len(windows)} in the key file, {len(differences)} book(s) differ"
         f"{': ' + differences[0] if differences else ''}; {len(uncovered)} key(s) with no code",
         {"planWindows": planned, "keyFileWindows": len(windows), "differingBooks": len(differences),
          "keys": len(keys), "keysWithoutCode": len(uncovered)}),
        ("G4", "resolution", listed == [len(windows), total, dead] and (dead == 0 or manifest["kind"] != "base")
         and hits > 0 and text_lines > 0 and unresolved == wrong_key == wrong_text == 0,
         f"{total} code(s), {dead} dead, and {listed[2]} by the engine; {hits} hit(s), {unresolved} unresolved; "
         f"{wrong_key} of {lines} line(s) wrong by the key file, {wrong_text} of {text_lines} by the text",
         {"codes": total, "dead": dead, "engineWindows": listed[0], "engineCodes": listed[1], "engineDead": listed[2],
          "hits": hits, "unresolved": unresolved, "lines": lines, "wrongByKeyFile": wrong_key,
          "textLines": text_lines, "wrongByText": wrong_text}),
        ("G6", "retrieval", scores["recallAt10"] >= args.min_recall_10 and scores["recallAt50"] >= args.min_recall_50,
         f"recall@10 {scores['recallAt10']:.4f} (at least {args.min_recall_10}), recall@50 {scores['recallAt50']:.4f} "
         f"(at least {args.min_recall_50}), on {len(queries)} queries against {len(live)} exact key(s)",
         {"queries": len(queries), "nprobe": indexes[0][0].nprobe, **scores,
          "minRecallAt10": args.min_recall_10, "minRecallAt50": args.min_recall_50,
          "worstRecallAt10": min(at10), "worstRecallAt50": min(at50), "exactKeys": len(live),
          "queryTextSha256": hashlib.sha256((args.work / "queries.txt").read_bytes()).hexdigest()})]
    report = {"tool": "keyed_gates", "reportVersion": 1, "passed": all(gate[2] for gate in gates), "skipped": [],
              "gates": [{"gate": gate, "name": name, "status": "passed" if passed else "failed", "detail": detail, "metrics": metrics}
                        for gate, name, passed, detail, metrics in gates],
              "set": {"generation": generation, "identityDigest": manifest["identityDigest"],
                      "libraryReleaseTag": manifest["libraryReleaseTag"], "libraryVersion": manifest["toLibraryVersion"],
                      "segments": len(indexes), "slotsDead": dead, "slotsLive": len(live)}}
    del indexes, vectors   # their mappings, before the set goes
    shutil.rmtree(device)
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--release", type=Path, nargs=2, action="append", required=True, metavar=("MANIFEST", "INDEX"))
    parser.add_argument("--retrain", type=Path)
    parser.add_argument("--extras-delta", type=Path, nargs=2, metavar=("OLD_OKA", "DELTA"))
    for name in ("keys", "extras", "plan", "seforim-db", "warehouse", "query-model", "model-identity", "ivf-tools",
                 "key-delta", "work", "report"):
        parser.add_argument(f"--{name}", type=Path, required=True)
    parser.add_argument("--threads", type=int, default=os.cpu_count())
    parser.add_argument("--zstd", default="zstd")
    parser.add_argument("--sample-queries", type=int, default=200)
    # The codes themselves cap recall at 0.985 / 0.987 (every list searched); the engine's 256 lists reach 0.979 / 0.982
    parser.add_argument("--min-recall-10", type=float, default=0.97)
    parser.add_argument("--min-recall-50", type=float, default=0.97)
    args = parser.parse_args(argv)
    sys.path.insert(0, str(args.ivf_tools))
    import build_ivf
    import retrain_ivf
    tools = SimpleNamespace(ivf=build_ivf, faiss=build_ivf.require_faiss(), read_index=retrain_ivf.read_index,
                            read_extras=retrain_ivf.read_extras)
    tools.faiss.omp_set_num_threads(args.threads)
    args.work.mkdir(parents=True, exist_ok=True)
    try:
        with contextlib.closing(sqlite3.connect(f"{args.seforim_db.resolve().as_uri()}?immutable=1", uri=True)) as db:
            queries = sample_queries(db, args.sample_queries, args.work / "dictionary", args.zstd)
        (args.work / "queries.txt").write_text("\n".join(queries) + "\n")
        vectors = embed(queries, args)
        vectors.tofile(args.work / "queries.f32")
        report = check(vectors, tools, args)
    except (OSError, ValueError, KeyError, sqlite3.Error, subprocess.CalledProcessError, build_ivf.BuildError) as error:
        print(f"::error::keyed gates: {error}", file=sys.stderr)
        return 2
    atomic_json(args.report, report)
    for gate in report["gates"]:
        print(f"{gate['gate']} {gate['status']}: {gate['detail']}")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
