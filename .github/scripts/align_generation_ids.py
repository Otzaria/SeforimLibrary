#!/usr/bin/env python3
"""Align generation ids to verified release lineage, retaining retired allocations."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
from collections import Counter
from collections.abc import Sequence
from contextlib import closing
from pathlib import Path

HISTORY_KEY = "otzaria.generation_ids.v1"
MAX_ID = 2**63 - 1
ASSET_HELPER = Path(__file__).with_name("db_asset_names.sh")
HISTORY_CACHE_ENTRIES = 32


def table_exists(conn: sqlite3.Connection, name: str) -> bool:
    return conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone() is not None


def validate_ids(ids: dict[str, int]) -> dict[str, int]:
    if not isinstance(ids, dict) or any(
        not isinstance(name, str) or not name or type(gid) is not int or not 0 < gid <= MAX_ID
        for name, gid in ids.items()
    ) or len(set(ids.values())) != len(ids):
        raise RuntimeError("generation history must map nonempty names to unique positive SQLite ids")
    return ids


def unique_object(items: list[tuple[str, object]]) -> dict:
    result = {}
    for key, value in items:
        if key in result:
            raise ValueError(f"duplicate history key: {key}")
        result[key] = value
    return result


def stored_history(conn: sqlite3.Connection) -> dict[str, int] | None:
    if not table_exists(conn, "schema_meta"):
        return None
    records = conn.execute("SELECT key,value FROM schema_meta WHERE key GLOB 'otzaria.generation_ids.*'").fetchall()
    if not records:
        return None
    if len(records) != 1 or records[0][0] != HISTORY_KEY:
        raise RuntimeError("unsupported generation history version")
    try:
        value = json.loads(records[0][1], object_pairs_hook=unique_object)
    except (ValueError, TypeError) as exc:
        raise RuntimeError(f"invalid generation history: {exc}") from exc
    if not isinstance(value, dict) or set(value) != {"version", "ids"} or type(value["version"]) is not int or value["version"] != 1:
        raise RuntimeError("invalid generation history contract")
    return validate_ids(value["ids"])


def merge_history(history: dict[str, int], incoming: dict[str, int]) -> None:
    by_id = {gid: name for name, gid in history.items()}
    for name, gid in validate_ids(incoming).items():
        if (name in history and history[name] != gid) or (gid in by_id and by_id[gid] != name):
            raise RuntimeError(f"conflicting generation lineage for {name!r} / id {gid}")
        history[name] = gid
        by_id[gid] = name


def read_history(path: str | Path, label: str, expected_version: int | None = None) -> dict[str, int]:
    with closing(sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True)) as conn:
        if expected_version is not None:
            if not table_exists(conn, "schema_meta") or conn.execute(
                "SELECT value FROM schema_meta WHERE key='db_version'"
            ).fetchone() != (str(expected_version),):
                raise RuntimeError(f"anchor {label}: db_version does not match its release tag")
        history = stored_history(conn)
        if expected_version is not None and not table_exists(conn, "generation"):
            raise RuntimeError(f"anchor {label}: generation table is missing")
        current = dict((name, gid) for gid, name in conn.execute("SELECT id,name FROM generation")) if table_exists(conn, "generation") else {}
        validate_ids(current)
        if history is not None:
            if any(history.get(name) != gid for name, gid in current.items()):
                raise RuntimeError(f"anchor {label}: generation rows disagree with their history")
        else:
            history = current
        return history


def plan(anchor: dict[str, int], current: list[tuple[int, str]]) -> dict[int, int]:
    validate_ids(anchor)
    validate_ids({name: gid for gid, name in current})
    next_id = max(anchor.values(), default=0) + 1
    mapping = {}
    for old_id, name in sorted(current):
        if name in anchor:
            mapping[old_id] = anchor[name]
        else:
            if next_id > MAX_ID:
                raise RuntimeError("generation id space exhausted")
            mapping[old_id] = next_id
            next_id += 1
    return mapping


def pairs(conn: sqlite3.Connection) -> Counter:
    return Counter(conn.execute(
        "SELECT bg.bookId,g.name FROM book_generation bg LEFT JOIN generation g ON g.id=bg.generationId"
    ))


def align_history(db_path: str, history: dict[str, int]) -> int:
    conn = sqlite3.connect(Path(db_path).resolve().as_uri() + "?mode=rw", uri=True, isolation_level=None)
    try:
        conn.execute("PRAGMA foreign_keys=OFF")
        conn.execute("BEGIN IMMEDIATE")
        if not table_exists(conn, "generation") or not table_exists(conn, "schema_meta"):
            raise RuntimeError("generated DB must contain generation and schema_meta")
        history = dict(history)
        merge_history(history, stored_history(conn) or {})
        current = conn.execute("SELECT id,name FROM generation").fetchall()
        mapping = plan(history, current)
        names = dict(current)
        added = [name for _, name in sorted(current) if name not in history]
        gone = sorted(set(history) - set(names.values()))
        print(f"generation lineage: {len(current)} current, {len(added)} new ({', '.join(added)}), "
              f"{len(gone)} no longer used ({', '.join(gone)})")
        has_links = table_exists(conn, "book_generation")
        before_pairs = pairs(conn) if has_links else Counter()
        moved = {old: new for old, new in mapping.items() if old != new}
        if moved:
            conn.execute("CREATE TEMP TABLE _generation_id_map(old INTEGER PRIMARY KEY,new INTEGER NOT NULL UNIQUE)")
            conn.executemany("INSERT INTO _generation_id_map VALUES (?,?)", sorted(mapping.items()))
            # All input ids are positive; negatives keep swaps collision-free.
            conn.execute("UPDATE generation SET id=-id")
            conn.execute("UPDATE generation SET id=(SELECT new FROM _generation_id_map WHERE old=-generation.id)")
            if has_links:
                conn.execute("UPDATE book_generation SET generationId=-generationId")
                conn.execute("UPDATE book_generation SET generationId=(SELECT new FROM _generation_id_map WHERE old=-book_generation.generationId)")
            conn.execute("DROP TABLE _generation_id_map")
        after = conn.execute("SELECT id,name FROM generation").fetchall()
        if sorted(after) != sorted((mapping[gid], name) for gid, name in current):
            raise RuntimeError("generation rows changed while renumbering")
        if has_links and (pairs(conn) != before_pairs or conn.execute("PRAGMA foreign_key_check(book_generation)").fetchone()):
            raise RuntimeError("book_generation pairs changed or contain dangling references")
        merge_history(history, {name: gid for gid, name in after})
        value = json.dumps({"version": 1, "ids": history}, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        conn.execute(
            "INSERT INTO schema_meta(key,value) VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value WHERE value IS NOT excluded.value",
            (HISTORY_KEY, value),
        )
        conn.execute("COMMIT")
        print(f"aligned {len(moved)} generation id(s); retained {len(history)} historical allocation(s)")
        return 0
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()


def align(db_path: str, anchor_path: str, label: str, history_paths: Sequence[str] = ()) -> int:
    history = read_history(anchor_path, label)
    for path in history_paths:
        merge_history(history, read_history(path, path))
    return align_history(db_path, history)


def command(args: list[str], timeout: int = 600) -> str:
    result = subprocess.run(args, capture_output=True, text=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError(f"command failed ({result.returncode}): {' '.join(args[:3])}: {result.stderr.strip()}")
    return result.stdout


def asset_command(function: str, *args: str) -> str:
    return command(["bash", "-c", 'source "$1"; shift; "$@"', "generation-anchor", str(ASSET_HELPER), function, *args], timeout=1200)


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def history_cache_entry(digest: str) -> Path:
    base = os.environ.get("XDG_CACHE_HOME") or str(Path.home() / ".cache")
    return Path(base) / "seforimlibrary" / "generation-history" / f"{digest.removeprefix('sha256:')}.json"


def history_cache_key(digest: str, version: int) -> dict[str, object]:
    # The reader is this very file: any change to what is extracted or checked re-reads the DB.
    return {"archive": digest, "db_version": version, "reader": sha256(Path(__file__))}


def cached_history(digest: str, version: int) -> dict[str, int] | None:
    """The history read_history() returned for this exact published archive, or None."""
    entry = history_cache_entry(digest)
    try:
        checksum, body = entry.read_text(encoding="utf-8").split("\n", 1)
        if checksum != hashlib.sha256(body.encode()).hexdigest():
            raise ValueError("checksum mismatch")
        record = json.loads(body, object_pairs_hook=unique_object)
        ids = record.pop("ids")
        if record != history_cache_key(digest, version):
            return None
        validate_ids(ids)
        os.utime(entry)  # least-recently-used order
        return ids
    except FileNotFoundError:
        return None
    except (OSError, ValueError, KeyError, TypeError, AttributeError, RuntimeError) as exc:
        print(f"::warning::generation history cache entry {entry.name} is unusable ({exc}) — reading the release DB")
        return None


def store_history(digest: str, version: int, ids: dict[str, int]) -> None:
    entry = history_cache_entry(digest)
    body = json.dumps({**history_cache_key(digest, version), "ids": ids}, ensure_ascii=False)
    try:
        entry.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix=".tmp-", dir=entry.parent) as temp:
            staged = Path(temp) / entry.name
            staged.write_text(hashlib.sha256(body.encode()).hexdigest() + "\n" + body, encoding="utf-8")
            os.replace(staged, entry)
        entries = sorted(entry.parent.glob("*.json"), key=lambda path: path.stat().st_mtime, reverse=True)
        for stale in entries[HISTORY_CACHE_ENTRIES:]:
            stale.unlink(missing_ok=True)
    except OSError as exc:
        print(f"::warning::could not cache the generation history of {digest}: {exc}")


def release_history(tag: str, repo: str, prefetch_dir: Path, work: Path, canonical: bool) -> dict[str, int]:
    match = re.fullmatch(r"v([1-9][0-9]*)(?:-[A-Za-z0-9._-]+)?", tag)
    if not match:
        raise RuntimeError(f"invalid generation anchor tag: {tag!r}")
    release = json.loads(command(["gh", "api", f"repos/{repo}/releases/tags/{tag}"]))
    if not isinstance(release, dict) or not isinstance(release.get("assets"), list):
        raise RuntimeError(f"anchor {tag}: invalid release metadata")
    candidates = []
    for asset in release["assets"]:
        if not isinstance(asset, dict) or not isinstance(asset.get("name"), str):
            raise RuntimeError(f"anchor {tag}: invalid release asset metadata")
        name = asset["name"]
        if name == "seforim.db.zst" or name == "seforim.db.zst.manifest.json":
            schema = 0
        elif found := re.fullmatch(r"seforim-schema([1-9][0-9]*)\.db\.zst(?:\.manifest\.json)?", name):
            schema = int(found[1])
        else:
            continue
        candidates.append((schema, not name.endswith(".manifest.json"), asset))
    if not candidates:
        raise RuntimeError(f"anchor {tag}: no full DB asset")
    schema, single, asset = max(candidates, key=lambda item: item[:2])
    # Schemas before line_content require a full rebase, not a delta.
    if not canonical and schema < 6:
        print(f"generation anchor {tag}: legacy full-rebase anchor, no shared ids required")
        return {}
    name = asset["name"]
    if single:
        size, digest = asset.get("size"), asset.get("digest", "")
    else:
        name = name.removesuffix(".manifest.json")
        size_text, digest = asset_command("split_full_db_meta", tag, name, repo).strip().split("\t")
        size = int(size_text)
    if type(size) is not int or size <= 0 or not isinstance(digest, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
        raise RuntimeError(f"anchor {tag}: full DB must have a published size and SHA-256")
    # A published asset never changes, so its verified history is a function of its digest.
    history = cached_history(digest, int(match[1]))
    if history is not None:
        print(f"generation anchor {tag}: history cached for {digest}")
        return history
    cached = prefetch_dir / tag / "seforim.db.zst"
    marker = cached.with_name(".done")
    if marker.is_file() and marker.read_text().splitlines()[0:1] == ["ok"] and cached.is_file() and cached.stat().st_size == size and "sha256:" + sha256(cached) == digest:
        archive = cached
        print(f"generation anchor {tag}: verified prefetch")
    else:
        print(f"generation anchor {tag}: fetching required release; no fallback to another tag")
        asset_command("download_full_db_by_name", tag, name, str(work), repo)
        archive = work / name
        if archive.stat().st_size != size or "sha256:" + sha256(archive) != digest:
            raise RuntimeError(f"anchor {tag}: downloaded DB size/SHA-256 mismatch")
    db = work / "seforim.db"
    with db.open("wb") as stream:
        result = subprocess.run(["unzstd", "-q", "-c", str(archive)], stdout=stream, stderr=subprocess.PIPE, timeout=600)
    if result.returncode:
        raise RuntimeError(f"anchor {tag}: decompression failed: {result.stderr.decode(errors='replace')}")
    history = read_history(db, tag, expected_version=int(match[1]))
    store_history(digest, int(match[1]), history)
    return history


def align_release(db_path: str, seed_tag: str, repo: str, anchors_path: Path, prefetch_dir: Path, work_dir: Path) -> int:
    history = {}
    tags = [seed_tag] if seed_tag else []
    if seed_tag:
        for line in anchors_path.read_text().splitlines():
            columns = line.split("\t")
            if len(columns) != 4 or columns[0] not in {"ANCHOR", "BELOW-ONE", "NO-RELEASE"}:
                raise RuntimeError("invalid patch-fan anchor plan")
            if columns[0] == "ANCHOR" and columns[3] not in tags:
                tags.append(columns[3])
    work_dir.mkdir(parents=True, exist_ok=True)
    for tag in tags:
        # Only one expanded anchor is kept on disk; never put it in build/'s tmpfs.
        with tempfile.TemporaryDirectory(prefix="generation-", dir=work_dir) as temp:
            merge_history(history, release_history(tag, repo, prefetch_dir, Path(temp), canonical=tag == seed_tag))
    return align_history(db_path, history)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--db", required=True)
    source = ap.add_mutually_exclusive_group(required=True)
    source.add_argument("--anchor")
    source.add_argument("--seed-tag", help="Exact allocator seed tag; empty only for a first release")
    ap.add_argument("--anchor-label", default="anchor")
    ap.add_argument("--history-anchor", action="append", default=[])
    ap.add_argument("--repo")
    ap.add_argument("--anchors", type=Path)
    ap.add_argument("--prefetch-dir", type=Path)
    ap.add_argument("--work-dir", type=Path)
    args = ap.parse_args(argv)
    try:
        if args.anchor:
            return align(args.db, args.anchor, args.anchor_label, args.history_anchor)
        if not all((args.repo, args.anchors, args.prefetch_dir, args.work_dir)):
            ap.error("--seed-tag requires --repo, --anchors, --prefetch-dir and --work-dir")
        return align_release(args.db, args.seed_tag, args.repo, args.anchors, args.prefetch_dir, args.work_dir)
    except (RuntimeError, OSError, ValueError, sqlite3.Error, subprocess.TimeoutExpired) as exc:
        print(f"::error::align_generation_ids: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
