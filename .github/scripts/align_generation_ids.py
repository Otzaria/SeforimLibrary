#!/usr/bin/env python3
"""Give every `generation` row the id the previous release gave it.

`generation` ids are bare SQLite rowids: SeedGenerationsPostProcess inserts the
distinct generation names in the order they first appear in
ForDB/book_info.csv (sorted by book). They are not allocated through
build_state, so a new name early in the file renumbers every name after it.
That is what happened on 2026-11-29 (otzaria-library 37c5f48f6 split out
"גאונים"): it took id 5, "תורה שבכתב" moved 5 -> 6, and every anchor of the
patch fan of run 47563770338 failed with

    Secondary UNIQUE collision detected in 'generation' on (name)

after an 80-minute build. The payload (source_commit) is pinned per saga, so
the fix belongs to the control plane: after the DB is generated and before it
is compacted, fingerprinted and published, rewrite the ids against the anchor.

Rules:
  * a name the anchor has keeps the anchor's id;
  * a new name gets max(anchor id) + 1, + 2, ... in the order the generator
    gave them (an id the anchor used for a name that is gone is never reused);
  * book_generation follows, and the (bookId, generation name) pairs are
    verified unchanged afterwards, as is the row count of both tables.

Only `generation` and `book_generation` hold these ids (Database.sq; the search
index, the hasher and QA use names or nothing).

usage: align_generation_ids.py --db build/seforim.db --anchor <anchor seforim.db>
                               [--anchor-label v41-...]
"""
from __future__ import annotations

import argparse
import sqlite3
import sys
from collections import Counter


def table_exists(conn: sqlite3.Connection, name: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", (name,)
    ).fetchone()
    return row is not None


def plan(anchor: dict[str, int], current: list[tuple[int, str]]) -> dict[int, int]:
    """current id -> aligned id, for every row of the generated table."""
    next_id = max(anchor.values(), default=0) + 1
    mapping: dict[int, int] = {}
    for old_id, name in sorted(current):
        if name in anchor:
            mapping[old_id] = anchor[name]
        else:
            mapping[old_id] = next_id
            next_id += 1
    if len(set(mapping.values())) != len(mapping):
        raise SystemExit("align_generation_ids: planned ids are not unique")
    return mapping


def pairs(conn: sqlite3.Connection) -> Counter:
    return Counter(
        conn.execute(
            "SELECT bg.bookId, g.name FROM book_generation bg "
            "LEFT JOIN generation g ON g.id = bg.generationId"
        ).fetchall()
    )


def align(db_path: str, anchor_path: str, label: str) -> int:
    anchor_conn = sqlite3.connect(f"file:{anchor_path}?mode=ro", uri=True)
    try:
        if not table_exists(anchor_conn, "generation"):
            print(f"anchor {label}: no generation table — nothing to align against")
            return 0
        anchor = {name: gid for gid, name in anchor_conn.execute("SELECT id, name FROM generation")}
    finally:
        anchor_conn.close()

    conn = sqlite3.connect(db_path, isolation_level=None)
    try:
        conn.execute("PRAGMA foreign_keys = OFF")
        if not table_exists(conn, "generation"):
            print("this DB has no generation table — nothing to align")
            return 0
        has_links = table_exists(conn, "book_generation")
        current = conn.execute("SELECT id, name FROM generation").fetchall()
        mapping = plan(anchor, current)
        moved = {old: new for old, new in mapping.items() if old != new}
        names = dict(current)
        added = [names[old] for old, new in mapping.items() if names[old] not in anchor]
        gone = sorted(set(anchor) - set(names.values()))
        print(
            f"generation vs anchor {label}: {len(current)} row(s), "
            f"{len(current) - len(added)} known, {len(added)} new"
            + (f" ({', '.join(added)})" if added else "")
            + (f", {len(gone)} no longer used ({', '.join(gone)})" if gone else "")
        )
        if not moved:
            print("generation ids already match the anchor — nothing to change")
            return 0

        before_pairs = pairs(conn) if has_links else Counter()
        before_links = sum(before_pairs.values())
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute("CREATE TEMP TABLE _generation_id_map (old INTEGER PRIMARY KEY, new INTEGER NOT NULL UNIQUE)")
            conn.executemany("INSERT INTO _generation_id_map(old, new) VALUES (?, ?)", sorted(mapping.items()))
            # Two passes through negative ids, so no intermediate state collides.
            conn.execute("UPDATE generation SET id = -id")
            conn.execute(
                "UPDATE generation SET id = (SELECT new FROM _generation_id_map WHERE old = -generation.id)"
            )
            if has_links:
                conn.execute("UPDATE book_generation SET generationId = -generationId")
                conn.execute(
                    "UPDATE book_generation SET generationId = "
                    "(SELECT new FROM _generation_id_map WHERE old = -book_generation.generationId)"
                )
            if table_exists(conn, "sqlite_sequence"):
                conn.execute(
                    "UPDATE sqlite_sequence SET seq = (SELECT MAX(id) FROM generation) WHERE name = 'generation'"
                )
            conn.execute("DROP TABLE _generation_id_map")

            after = conn.execute("SELECT id, name FROM generation").fetchall()
            if sorted(n for _, n in after) != sorted(names.values()):
                raise RuntimeError("generation names changed while renumbering")
            for gid, name in after:
                if name in anchor and anchor[name] != gid:
                    raise RuntimeError(f"generation '{name}' is {gid}, anchor has {anchor[name]}")
            if has_links:
                if pairs(conn) != before_pairs:
                    raise RuntimeError("book_generation (bookId, name) pairs changed while renumbering")
                dangling = conn.execute("PRAGMA foreign_key_check(book_generation)").fetchall()
                if dangling:
                    raise RuntimeError(f"book_generation has {len(dangling)} dangling row(s)")
            conn.execute("COMMIT")
        except Exception:
            conn.execute("ROLLBACK")
            raise
        for old, new in sorted(moved.items(), key=lambda kv: kv[1]):
            print(f"  {names[old]}: {old} -> {new}")
        print(f"aligned {len(moved)} generation id(s); {before_links} book_generation row(s) follow")
        return 0
    finally:
        conn.close()


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--db", required=True)
    ap.add_argument("--anchor", required=True)
    ap.add_argument("--anchor-label", default="anchor")
    args = ap.parse_args(argv)
    try:
        return align(args.db, args.anchor, args.anchor_label)
    except RuntimeError as exc:
        print(f"::error::align_generation_ids: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
