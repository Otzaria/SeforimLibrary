#!/usr/bin/env python3
"""Tests for align_generation_ids.py (synthetic DBs) and its workflow step."""
from __future__ import annotations

import io
import sqlite3
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPTS_DIR))
import align_generation_ids as align  # noqa: E402

WORKFLOW = SCRIPTS_DIR.parent / "workflows" / "manual-generate-release.yml"

LEGACY = ["אחרונים", "ראשונים", 'חז"ל', "מחברי זמננו", "תורה שבכתב"]


def make_db(path: Path, names: list[str], links: list[tuple[int, str]] | None = None) -> None:
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE book (id INTEGER PRIMARY KEY, title TEXT);
        CREATE TABLE generation (id INTEGER PRIMARY KEY NOT NULL, name TEXT NOT NULL UNIQUE);
        CREATE TABLE book_generation (
            bookId INTEGER NOT NULL, generationId INTEGER NOT NULL,
            PRIMARY KEY (bookId, generationId),
            FOREIGN KEY (bookId) REFERENCES book(id) ON DELETE CASCADE,
            FOREIGN KEY (generationId) REFERENCES generation(id) ON DELETE CASCADE);
        CREATE INDEX idx_book_generation_generation ON book_generation(generationId);
        """
    )
    for name in names:  # rowids in first-appearance order, like the generator
        conn.execute("INSERT INTO generation(name) VALUES (?)", (name,))
    ids = {n: i for i, n in conn.execute("SELECT id, name FROM generation")}
    for book_id, name in links or []:
        conn.execute("INSERT OR IGNORE INTO book(id, title) VALUES (?, ?)", (book_id, f"b{book_id}"))
        conn.execute("INSERT INTO book_generation VALUES (?, ?)", (book_id, ids[name]))
    conn.commit()
    conn.close()


def rows(path: Path) -> tuple[dict[str, int], set[tuple[int, str]]]:
    conn = sqlite3.connect(path)
    gens = {n: i for i, n in conn.execute("SELECT id, name FROM generation")}
    pairs = set(
        conn.execute(
            "SELECT bg.bookId, g.name FROM book_generation bg JOIN generation g ON g.id = bg.generationId"
        )
    )
    conn.close()
    return gens, pairs


class AlignGenerationIdsTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.anchor = self.dir / "anchor.db"
        self.db = self.dir / "new.db"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def run_align(self) -> str:
        out = io.StringIO()
        with redirect_stdout(out):
            rc = align.main(["--db", str(self.db), "--anchor", str(self.anchor), "--anchor-label", "v41"])
        self.assertEqual(rc, 0)
        return out.getvalue()

    def test_new_generation_takes_the_next_id_and_the_rest_keep_theirs(self) -> None:
        # Run 47563770338: "גאונים" first appears before "תורה שבכתב".
        make_db(self.anchor, LEGACY, [(1, "אחרונים"), (2, "תורה שבכתב")])
        links = [(1, "אחרונים"), (2, "תורה שבכתב"), (3, "גאונים"), (4, 'חז"ל')]
        make_db(self.db, LEGACY[:4] + ["גאונים", "תורה שבכתב"], links)
        self.assertEqual(rows(self.db)[0]["תורה שבכתב"], 6)

        out = self.run_align()
        gens, pairs = rows(self.db)
        self.assertEqual(gens, {**{n: i + 1 for i, n in enumerate(LEGACY)}, "גאונים": 6})
        self.assertEqual(pairs, set(links))
        self.assertIn("1 new (גאונים)", out)
        self.assertIn("aligned 2 generation id(s)", out)

    def test_matching_ids_are_left_alone(self) -> None:
        make_db(self.anchor, LEGACY)
        make_db(self.db, LEGACY, [(1, "ראשונים")])
        before = self.db.read_bytes()
        out = self.run_align()
        self.assertIn("nothing to change", out)
        self.assertEqual(self.db.read_bytes(), before)

    def test_a_retired_id_is_never_reused(self) -> None:
        make_db(self.anchor, LEGACY)
        # "מחברי זמננו" (4) is gone; the new name must not take 4 or 5.
        make_db(self.db, ["גאונים", "אחרונים"], [(7, "גאונים"), (8, "אחרונים")])
        out = self.run_align()
        gens, pairs = rows(self.db)
        self.assertEqual(gens, {"אחרונים": 1, "גאונים": 6})
        self.assertEqual(pairs, {(7, "גאונים"), (8, "אחרונים")})
        self.assertIn("no longer used", out)

    def test_several_new_names_keep_the_generator_order(self) -> None:
        make_db(self.anchor, ["a", "b"])
        make_db(self.db, ["x", "a", "y", "b"], [(1, "x"), (2, "y"), (3, "b")])
        self.run_align()
        gens, pairs = rows(self.db)
        self.assertEqual(gens, {"a": 1, "b": 2, "x": 3, "y": 4})
        self.assertEqual(pairs, {(1, "x"), (2, "y"), (3, "b")})

    def test_anchor_without_the_table_is_a_no_op(self) -> None:
        sqlite3.connect(self.anchor).close()
        make_db(self.db, ["x", "y"])
        before = self.db.read_bytes()
        self.assertIn("nothing to align against", self.run_align())
        self.assertEqual(self.db.read_bytes(), before)

    def test_db_without_book_generation_still_aligns(self) -> None:
        make_db(self.anchor, ["a", "b"])
        conn = sqlite3.connect(self.db)
        conn.execute("CREATE TABLE generation (id INTEGER PRIMARY KEY NOT NULL, name TEXT NOT NULL UNIQUE)")
        conn.executemany("INSERT INTO generation(name) VALUES (?)", [("b",), ("a",)])
        conn.commit()
        conn.close()
        self.run_align()
        self.assertEqual(rows_without_links(self.db), {"a": 1, "b": 2})

    def test_plan_is_a_bijection(self) -> None:
        mapping = align.plan({"a": 3, "b": 9}, [(1, "b"), (2, "c"), (3, "a"), (4, "d")])
        self.assertEqual(mapping, {1: 9, 2: 10, 3: 3, 4: 11})

    def test_workflow_step_runs_before_the_db_is_compacted(self) -> None:
        text = WORKFLOW.read_text(encoding="utf-8")
        step = text.index("      - name: Align generation ids with the previous release")
        self.assertLess(text.index("      - name: Apply LINKER links (Phase-2)"), step)
        self.assertLess(step, text.index("      - name: Compact Seforim Database (VACUUM INTO)"))
        self.assertLess(step, text.index("      - name: Produce + verify patch fan"))
        body = text[step:text.index("      - name: Compact Seforim Database (VACUUM INTO)")]
        self.assertIn("if: steps.resume.outputs.resume != 'true'", body)
        self.assertIn("python3 .pipeline-control/.github/scripts/align_generation_ids.py", body)
        self.assertIn('prefetch/$TAG/.done', body)


def rows_without_links(path: Path) -> dict[str, int]:
    conn = sqlite3.connect(path)
    try:
        return {n: i for i, n in conn.execute("SELECT id, name FROM generation")}
    finally:
        conn.close()


if __name__ == "__main__":
    unittest.main()
