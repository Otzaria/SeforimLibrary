#!/usr/bin/env python3
"""Export the final official DB's book identities, not its text or local libraries."""

from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path
import re
import shutil
import sqlite3
import sys
import tempfile


CSV_NAME = "book_links.csv"
JSON_NAME = "book_links.json"
CSV_FIELDS = ("book_id", "title", "category_path", "link", "db_version", "release_tag")


def _text(value, field: str) -> str:
    if not isinstance(value, str) or not value.strip() or "\0" in value:
        raise ValueError(f"{field} must be non-empty text without NUL")
    return value


def _category_paths(connection: sqlite3.Connection) -> dict[int, tuple[str, ...]]:
    categories = {}
    for category_id, parent_id, title in connection.execute(
        "SELECT id, parentId, title FROM category ORDER BY id"
    ):
        if type(category_id) is not int or category_id in categories:
            raise ValueError("category IDs must be unique integers")
        if parent_id is not None and type(parent_id) is not int:
            raise ValueError(f"category {category_id} has an invalid parent")
        categories[category_id] = (parent_id, _text(title, f"category {category_id} title"))

    # Iterative so a deep but valid category tree does not hit Python's
    # recursion limit. Validate unused categories as well as the books' paths.
    paths = {}
    for category_id in categories:
        chain, seen = [], set()
        current = category_id
        while current is not None and current not in paths:
            if current in seen:
                raise ValueError(f"category cycle at {current}")
            if current not in categories:
                raise ValueError(f"missing parent category {current}")
            seen.add(current)
            chain.append(current)
            current = categories[current][0]
        path = () if current is None else paths[current]
        for item in reversed(chain):
            path = (*path, categories[item][1])
            paths[item] = path
    return paths


def read_catalogue(db: Path, expected_db_version: int, release_tag: str) -> dict:
    if type(expected_db_version) is not int or expected_db_version < 1:
        raise ValueError("expected DB version must be a positive integer")
    if not re.fullmatch(rf"v{expected_db_version}-[0-9]{{14}}", release_tag):
        raise ValueError("release tag must be v<expected DB version>-<UTC timestamp>")
    # resolve(strict=True) and mode=ro must never manufacture an empty DB when
    # the final build is missing. A read transaction keeps metadata coherent
    # even if the caller supplies a DB that is still in WAL mode.
    uri = db.resolve(strict=True).as_uri() + "?mode=ro"
    connection = sqlite3.connect(uri, uri=True)
    try:
        connection.execute("PRAGMA query_only=ON")
        connection.execute("BEGIN")
        versions = connection.execute(
            "SELECT value FROM schema_meta WHERE key='db_version'"
        ).fetchall()
        if versions != [(str(expected_db_version),)]:
            raise ValueError("final DB version does not match the expected release version")
        paths = _category_paths(connection)
        books, seen = [], set()
        # sourceId is an importer identity, NOT a deep-link source parameter.
        # Every book here belongs to the final official DB, including protected
        # books; only public catalogue metadata is exported, never their text.
        for book_id, title, category_id in connection.execute(
            "SELECT id, title, categoryId FROM book ORDER BY id"
        ):
            if type(book_id) is not int or book_id < 1 or book_id in seen:
                raise ValueError("book IDs must be unique positive integers")
            if type(category_id) is not int or category_id not in paths:
                raise ValueError(f"book {book_id} refers to a missing category")
            seen.add(book_id)
            books.append({
                "book_id": book_id,
                "title": _text(title, f"book {book_id} title"),
                "category_path": list(paths[category_id]),
                "link": f"otzaria://open/book/{book_id}",
            })
        if not books:
            raise ValueError("final DB has no books")
        return {
            "schema_version": 1,
            "db_version": expected_db_version,
            "release_tag": release_tag,
            "books": books,
        }
    finally:
        connection.close()


def _csv_text(value: str) -> str:
    # CSV quoting escapes delimiters, but does not stop a spreadsheet from
    # interpreting a cell as a formula. JSON keeps the exact original text.
    trimmed = value.lstrip(" \t\r\n")
    if value.startswith(("\t", "\r", "\n")) or trimmed.startswith(("=", "+", "-", "@")):
        return "'" + value
    return value


def export_catalogue(db: Path, output: Path, expected_db_version: int, release_tag: str) -> int:
    if output.exists() or output.is_symlink():
        raise ValueError("output directory already exists; refuse to reuse stale catalogue files")
    value = read_catalogue(db, expected_db_version, release_tag)
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = Path(tempfile.mkdtemp(prefix=".book-links-", dir=output.parent))
    try:
        (temporary / JSON_NAME).write_text(
            json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False) + "\n",
            encoding="utf-8",
        )
        with (temporary / CSV_NAME).open("w", encoding="utf-8-sig", newline="") as stream:
            writer = csv.writer(stream, lineterminator="\r\n")
            writer.writerow(CSV_FIELDS)
            for book in value["books"]:
                writer.writerow((
                    book["book_id"],
                    _csv_text(book["title"]),
                    _csv_text(" / ".join(book["category_path"])),
                    book["link"],
                    value["db_version"],
                    value["release_tag"],
                ))
        # The workflow stages only this complete directory, never a partial
        # JSON/CSV pair left by a failed generation.
        temporary.rename(output)
    finally:
        if temporary.exists():
            shutil.rmtree(temporary)
    return len(value["books"])


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, type=Path)
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--expected-db-version", required=True, type=int)
    parser.add_argument("--release-tag", required=True)
    args = parser.parse_args()
    try:
        count = export_catalogue(args.db, args.output_dir, args.expected_db_version, args.release_tag)
    except (OSError, ValueError, sqlite3.Error) as error:
        print(f"book link catalogue error: {error}", file=sys.stderr)
        return 1
    print(f"book link catalogue: {count} books, DB {args.expected_db_version}, {args.release_tag}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
