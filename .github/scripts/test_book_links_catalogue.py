"""Book identities from a real schema fixture through the actual release staging."""

import csv
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import yaml

import test_build_provenance as provenance_fixture


ROOT = Path(__file__).parents[2]
SCRIPT = Path(__file__).with_name("export_book_links.py")
SCHEMA = ROOT / "dao/src/commonMain/sqldelight/io/github/kdroidfilter/seforimlibrary/db/Database.sq"
SPEC = importlib.util.spec_from_file_location("export_book_links", SCRIPT)
exporter = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(exporter)
contract = provenance_fixture.contract
TAG = "v41-20261129010203"


def fixture(db: Path) -> None:
    schema = SCHEMA.read_text(encoding="utf-8")
    with sqlite3.connect(db) as connection:
        connection.execute("PRAGMA foreign_keys=ON")
        for table in ("schema_meta", "source", "category", "book"):
            statement = re.search(
                rf"CREATE TABLE IF NOT EXISTS {table} \(.*?\n\);", schema, re.DOTALL
            )
            assert statement is not None, f"production table {table} is missing"
            connection.execute(statement.group())
        connection.execute("INSERT INTO schema_meta VALUES ('db_version', '41')")
        connection.executemany("INSERT INTO source VALUES (?, ?)", [(1, "Otzaria"), (56, "Sefaria")])
        connection.executemany(
            "INSERT INTO category(id, parentId, title) VALUES (?, ?, ?)",
            [(1, None, "תלמוד"), (2, 1, "בבלי"), (3, None, "הלכה / דרוש")],
        )
        # Deliberately duplicate titles with different official IDs and
        # importer sourceIds. Neither is a reason to merge or re-key a book.
        connection.executemany(
            "INSERT INTO book(id, categoryId, sourceId, title, notesContent) VALUES (?, ?, ?, ?, ?)",
            [(9, 3, 56, "חידושים", "private note text"), (7, 2, 1, "חידושים", "other note text")],
        )
        connection.execute("CREATE TABLE line(content TEXT)")
        connection.execute("INSERT INTO line VALUES ('private full text must not be exported')")


class BookLinksCatalogueTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.db = self.root / "books #? &.db"
        fixture(self.db)
        self.output = self.root / "catalogue"

    def export(self, db=None, output=None, version=41, tag=TAG):
        return exporter.export_catalogue(db or self.db, output or self.output, version, tag)

    def test_exact_ids_titles_paths_and_official_links_without_text(self):
        before = hashlib.sha256(self.db.read_bytes()).hexdigest()
        self.assertEqual(self.export(), 2)
        value = json.loads((self.output / exporter.JSON_NAME).read_bytes())
        self.assertEqual(value, {
            "schema_version": 1, "db_version": 41, "release_tag": TAG,
            "books": [
                {"book_id": 7, "title": "חידושים", "category_path": ["תלמוד", "בבלי"],
                 "link": "otzaria://open/book/7"},
                {"book_id": 9, "title": "חידושים", "category_path": ["הלכה / דרוש"],
                 "link": "otzaria://open/book/9"},
            ],
        })
        self.assertEqual(hashlib.sha256(self.db.read_bytes()).hexdigest(), before)
        raw = (self.output / exporter.CSV_NAME).read_bytes()
        self.assertTrue(raw.startswith(b"\xef\xbb\xbf"))
        rows = list(csv.DictReader(io.StringIO(raw.decode("utf-8-sig"), newline="")))
        self.assertEqual(rows[0], {
            "book_id": "7", "title": "חידושים", "category_path": "תלמוד / בבלי",
            "link": "otzaria://open/book/7", "db_version": "41", "release_tag": TAG,
        })
        self.assertEqual(rows[1]["link"], "otzaria://open/book/9")
        self.assertNotIn(b"private", raw)

    def test_repeated_export_is_byte_identical(self):
        self.export()
        other = self.root / "again"
        self.export(output=other)
        for name in (exporter.CSV_NAME, exporter.JSON_NAME):
            self.assertEqual((self.output / name).read_bytes(), (other / name).read_bytes())

    def test_new_release_uses_live_ids_after_rename_addition_and_removal(self):
        self.export()
        with sqlite3.connect(self.db) as connection:
            connection.execute("UPDATE schema_meta SET value='42' WHERE key='db_version'")
            connection.execute("UPDATE book SET title='שם מתוקן' WHERE id=7")
            connection.execute("DELETE FROM book WHERE id=9")
            connection.execute("INSERT INTO book(id, categoryId, sourceId, title) VALUES (100, 3, 56, 'נוסף')")
        target = self.root / "next"
        self.export(output=target, version=42, tag="v42-20261130010203")
        value = json.loads((target / exporter.JSON_NAME).read_bytes())
        self.assertEqual([(b["book_id"], b["title"], b["link"]) for b in value["books"]], [
            (7, "שם מתוקן", "otzaria://open/book/7"), (100, "נוסף", "otzaria://open/book/100"),
        ])
        self.assertEqual(value["db_version"], 42)

    def test_csv_quotes_newlines_and_formulas_while_json_keeps_original_text(self):
        titles = ['=HYPERLINK("x","y")\nחדש', " +2", "\tרגיל", "@name", "-1"]
        with sqlite3.connect(self.db) as connection:
            connection.execute("DELETE FROM book")
            connection.executemany(
                "INSERT INTO book(id, categoryId, sourceId, title) VALUES (?, 2, 1, ?)",
                enumerate(titles, 1),
            )
        self.export()
        value = json.loads((self.output / exporter.JSON_NAME).read_bytes())
        self.assertEqual([book["title"] for book in value["books"]], titles)
        with (self.output / exporter.CSV_NAME).open(encoding="utf-8-sig", newline="") as stream:
            rows = list(csv.DictReader(stream))
        self.assertEqual([row["title"] for row in rows], ["'" + title for title in titles])

    def test_invalid_identity_or_category_fails_without_partial_files(self):
        mutations = [
            "DELETE FROM book",
            "UPDATE book SET id=0 WHERE id=7",
            "UPDATE book SET title='' WHERE id=7",
            "UPDATE book SET categoryId=99 WHERE id=7",
            "UPDATE category SET parentId=2 WHERE id=1",
            "UPDATE category SET parentId=99 WHERE id=1",
            "UPDATE category SET title=' ' WHERE id=3",
            "ALTER TABLE book RENAME TO original_book; CREATE TABLE book AS SELECT * FROM original_book; "
            "INSERT INTO book SELECT * FROM original_book WHERE id=7",
            "ALTER TABLE schema_meta RENAME TO original_meta; CREATE TABLE schema_meta AS SELECT * FROM original_meta; "
            "INSERT INTO schema_meta SELECT * FROM original_meta",
            "UPDATE schema_meta SET value='041' WHERE key='db_version'",
        ]
        for index, mutation in enumerate(mutations):
            with self.subTest(mutation=mutation):
                db, output = self.root / f"invalid-{index}.db", self.root / f"invalid-{index}"
                fixture(db)
                with sqlite3.connect(db) as connection:
                    connection.executescript(mutation)
                with self.assertRaises(ValueError):
                    self.export(db=db, output=output)
                self.assertFalse(output.exists())
        self.assertEqual(list(self.root.glob(".book-links-*")), [])

    def test_missing_or_wrong_version_never_creates_a_database_or_output(self):
        missing = self.root / "missing.db"
        with self.assertRaises(FileNotFoundError):
            self.export(db=missing)
        self.assertFalse(missing.exists())
        for version, tag in [(42, "v42-20261129010203"), (41, "v40-20261129010203"),
                             (41, "latest"), (0, "v0-20261129010203"), (True, TAG)]:
            with self.subTest(version=version, tag=tag), self.assertRaises(ValueError):
                self.export(version=version, tag=tag)
        self.assertFalse(self.output.exists())

    def test_failed_csv_write_does_not_publish_the_already_written_json(self):
        with patch.object(exporter.csv, "writer", side_effect=OSError("disk full")):
            with self.assertRaisesRegex(OSError, "disk full"):
                self.export()
        self.assertFalse(self.output.exists())
        self.assertEqual(list(self.root.glob(".book-links-*")), [])

    def test_stale_output_is_not_reused_or_overwritten(self):
        self.output.mkdir()
        stale = self.output / exporter.CSV_NAME
        stale.write_bytes(b"old catalogue")
        with self.assertRaisesRegex(ValueError, "already exists"):
            self.export()
        self.assertEqual(stale.read_bytes(), b"old catalogue")
        self.assertFalse((self.output / exporter.JSON_NAME).exists())

    def test_deep_category_tree_does_not_depend_on_python_recursion(self):
        with sqlite3.connect(self.db) as connection:
            connection.executemany(
                "INSERT INTO category(id, parentId, title) VALUES (?, ?, ?)",
                [(i, i - 1 if i > 10 else 1, str(i)) for i in range(10, 1110)],
            )
            connection.execute("UPDATE book SET categoryId=1109 WHERE id=7")
        self.export()
        value = json.loads((self.output / exporter.JSON_NAME).read_bytes())
        self.assertEqual(len(value["books"][0]["category_path"]), 1101)
        self.assertEqual(value["books"][0]["category_path"][-1], "1109")

    def test_all_metadata_comes_from_one_read_snapshot(self):
        writer = sqlite3.connect(self.db)
        self.addCleanup(writer.close)
        writer.execute("PRAGMA journal_mode=WAL")
        original_connect = sqlite3.connect

        class ConcurrentUpdate(sqlite3.Connection):
            def execute(self, sql, parameters=()):
                if sql == "SELECT id, title, categoryId FROM book ORDER BY id":
                    writer.execute("UPDATE book SET title='new title' WHERE id=7")
                    writer.execute("UPDATE schema_meta SET value='42' WHERE key='db_version'")
                    writer.commit()
                return super().execute(sql, parameters)

        def connect(*args, **kwargs):
            return original_connect(*args, factory=ConcurrentUpdate, **kwargs)

        with patch.object(exporter.sqlite3, "connect", side_effect=connect):
            self.export()
        value = json.loads((self.output / exporter.JSON_NAME).read_bytes())
        self.assertEqual((value["db_version"], value["books"][0]["title"]), (41, "חידושים"))
        self.assertEqual(writer.execute("SELECT title FROM book WHERE id=7").fetchone(), ("new title",))

    def test_cli_failure_retains_a_nonzero_status_and_reports_the_version_error(self):
        result = subprocess.run([
            sys.executable, str(SCRIPT), "--db", str(self.db), "--output-dir", str(self.output),
            "--expected-db-version", "42", "--release-tag", "v42-20261129010203",
        ], capture_output=True, text=True, check=False)
        self.assertEqual(result.returncode, 1)
        self.assertIn("final DB version", result.stderr)
        self.assertFalse(self.output.exists())


class BookLinksReleaseTest(unittest.TestCase):
    def test_real_workflow_stages_both_hashes_and_verifies_the_exact_remote_assets(self):
        workflow = yaml.safe_load((ROOT / ".github/workflows/manual-generate-release.yml").read_text())
        steps = {step["name"]: step for step in workflow["jobs"]["build-and-release"]["steps"] if "name" in step}
        baseline = provenance_fixture.BuildProvenanceContractTest().value()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            build = root / "build"
            build.mkdir()
            fixture(build / "seforim.db")
            (root / ".pipeline-control").symlink_to(ROOT, target_is_directory=True)
            schema = {"db_schema_version": 7, "tables": {"book": ["id", "title"], "schema_meta": ["key", "value"]}}
            (build / "db_schema.json").write_text(json.dumps(schema))
            (build / "seforim-schema7.db.zst").write_bytes(b"fixture full DB asset")
            (build / "seforim.db.buildstate.zst").write_bytes(b"fixture allocator asset")
            lineage = {key: baseline[key] for key in ("config_sha256", "source_links_tree_sha256", "packaged_links_tree_sha256")}
            (root / "lineage.json").write_text(json.dumps(lineage))
            env = dict(os.environ, EXPECTED_DB_VERSION="41", RELEASE_TAG=TAG,
                       MANUAL_LINKS_LINEAGE=str(root / "lineage.json"), FULL_DB_ASSET="seforim-schema7.db.zst",
                       PRIVATE_REPO="", EXPECTED_LINKER_SNAPSHOT_ZST_SHA256=baseline["snapshot_zst_sha256"])
            fields = {
                "CORRELATION_ID": "correlation_id", "SOURCE_COMMIT": "source_commit",
                "SEFARIA_TAG": "sefaria_tag", "SEFARIA_METADATA_SHA": "sefaria_release_metadata_sha256",
                "SEFARIA_ARCHIVE_SHA": "sefaria_archive_sha256", "OTZARIA_TAG": "otzaria_tag",
                "OTZARIA_ASSET_SHA": "otzaria_asset_sha256", "EXPECTED_LINKS_COMMIT": "expected_links_commit",
                "OTZARIA_TARGET_COMMIT": "otzaria_target_commit", "FORDB_ARCHIVE_SHA": "fordb_archive_sha256",
                "FORDB_TAG": "fordb_tag", "LINKER_PAYLOAD_SHA256": "linker_payload_sha256",
                "LINKER_ENGINE_FINGERPRINT": "linker_engine_fingerprint", "LINKER_RELINK_RUN_ID": "linker_relink_run_id",
                "LINKER_COMMIT": "linker_commit", "LINKER_RELINK_RUN_ATTEMPT": "linker_relink_run_attempt",
                "RELINK_REQUEST_ID": "linker_relink_request_id", "PHASE2_IMPLEMENTATION_COMMIT": "phase2_implementation_commit",
            }
            env.update({key: str(baseline[value]) for key, value in fields.items()})
            for name in ("Export book link catalogue", "Stage release assets"):
                result = subprocess.run(["bash", "-c", steps[name]["run"]], cwd=root, env=env,
                                        capture_output=True, text=True, check=False)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            stage = root / "release-staging"
            provenance = contract.load(stage / "build_provenance.json")
            contract.validate(provenance)
            descriptors = {asset["name"]: asset for asset in provenance["assets"]}
            for name in (exporter.CSV_NAME, exporter.JSON_NAME):
                data = (stage / name).read_bytes()
                self.assertEqual(descriptors[name], {"name": name, "size": len(data), "sha256": hashlib.sha256(data).hexdigest()})
                self.assertEqual(data, (build / "book-links" / name).read_bytes())

            # Run the workflow's actual remote-verification Python, without
            # invoking GitHub or any release mutation. The new assets participate
            # in exactly the same all-assets comparison as the database.
            publish = steps["Create draft, verify every uploaded asset, then publish"]["run"]
            verifier = publish.split("verify_remote() {", 1)[1].split("<<'PY'\n", 1)[1].split("\nPY\n", 1)[0]
            actual = [{"name": p.name, "size": p.stat().st_size, "digest": "sha256:" + hashlib.sha256(p.read_bytes()).hexdigest()}
                      for p in stage.iterdir()]
            cases = [actual, [a for a in actual if a["name"] != exporter.CSV_NAME],
                     [dict(a, digest="sha256:" + "0" * 64) if a["name"] == exporter.JSON_NAME else a for a in actual],
                     actual + [{"name": "unexpected.json", "size": 1, "digest": "sha256:" + "0" * 64}]]
            for index, assets in enumerate(cases):
                remote = root / "remote.json"
                remote.write_text(json.dumps({"assets": assets}))
                result = subprocess.run([sys.executable, "-c", verifier, str(remote), str(stage)],
                                        capture_output=True, text=True, check=False)
                self.assertEqual(result.returncode == 0, index == 0, result.stderr)

            # A missing half cannot get as far as a valid provenance. This is
            # deliberately strict, unlike the unrelated advisory library stats.
            shutil.rmtree(stage)
            (build / "book-links" / exporter.JSON_NAME).unlink()
            result = subprocess.run(["bash", "-c", steps["Stage release assets"]["run"]], cwd=root, env=env,
                                    capture_output=True, text=True, check=False)
            self.assertNotEqual(result.returncode, 0)
            self.assertFalse((stage / "build_provenance.json").exists())


if __name__ == "__main__":
    unittest.main()
