"""Release, transaction and incremental-update regressions for the fixed-page importer."""
import contextlib
import copy
import json
import sqlite3
import subprocess
import sys
import unittest
from unittest import mock

import fixed_pages as fp
import test_fixed_pages as fixtures


class SyncTest(unittest.TestCase):
    def setUp(self):
        self.fixture = fixtures.FixedPagesTest()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.db = self.fixture.db

    def run_cli(self, path, registry=None, previous=None):
        registry_path = self.fixture.base / "editions.json"
        registry_path.write_text(json.dumps(registry or {"editions": []}), encoding="utf-8")
        self.report = self.fixture.base / "report.json"
        args = [sys.executable, fp.__file__, "--db", str(path), "--registry", str(registry_path),
                "--report", str(self.report)]
        if previous is not None:
            prior = self.fixture.base / "previous-editions.json"
            prior.write_text(json.dumps(previous), encoding="utf-8")
            args += ["--previous-registry", str(prior)]
        return subprocess.run(args, capture_output=True, text=True)

    def test_cli_requires_existing_stamped_library_and_skips_older_schemas(self):
        missing = self.fixture.base / "typo.db"
        self.assertNotEqual(self.run_cli(missing).returncode, 0)
        self.assertFalse(missing.exists())
        with contextlib.closing(sqlite3.connect(missing)) as other, other:
            self.assertNotEqual(self.run_cli(missing).returncode, 0)
            self.assertEqual(other.execute("SELECT name FROM sqlite_master").fetchall(), [])
            other.execute("CREATE TABLE schema_meta(key PRIMARY KEY, value)")
            other.execute("INSERT INTO schema_meta VALUES('db_schema_version','7')")
            other.commit()
            self.assertEqual(self.run_cli(missing).returncode, 0)
            self.assertEqual(json.loads(self.report.read_text()), [])
            # Historical stamps do not require a schema-8 registry to exist.
            absent = self.fixture.base / "no-such-registry.json"
            result = subprocess.run([sys.executable, fp.__file__, "--db", str(missing),
                                     "--registry", str(absent), "--previous-registry", str(absent),
                                     "--report", str(self.report)], capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            other.execute("UPDATE schema_meta SET value='9'")
            other.commit()
            self.assertNotEqual(self.run_cli(missing).returncode, 0)
            self.assertEqual(other.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall(),
                             [("schema_meta",)])
            other.execute("UPDATE schema_meta SET value='8'")
            other.commit()
            self.assertNotEqual(self.run_cli(missing).returncode, 0)
            self.assertIsNone(other.execute("SELECT name FROM sqlite_master WHERE name='fixed_page_edition'").fetchone())

    def test_rejects_all_malformed_reader_sources_and_preserves_previous_pages(self):
        f = self.fixture
        f.artifact()
        f.sync()
        original = self.db.execute("SELECT * FROM fixed_page_page").fetchall()
        for bad in (None, {}, [], False, "", 0, {"bookId": 101}):
            with self.subTest(source=bad):
                record = f.record()
                record["coverage"][0]["source"] = bad
                f.artifact([record])
                with self.assertRaises(ValueError):
                    f.sync()
                self.assertEqual(self.db.execute("SELECT * FROM fixed_page_page").fetchall(), original)

    def test_unchanged_artifact_has_no_database_writes_or_page_verification(self):
        f = self.fixture
        f.artifact()
        f.sync()
        changes = self.db.total_changes
        with mock.patch.object(fp, "verify_page", side_effect=AssertionError("unchanged page revalidated")):
            self.assertFalse(f.sync()[0]["needsBuild"])
        self.assertEqual(self.db.total_changes, changes)

    def test_same_input_replaces_only_changed_page_rows_and_preserves_dependencies(self):
        f = self.fixture
        f.artifact([f.record(page) for page in ["a", "b", "c", "d"]])
        f.sync()
        self.db.executescript("""
            CREATE TEMP TABLE writes(op TEXT, page TEXT);
            CREATE TEMP TRIGGER page_insert AFTER INSERT ON fixed_page_page
              BEGIN INSERT INTO writes VALUES('insert',new.page); END;
            CREATE TEMP TRIGGER page_update AFTER UPDATE ON fixed_page_page
              BEGIN INSERT INTO writes VALUES('update',new.page); END;
            CREATE TEMP TRIGGER page_delete AFTER DELETE ON fixed_page_page
              BEGIN INSERT INTO writes VALUES('delete',old.page); END;
            CREATE TEMP TRIGGER dep_insert AFTER INSERT ON fixed_page_dependency
              BEGIN INSERT INTO writes VALUES('dependency',new.bookId); END;
            CREATE TEMP TRIGGER dep_update AFTER UPDATE ON fixed_page_dependency
              BEGIN INSERT INTO writes VALUES('dependency',new.bookId); END;
            CREATE TEMP TRIGGER dep_delete AFTER DELETE ON fixed_page_dependency
              BEGIN INSERT INTO writes VALUES('dependency',old.bookId); END;
        """)
        b = f.record("b")
        b["coverage"][0].pop("source")
        b["coverage"][0]["reviewedUnrestricted"] = True
        f.artifact([f.record("a"), f.record("d"), b, f.record("e")])
        self.assertFalse(f.sync()[0]["needsBuild"])
        self.assertCountEqual(self.db.execute("SELECT * FROM writes").fetchall(),
                              [("update", "b"), ("update", "d"), ("delete", "c"), ("insert", "e")])
        self.assertEqual(self.db.execute("SELECT page FROM fixed_page_page ORDER BY ordinal").fetchall(),
                         [("a",), ("d",), ("b",), ("e",)])

    def test_partial_materialization_requires_reimport_even_when_no_artifact_is_supplied(self):
        f = self.fixture
        f.artifact([f.record("a"), f.record("b")])
        f.sync()
        self.db.execute("DELETE FROM fixed_page_page WHERE page='b'")
        self.db.commit()
        no_file = copy.deepcopy(f.registry)
        del no_file["editions"][0]["artifact"]
        self.assertTrue(f.sync(no_file)[0]["needsBuild"])
        self.assertIsNone(self.db.execute("SELECT builtInputHash FROM fixed_page_edition").fetchone()[0])
        self.assertFalse(f.sync()[0]["needsBuild"])
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM fixed_page_page").fetchone()[0], 2)

    def test_withdrawn_artifact_only_reactivates_previously_verified_input(self):
        f = self.fixture
        f.artifact()
        self.assertFalse(f.sync()[0]["needsBuild"])
        no_file = copy.deepcopy(f.registry)
        del no_file["editions"][0]["artifact"]
        self.db.execute("UPDATE line SET content='edited' WHERE id=1001")
        self.assertTrue(f.sync(no_file)[0]["needsBuild"])
        self.db.execute("UPDATE line SET content='כל מצות שבתורה' WHERE id=1001")
        self.assertFalse(f.sync(no_file)[0]["needsBuild"])
        # Replacing the original edition at new inputs changes which state is available locally.
        f.spec["recipe"]["rules"]["rev"] += 1
        f.artifact()
        self.assertFalse(f.sync()[0]["needsBuild"])
        self.assertTrue(f.sync(no_file)[0]["needsBuild"])

    def test_changed_dependency_stamp_disables_readiness_until_verified(self):
        f = self.fixture
        f.artifact()
        f.sync()
        self.db.execute("UPDATE book SET contentHash=444 WHERE id=101")
        self.db.commit()
        no_file = copy.deepcopy(f.registry)
        del no_file["editions"][0]["artifact"]
        self.assertTrue(f.sync(no_file)[0]["needsBuild"])
        self.assertFalse(f.sync()[0]["needsBuild"])
        self.assertEqual(self.db.execute("SELECT contentHash FROM fixed_page_dependency WHERE bookId=101").fetchone(),
                         ("444",))

    def test_fresh_release_uses_published_registry_to_distinguish_missing_sources(self):
        f = self.fixture
        # The fresh build has no fixed_page rows from the previous release.
        self.db.execute("DELETE FROM line WHERE bookId=102")
        self.db.execute("DELETE FROM book WHERE id=102")
        self.db.commit()
        self.assertNotEqual(self.run_cli(f.path, f.registry).returncode, 0)
        result = self.run_cli(f.path, f.registry, previous=f.registry)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(self.report.read_text())[0]
        self.assertEqual(report["missingBooks"], [102])
        self.assertTrue(report["needsBuild"])
        self.assertIsNone(self.db.execute("SELECT builtInputHash FROM fixed_page_edition").fetchone()[0])
        f.spec["books"].append(910)
        result = self.run_cli(f.path, f.registry, previous={"editions": [{"id": f.spec["id"], "books": [101,102]}]})
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("910", result.stderr)

    def test_second_writer_cannot_change_sources_between_fingerprint_and_publication(self):
        f = self.fixture
        f.artifact()
        contender = sqlite3.connect(f.path, timeout=0, isolation_level=None)
        self.addCleanup(contender.close)
        original = fp.input_state
        attempts = []

        def try_concurrent_write(*args):
            state = original(*args)
            with self.assertRaisesRegex(sqlite3.OperationalError, "locked"):
                contender.execute("UPDATE line SET content='other writer' WHERE id=1002")
            attempts.append(1)
            return state

        with mock.patch.object(fp, "input_state", side_effect=try_concurrent_write):
            self.assertFalse(f.sync()[0]["needsBuild"])
        self.assertEqual(attempts, [1])
        contender.execute("UPDATE line SET content='other writer' WHERE id=1002")
        self.assertTrue(f.sync()[0]["needsBuild"])

    def test_import_failure_rolls_back_schema_and_retry_works(self):
        f = self.fixture
        for table in reversed(fp.SCHEMA["tables"]):
            self.db.execute("DROP TABLE " + table["name"])
        self.db.commit()
        f.artifact()
        broken = f.record()
        broken["coverage"][0]["source"] = {}
        f.artifact([broken])
        with self.assertRaises(ValueError):
            f.sync()
        self.assertEqual(self.db.execute("SELECT count(*) FROM sqlite_master WHERE name GLOB 'fixed_page_*'").fetchone()[0], 0)
        f.artifact()
        self.assertFalse(f.sync()[0]["needsBuild"])


if __name__ == "__main__":
    unittest.main()
