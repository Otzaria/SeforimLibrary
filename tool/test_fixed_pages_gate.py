"""Exercise the release readiness gate against databases produced by the importer."""
import contextlib
import hashlib
import io
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import fixed_pages as fp
import fixed_page_gate as gate


def source_hash(rows):
    return hashlib.sha256(json.dumps(rows, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()


class FixedPageGateTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.base = Path(temporary.name)
        self.previous = self.base / "previous.db"
        with contextlib.closing(sqlite3.connect(self.previous)) as db:
            db.executescript("""
                CREATE TABLE schema_meta(key TEXT PRIMARY KEY,value TEXT);
                INSERT INTO schema_meta VALUES('db_schema_version','8');
                CREATE TABLE book(id INTEGER PRIMARY KEY,title TEXT NOT NULL,contentHash INTEGER NOT NULL DEFAULT 0);
                CREATE TABLE line(id INTEGER PRIMARY KEY,bookId INTEGER NOT NULL,lineIndex INTEGER NOT NULL,heRef TEXT,content TEXT NOT NULL);
                INSERT INTO book VALUES(1,'first book',11),(2,'second book',22);
                INSERT INTO line VALUES(10,1,0,'1:1','first text'),(20,2,0,'2:1','second text');
            """)
        self.registry = {"editions": [self.spec("one", 1, "first text", "first book"),
                                      self.spec("two", 2, "second text", "second book")]}
        self.sync(self.previous)
        self.current = self.base / "current.db"
        shutil.copy(self.previous, self.current)

    def spec(self, edition_id, book, text, title):
        return {"id": edition_id, "title": edition_id, "books": [book],
                "recipe": {"generator": "g", "rules": {"r": 1}, "renderer": "0.9.0", "fonts": {"f": "1"}, "contract": 3},
                "artifact": f"{edition_id}.json", "_page": (book, text, title)}

    def sync(self, path, registry=None):
        registry = registry or self.registry
        with contextlib.closing(sqlite3.connect(path)) as db:
            for spec in registry["editions"]:
                book, text, title = spec["_page"]
                state = fp.input_state(db, spec, {})[0]
                record = {"payload": {"v": 1, "tract": "volume", "page": "1", "w": 10, "h": 10, "boldEm": 1, "leadEm": 1,
                                      "els": [{"c": ["line"], "runs": [[text, []]]}]},
                          "coverage": [{"element": 0, "run": 0, "textSha256": fp.digest(text), "source": {
                              "bookId": book, "title": title, "firstLine": 0, "lastLine": 0,
                              "contentSha256": source_hash([[0, text]])}}]}
                artifact = {"editionId": spec["id"], "inputHash": state, "pages": [record]}
                (self.base / spec["artifact"]).write_text(json.dumps(artifact), encoding="utf-8")
            with db:
                fp.sync(db, {"editions": [{k: v for k, v in s.items() if k != "_page"} for s in registry["editions"]]},
                        self.base)

    def execute(self, path, *statements):
        with contextlib.closing(sqlite3.connect(path)) as db, db:
            for statement in statements:
                db.execute(statement)

    def run_gate(self, *extra):
        output, errors = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors):
            code = gate.main(["--previous-db", str(self.previous), "--db", str(self.current), *extra])
        return code, output.getvalue() + errors.getvalue()

    def test_unchanged_readiness_passes(self):
        self.assertEqual(gate.ready_editions(self.previous), {"one", "two"})
        self.assertEqual(self.run_gate()[0], 0)

    def test_stale_edition_fails_unless_explicitly_allowed(self):
        # The artifact on disk is stale for the changed text, so the edition stops being ready.
        self.execute(self.current, "UPDATE line SET content='changed' WHERE id=10")
        with contextlib.closing(sqlite3.connect(self.current)) as db, db:
            fp.sync(db, {"editions": [{k: v for k, v in s.items() if k != "_page"} for s in self.registry["editions"]]},
                    self.base)
        self.assertEqual(gate.ready_editions(self.current), {"two"})
        code, output = self.run_gate()
        self.assertEqual(code, 1)
        self.assertIn("fixed-page edition one was ready", output)
        self.assertEqual(self.run_gate("--allow-regression", "two")[0], 1)
        self.assertEqual(self.run_gate("--allow-regression", "one")[0], 0)
        self.assertEqual(self.run_gate("--allow-regression", " two , one ")[0], 0)

    def test_reader_predicate_rejects_changed_or_unset_dependencies(self):
        for statement in ("UPDATE book SET contentHash=99 WHERE id=1", "UPDATE book SET contentHash=0 WHERE id=1",
                          "DELETE FROM fixed_page_dependency WHERE editionId='one'",
                          "UPDATE fixed_page_edition SET builtInputHash=NULL WHERE id='one'",
                          "UPDATE fixed_page_edition SET recipeJson=json_set(recipeJson,'$.books',json('[1,2]')) WHERE id='one'"):
            with self.subTest(statement=statement):
                shutil.copy(self.previous, self.current)
                self.execute(self.current, "PRAGMA foreign_keys=OFF", statement)
                self.assertEqual(gate.ready_editions(self.current), {"two"})
                self.assertEqual(self.run_gate()[0], 1)

    def test_removed_edition_is_a_regression(self):
        self.execute(self.current, "PRAGMA foreign_keys=ON", "DELETE FROM fixed_page_edition WHERE id='two'")
        self.assertEqual(self.run_gate()[0], 1)
        self.assertEqual(self.run_gate("--allow-regression", "two")[0], 0)

    def test_an_edition_without_pages_is_not_available(self):
        self.execute(self.current, "DELETE FROM fixed_page_page WHERE editionId='one'")
        self.assertEqual(gate.ready_editions(self.current), {"two"})
        self.assertEqual(self.run_gate()[0], 1)
        self.assertEqual(self.run_gate("--allow-regression", "one")[0], 0)
        # An edition that was already empty did not serve pages in that release.
        self.execute(self.previous, "DELETE FROM fixed_page_page WHERE editionId='one'")
        self.assertEqual(gate.ready_editions(self.previous), {"two"})
        self.assertEqual(self.run_gate()[0], 0)

    def test_new_or_unchanged_editions_never_fail(self):
        shutil.copy(self.previous, self.current)
        self.execute(self.previous, "PRAGMA foreign_keys=ON", "DELETE FROM fixed_page_edition WHERE id='two'")
        code, output = self.run_gate("--allow-regression", "two")
        self.assertEqual(code, 0)
        self.assertIn("did not regress", output)

    def test_a_regression_against_any_previous_release_fails(self):
        # The latest release lost "two"; the latest stable release still served it.
        stable = self.base / "stable.db"
        shutil.copy(self.previous, stable)
        self.execute(self.previous, "PRAGMA foreign_keys=ON", "DELETE FROM fixed_page_edition WHERE id='two'")
        self.execute(self.current, "PRAGMA foreign_keys=ON", "DELETE FROM fixed_page_edition WHERE id='two'")
        self.assertEqual(self.run_gate()[0], 0)
        code, output = self.run_gate("--previous-db", str(stable))
        self.assertEqual(code, 1)
        self.assertIn("fixed-page edition two was ready", output)
        self.assertEqual(self.run_gate("--previous-db", str(stable), "--allow-regression=two")[0], 0)
        verdict = gate.evaluate([self.previous, stable], self.current, set())
        self.assertEqual(verdict["previousReadyByDatabase"], {str(self.previous): ["one"], str(stable): ["one", "two"]})
        self.assertEqual(verdict["unapproved"], ["two"])

    def set_required(self, path, edition_id, value):
        self.execute(path, f"UPDATE fixed_page_edition SET recipeJson=json_set(recipeJson,"
                           f"'$.reviewedArtifact.requiredRenderer',{json.dumps(value)}) WHERE id='{edition_id}'")

    def test_a_raised_renderer_requirement_warns_without_failing(self):
        self.assertEqual(gate.ready_requirements(self.previous), {"one": "0.2.0", "two": "0.2.0"})
        self.set_required(self.current, "two", "0.10.0")
        code, output = self.run_gate()
        self.assertEqual(code, 0)
        self.assertIn("::warning::fixed-page edition two now needs renderer 0.10.0 (was 0.2.0", output)
        self.assertNotIn("edition one now needs", output)
        verdict = gate.evaluate([self.previous], self.current, set())
        self.assertEqual(verdict["rendererRaised"], [
            {"editionId": "two", "previous": "0.2.0", "current": "0.10.0", "database": str(self.previous)}])

    def test_an_equal_or_lower_requirement_does_not_warn(self):
        self.set_required(self.previous, "one", "0.9.0")
        self.set_required(self.current, "one", "0.9.0")
        self.set_required(self.previous, "two", "0.10.0")
        self.set_required(self.current, "two", "0.9.0")
        code, output = self.run_gate()
        self.assertEqual(code, 0)
        self.assertNotIn("needs renderer", output)

    def test_an_unreadable_requirement_is_a_readiness_regression(self):
        for renderer in (None, "", "0.10", "latest", 10):
            with self.subTest(renderer=renderer):
                shutil.copy(self.previous, self.current)
                if renderer is None:
                    self.execute(self.current, "UPDATE fixed_page_edition SET recipeJson="
                                 "json_remove(recipeJson,'$.reviewedArtifact.requiredRenderer') WHERE id='one'")
                else:
                    with contextlib.closing(sqlite3.connect(self.current)) as db, db:
                        db.execute("UPDATE fixed_page_edition SET recipeJson=json_set(recipeJson,"
                                   "'$.reviewedArtifact.requiredRenderer',?) WHERE id='one'", (renderer,))
                self.assertEqual(gate.ready_editions(self.current), {"two"})
                self.assertEqual(self.run_gate()[0], 1)
                self.assertEqual(self.run_gate("--allow-regression", "one")[0], 0)

    def test_a_previous_release_without_requirements_does_not_warn(self):
        self.execute(self.previous, "UPDATE fixed_page_edition SET recipeJson="
                                    "json_remove(recipeJson,'$.reviewedArtifact.requiredRenderer')")
        self.set_required(self.current, "one", "0.9.0")
        self.assertEqual(gate.ready_editions(self.previous), set())
        self.assertEqual(gate.evaluate([self.previous], self.current, set())["rendererRaised"], [])

    def test_previous_release_without_fixed_pages_passes(self):
        self.execute(self.previous, "DROP TABLE fixed_page_page", "DROP TABLE fixed_page_dependency",
                     "DROP TABLE fixed_page_edition")
        self.assertEqual(gate.ready_editions(self.previous), set())
        self.assertEqual(self.run_gate()[0], 0)

    def test_current_release_without_fixed_pages_fails(self):
        self.execute(self.current, "DROP TABLE fixed_page_page", "DROP TABLE fixed_page_dependency",
                     "DROP TABLE fixed_page_edition")
        self.assertEqual(self.run_gate()[0], 1)

    def test_invalid_inputs_fail(self):
        for value in (",", "one,,two", "one,one"):
            with self.subTest(value=value):
                self.assertEqual(self.run_gate("--allow-regression", value)[0], 2)
        self.current.unlink()
        self.assertEqual(self.run_gate()[0], 2)
        self.current.write_bytes(b"not a database")
        self.assertEqual(self.run_gate()[0], 2)
        self.current.unlink()
        self.execute(self.current, "CREATE TABLE fixed_page_edition(id TEXT)")
        self.assertEqual(self.run_gate()[0], 2)

    def test_cli_exit_status_and_report(self):
        self.execute(self.current, "UPDATE book SET contentHash=99 WHERE id=2")
        report = self.base / "out/gate.json"
        result = subprocess.run([sys.executable, str(Path(gate.__file__)), "--previous-db", str(self.previous),
                                 "--db", str(self.current), "--report", str(report)], capture_output=True, text=True)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        verdict = json.loads(report.read_text(encoding="utf-8"))
        self.assertEqual(verdict["unapproved"], ["two"])
        self.assertEqual(verdict["previousReady"], ["one", "two"])


if __name__ == "__main__":
    unittest.main()
