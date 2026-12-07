"""Exercise the release helper against immutable release tags and fresh databases."""
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / ".github/scripts/sync_release_fixed_pages.sh"


class FixedPageReleaseTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        for name in ("tool", "fixed-pages", "build", "runner-temp"):
            (self.root / name).mkdir()
        shutil.copy(ROOT / "tool/fixed_pages.py", self.root / "tool")
        shutil.copy(ROOT / "fixed-page-schema.json", self.root)
        self.registry = self.root / "fixed-pages/editions.json"
        self.db_path = self.root / "build/seforim.db"
        with sqlite3.connect(self.db_path) as db:
            db.executescript("""
                CREATE TABLE schema_meta(key TEXT PRIMARY KEY, value TEXT);
                INSERT INTO schema_meta VALUES ('db_schema_version','8');
                CREATE TABLE book(id INTEGER PRIMARY KEY,title TEXT,contentHash INTEGER);
                CREATE TABLE line(id INTEGER PRIMARY KEY,bookId INTEGER,lineIndex INTEGER,content TEXT);
            """)
        self.spec = {"id": "edition", "title": "מהדורה", "books": [102],
                     "recipe": {"generator": "g1", "rules": {"rev": 1}, "renderer": "r1", "fonts": {"f": "1"}}}
        self.git("init", "--quiet")
        self.git("config", "user.name", "Fixed page fixture")
        self.git("config", "user.email", "fixture@example.invalid")
        self.git("commit", "--allow-empty", "-qm", "Before fixed pages")
        self.git("tag", "v1-before")
        self.write_registry([self.spec])
        self.git("add", "fixed-pages/editions.json")
        self.git("commit", "-qm", "Register an edition")
        self.git("tag", "v2-edition")

    def git(self, *args):
        subprocess.run(["git", *args], cwd=self.root, check=True, capture_output=True)

    def write_registry(self, editions):
        self.registry.write_text(json.dumps({"editions": editions}), encoding="utf-8")

    def release(self, tag):
        result = subprocess.run(["bash", str(SCRIPT), tag], cwd=self.root,
                                env={**os.environ, "RUNNER_TEMP": str(self.root / "runner-temp")},
                                text=True, capture_output=True)
        self.assertEqual(list((self.root / "runner-temp").iterdir()), [])
        return result

    def test_missing_source_depends_on_previous_release_not_working_tree(self):
        result = self.release("v2-edition")
        self.assertEqual(result.returncode, 0, result.stderr)
        plan = json.loads((self.root / "build/fixed-page-build-plan.json").read_text())
        self.assertEqual(plan[0]["missingBooks"], [102])
        self.assertTrue(plan[0]["needsBuild"])
        # A first release or a known tag predating the registry cannot vouch for this ID.
        for tag in ("", "v1-before"):
            with self.subTest(tag=tag):
                with sqlite3.connect(self.db_path) as db:
                    db.execute("DELETE FROM fixed_page_edition")
                self.assertNotEqual(self.release(tag).returncode, 0)

    def test_unavailable_tag_fails_even_with_empty_registry(self):
        self.write_registry([])
        self.assertNotEqual(self.release("v99-unavailable").returncode, 0)
        self.assertEqual(self.release("v1-before").returncode, 0)

    def test_historical_payload_requires_a_readable_pre8_stamp(self):
        (self.root / "tool/fixed_pages.py").unlink()
        self.assertNotEqual(self.release("").returncode, 0)
        with sqlite3.connect(self.db_path) as db:
            db.execute("UPDATE schema_meta SET value='7'")
        self.assertEqual(self.release("").returncode, 0)
        self.db_path.unlink()
        self.assertNotEqual(self.release("").returncode, 0)
        self.assertFalse(self.db_path.exists())


if __name__ == "__main__":
    unittest.main()
