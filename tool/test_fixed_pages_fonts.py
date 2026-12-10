"""Font files an edition ships inside the library (fixed_page_font)."""
import hashlib
import json
import sqlite3
import subprocess
import sys
import unittest

import fixed_pages as fp
import test_fixed_pages as fixtures

REGULAR = b"\x00\x01\x00\x00regular-font-bytes"
BOLD = b"\x00\x01\x00\x00bold-font-bytes"


def sha(data):
    return hashlib.sha256(data).hexdigest()


class FontTest(unittest.TestCase):
    def setUp(self):
        self.fixture = fixtures.FixedPagesTest()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.db = self.fixture.db
        self.spec = self.fixture.spec
        self.spec["recipe"]["fonts"] = {"Mekorot-Medium.ttf": sha(REGULAR), "Mekorot-Bold.ttf": sha(BOLD)}
        self.spec["embedFonts"] = [{"file": "Mekorot-Medium.ttf", "bold": "Mekorot-Bold.ttf"},
                                   {"file": "Mekorot-Bold.ttf"}]
        self.fonts = self.fixture.base / "fonts"
        self.fonts.mkdir()
        (self.fonts / "Mekorot-Medium.ttf").write_bytes(REGULAR)
        (self.fonts / "Mekorot-Bold.ttf").write_bytes(BOLD)
        self.fixture.artifact()

    def rows(self):
        return self.db.execute("SELECT editionId,name,sha256,boldName,data FROM fixed_page_font ORDER BY name").fetchall()

    def test_declared_fonts_are_stored_with_their_pinned_hash_and_bold_face(self):
        self.assertFalse(self.fixture.sync()[0]["needsBuild"])
        self.assertEqual(self.rows(), [
            ("rambam-teshuva", "Mekorot-Bold", sha(BOLD), None, BOLD),
            ("rambam-teshuva", "Mekorot-Medium", sha(REGULAR), "Mekorot-Bold", REGULAR),
        ])

    def test_an_unchanged_font_is_not_read_or_written_again(self):
        self.fixture.sync()
        changes = self.db.total_changes
        for path in self.fonts.iterdir():
            path.unlink()
        self.fixture.sync()
        self.assertEqual(self.db.total_changes, changes)

    def test_a_file_that_does_not_match_its_pin_is_rejected(self):
        self.fixture.sync()
        before = self.rows()
        self.spec["recipe"]["fonts"]["Mekorot-Medium.ttf"] = sha(b"other")
        self.fixture.artifact()
        with self.assertRaisesRegex(ValueError, "does not match its recipe pin"):
            self.fixture.sync()
        self.assertEqual(self.rows(), before)

    def test_a_missing_file_is_an_error(self):
        (self.fonts / "Mekorot-Bold.ttf").unlink()
        with self.assertRaisesRegex(ValueError, "missing"):
            self.fixture.sync()
        self.assertEqual(self.rows(), [])

    def test_declarations_must_be_pinned_and_complete(self):
        for bad in ([{"file": "Unpinned.ttf"}],
                    [{"file": "Mekorot-Medium.ttf", "bold": "Mekorot-Bold.ttf"}],
                    [{"file": "../Mekorot-Bold.ttf"}],
                    [{"file": "Mekorot-Bold.ttf", "bold": "Mekorot-Bold.ttf"}],
                    [{"file": "Mekorot-Bold.ttf", "weight": 700}],
                    {"file": "Mekorot-Bold.ttf"}):
            with self.subTest(embedFonts=bad):
                self.spec["embedFonts"] = bad
                with self.assertRaises(ValueError):
                    fp.declared_fonts(self.spec)

    def test_fonts_do_not_change_the_layout_input(self):
        state = self.fixture.state()
        self.spec.pop("embedFonts")
        self.assertEqual(self.fixture.state(), state)

    def test_withdrawn_fonts_and_retired_editions_lose_their_rows(self):
        self.fixture.sync()
        self.spec["embedFonts"] = [{"file": "Mekorot-Bold.ttf"}]
        self.fixture.sync()
        self.assertEqual([r[1] for r in self.rows()], ["Mekorot-Bold"])
        self.fixture.sync({"editions": []})
        self.assertEqual(self.rows(), [])

    def test_an_edition_without_fonts_stores_none(self):
        self.spec.pop("embedFonts")
        self.assertFalse(self.fixture.sync()[0]["needsBuild"])
        self.assertEqual(self.rows(), [])

    def test_cli_reads_fonts_from_the_font_directory(self):
        other = self.fixture.base / "elsewhere"
        self.fonts.rename(other)
        registry = self.fixture.base / "editions.json"
        registry.write_text(json.dumps({"editions": [self.spec]}), encoding="utf-8")
        self.db.commit()
        args = [sys.executable, fp.__file__, "--db", str(self.fixture.path), "--registry", str(registry),
                "--report", str(self.fixture.base / "report.json")]
        self.assertNotEqual(subprocess.run(args, capture_output=True).returncode, 0)
        result = subprocess.run(args + ["--font-dir", str(other)], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(self.rows()), 2)

    def test_font_rows_have_no_edition_foreign_key(self):
        # A delta replaces the table whole, before or after the edition rows it names.
        self.assertEqual(self.db.execute("PRAGMA foreign_key_list(fixed_page_font)").fetchall(), [])


if __name__ == "__main__":
    unittest.main()
