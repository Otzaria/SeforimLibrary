"""Contract 4: a book of the Prophets is signed only for the chapters that an edition's haftarot read."""
import json
import sqlite3
import unittest

import fixed_pages as fp
import mikraot_gedolot as mg
import private_fixed_page_engine as bridge

ISAIAH, TITLE = 12, "ישעיהו"
ENGINE = "e" * 40
# lineIndex: heRef. A title, then each chapter after its own heading.
LINES = [
    (0, None, "<h1>title</h1>"),
    (1, None, "<h2>1</h2>"),
    (2, f"{TITLE}, א, א", "first chapter"),
    (3, None, "<h2>15</h2>"),
    (4, f"{TITLE}, טו, א", "fifteenth chapter"),
    (5, f"{TITLE}, טו, ב", "fifteenth chapter, second verse"),
    (6, None, "<h2>40</h2>"),
    (7, f"{TITLE}, מ, כז", "fortieth chapter"),
]


def spec(chapters=None, contract=4, books=(1, ISAIAH), **recipe):
    recipe = {"contract": contract, "generator": ENGINE, "rules": {"rev": 1}, "renderer": "0.2.0+" + ENGINE,
              "fonts": {"Font.ttf": "0" * 64}, **recipe}
    if chapters is not None:
        recipe["chapters"] = chapters
    return {"id": "mikra-genesis-complete", "title": "t", "books": list(books), "recipe": recipe}


class ChapterRuleTest(unittest.TestCase):
    def test_only_numeric_lines_of_another_chapter_are_left_out(self):
        for reference, expected in [
            (f"{TITLE}, טו, א", True), (f"{TITLE}, יה, א", True), (f"{TITLE},  קטו,  א", False),
            (f"{TITLE}, א, טו", False), (f"{TITLE}, יד, א, ב", False),
            (None, True), ("", True), (TITLE, True), (f"{TITLE}, יד", True), (f"{TITLE}, 14, 1", True),
            (f"{TITLE}, הקדמה, א", True), (f"{TITLE}, יד, הקדמה", True), ("other, יד, א", True),
        ]:
            with self.subTest(reference=reference):
                self.assertIs(expected, fp.in_chapters(TITLE, reference, (15,)))


class ChapterFingerprintTest(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.executescript("""
            CREATE TABLE book(id INTEGER PRIMARY KEY, title TEXT NOT NULL, contentHash INTEGER);
            CREATE TABLE line(id INTEGER PRIMARY KEY, bookId INTEGER NOT NULL, lineIndex INTEGER NOT NULL,
                              heRef TEXT, content TEXT NOT NULL);
        """)
        self.db.executemany("INSERT INTO book VALUES (?,?,?)", [(1, "main", 1), (ISAIAH, TITLE, 2)])
        self.db.execute("INSERT INTO line VALUES (1, 1, 0, 'main, א, א', 'verse')")
        self.db.executemany("INSERT INTO line VALUES (?,?,?,?,?)",
                            [(100 + index, ISAIAH, index, ref, text) for index, ref, text in LINES])

    def state(self, value):
        return fp.input_state(self.db, value, {})[0]

    def assert_change(self, statement, expected):
        value = spec({str(ISAIAH): [15]})
        before = self.state(value)
        self.db.execute("SAVEPOINT change")
        self.db.execute(statement)
        after = self.state(value)
        self.db.execute("ROLLBACK TO change")
        self.db.execute("RELEASE change")
        self.assertIs(expected, before != after)

    def test_only_an_edit_that_the_haftarot_can_read_changes_the_input_hash(self):
        for line, expected in ((102, False), (107, False), (104, True), (105, True), (100, True), (106, True)):
            with self.subTest(line=line):
                self.assert_change(f"UPDATE line SET content='vowels added' WHERE id={line}", expected)
        # A line that enters or leaves the signed chapter, or whose number moves, is a change.
        self.assert_change(f"UPDATE line SET heRef='{TITLE}, טו, ג' WHERE id=107", True)
        self.assert_change(f"UPDATE line SET heRef='{TITLE}, טז, א' WHERE id=105", True)
        self.assert_change("UPDATE line SET lineIndex=lineIndex+1 WHERE bookId=12 AND lineIndex>=2", True)
        self.assert_change("DELETE FROM line WHERE id=107", False)

    def test_each_scope_has_its_own_signature_in_a_shared_cache(self):
        values = [spec(contract=3), spec(), spec({str(ISAIAH): [15]}), spec({str(ISAIAH): [1, 15]})]
        cache = {}
        states = [fp.input_state(self.db, value, cache)[0] for value in values]
        self.assertEqual(4, len(set(states)))
        self.assertEqual([self.state(value) for value in values], states)

    def test_invalid_chapters_are_rejected(self):
        book = str(ISAIAH)
        for value in (spec({book: [1]}, contract=3), spec({}), spec([book]), spec({book: []}), spec({book: 1}),
                      spec({book: [2, 1]}), spec({book: [1, 1]}), spec({book: [0]}), spec({book: [True]}),
                      spec({book: ["1"]}), spec({book: [1]}, books=(1,)),
                      spec({book: [1]}, torahSections={book: fp.TORAH_SECTIONS[0]})):
            with self.subTest(recipe=value["recipe"]):
                with self.assertRaises(ValueError):
                    fp.validate_recipe(value)
        self.assertEqual({ISAIAH: (1, 15)}, fp.recipe_scopes(spec({book: [1, 15]})))

    def test_conversion_refuses_a_verse_outside_the_signed_chapters(self):
        def coverage(line):
            return {(TITLE, line): {"bookId": ISAIAH, "title": TITLE, "firstLine": line, "lastLine": line}}
        value = spec({str(ISAIAH): [15]})
        mg.check_signed_lines(self.db, value, coverage(5))
        mg.check_signed_lines(self.db, spec(contract=3), coverage(7))
        with self.assertRaisesRegex(ValueError, "outside its signed part"):
            mg.check_signed_lines(self.db, value, coverage(7))


class HaftarahEditionsTest(unittest.TestCase):
    def test_every_edition_declares_the_prophets_its_haftarot_read(self):
        registry = json.loads((mg.ROOT / "fixed-pages/editions.json").read_text(encoding="utf-8"))
        specs = {k: v for k, v in fp.registry_editions(registry).items() if k.startswith("mikra-")}
        self.assertEqual(set(mg.HAFTARAH_CHAPTERS), set(specs))
        for edition, value in specs.items():
            with self.subTest(edition=edition):
                self.assertEqual({str(k): v for k, v in mg.HAFTARAH_CHAPTERS[edition].items()},
                                 mg.haftarah_chapters(value))
                built = bridge.build_spec(value, ENGINE)
                self.assertEqual(mg.haftarah_chapters(value), built["recipe"]["chapters"])
                fp.validate_recipe(built)


if __name__ == "__main__":
    unittest.main()
