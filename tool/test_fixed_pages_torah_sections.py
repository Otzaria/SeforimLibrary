"""Contract 4: a whole-Torah book is signed, for each edition, only for that edition's book of the Torah."""
import copy
import json
import sqlite3
import unittest

import fixed_pages as fp
import mikraot_gedolot as mg
import private_fixed_page_engine as bridge
import test_fixed_pages_engine_lock as engine_lock

CHIZKUNI = 3698
GENESIS_ID, EXODUS_ID = "mikra-genesis-complete", "mikra-exodus-complete"
BERESHIT, SHEMOT, VAYIKRA = fp.TORAH_SECTIONS[:3]
TITLE = "חזקוני"
ENGINE = "e" * 40
# lineIndex: heRef. A credit row and an introduction without a book, then each book after its own heading.
LINES = [
    (0, None, "<h1>title</h1>"),
    (1, None, "credit row"),
    (2, f"{TITLE}, הקדמה,  א", "introduction"),
    (3, None, "<h2>genesis</h2>"),
    (4, f"{TITLE}, {BERESHIT},  א, א, א", "genesis comment"),
    (5, f"{TITLE}, {BERESHIT},  נ, כו, ב", "genesis last comment"),
    (6, None, "<h2>exodus</h2>"),
    (7, f"{TITLE}, {SHEMOT},  א, א, א", "exodus comment"),
    (8, f"{TITLE}, {SHEMOT},  טו, טז, א", "exodus later comment"),
    (9, f"{TITLE}, {VAYIKRA},  כז, לד, א", "leviticus comment"),
]


def spec(edition, section=None, contract=4, books=(1, CHIZKUNI)):
    recipe = {"contract": contract, "generator": ENGINE, "rules": {"rev": 1}, "renderer": "0.2.0+" + ENGINE,
              "fonts": {"Font.ttf": "0" * 64}}
    if section is not None:
        recipe["torahSections"] = {str(CHIZKUNI): section}
    return {"id": edition, "title": edition, "books": list(books), "recipe": recipe}


class SectionRuleTest(unittest.TestCase):
    def test_only_numeric_lines_of_another_book_of_the_torah_are_left_out(self):
        cases = [
            (f"{TITLE}, {SHEMOT},  א, א, א", SHEMOT, True),
            (f"{TITLE}, {SHEMOT},  א, א, א", BERESHIT, False),
            (f"{TITLE}, {SHEMOT}, קכג, טו", BERESHIT, False),
            (f"{TITLE},{SHEMOT},א,ב", BERESHIT, False),
            # Introductions, headings and other references are part of every section.
            (None, BERESHIT, True),
            (f"{TITLE}, הקדמה,  א", SHEMOT, True),
            (f"{TITLE}, {SHEMOT}, הקדמה", BERESHIT, True),
            (f"{TITLE}, {SHEMOT}, הקדמה, א", BERESHIT, True),
            (f"{TITLE}, {SHEMOT}, א, הקדמה", BERESHIT, True),
            (f"{TITLE}, {SHEMOT}, א", BERESHIT, True),
            (f"{TITLE}, {SHEMOT}, 1, 2", BERESHIT, True),
            (f"{TITLE}, אחר, א, א", BERESHIT, True),
            (f"other, {SHEMOT}, א, א", BERESHIT, True),
            (f"{TITLE}", BERESHIT, True),
            ("", BERESHIT, True),
        ]
        for reference, section, expected in cases:
            with self.subTest(reference=reference, section=section):
                self.assertIs(expected, fp.in_torah_section(TITLE, reference, section))


class SectionFingerprintTest(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.executescript("""
            CREATE TABLE book(id INTEGER PRIMARY KEY, title TEXT NOT NULL, contentHash INTEGER);
            CREATE TABLE line(id INTEGER PRIMARY KEY, bookId INTEGER NOT NULL, lineIndex INTEGER NOT NULL,
                              heRef TEXT, content TEXT NOT NULL);
        """)
        self.db.executemany("INSERT INTO book VALUES (?,?,?)", [(1, "main", 1), (CHIZKUNI, TITLE, 2)])
        self.db.execute("INSERT INTO line VALUES (1, 1, 0, 'main, א, א', 'verse')")
        self.db.executemany("INSERT INTO line VALUES (?,?,?,?,?)",
                            [(100 + index, CHIZKUNI, index, ref, text) for index, ref, text in LINES])
        self.genesis, self.exodus = spec(GENESIS_ID, BERESHIT), spec(EXODUS_ID, SHEMOT)

    def states(self):
        return [fp.input_state(self.db, value, {})[0] for value in (self.genesis, self.exodus)]

    def assert_change(self, statement, genesis, exodus):
        before = self.states()
        self.db.execute("SAVEPOINT change")
        self.db.execute(statement)
        after = self.states()
        self.db.execute("ROLLBACK TO change")
        self.db.execute("RELEASE change")
        self.assertEqual([genesis, exodus], [a != b for a, b in zip(before, after)])

    def test_an_edit_in_another_book_of_the_torah_keeps_the_input_hash(self):
        self.assert_change("UPDATE line SET content='typo fixed' WHERE id=104", genesis=True, exodus=False)
        self.assert_change("UPDATE line SET content='typo fixed' WHERE id=107", genesis=False, exodus=True)
        self.assert_change("UPDATE line SET content='typo fixed' WHERE id=109", genesis=False, exodus=False)
        self.assert_change(f"UPDATE line SET heRef='{TITLE}, {BERESHIT},  נ, כו, ג' WHERE id=105",
                           genesis=True, exodus=False)

    def test_an_edit_in_its_own_book_of_the_torah_changes_the_input_hash(self):
        self.assert_change("UPDATE line SET content='changed' WHERE id=108", genesis=False, exodus=True)
        self.assert_change(f"UPDATE line SET heRef='{TITLE}, {SHEMOT},  טו, טז, ב' WHERE id=108",
                           genesis=False, exodus=True)
        self.assert_change("DELETE FROM line WHERE id=108", genesis=False, exodus=True)

    def test_lines_without_a_book_of_the_torah_belong_to_every_edition(self):
        for line in (100, 101, 102, 103, 106):
            with self.subTest(line=line):
                self.assert_change(f"UPDATE line SET content='changed' WHERE id={line}", genesis=True, exodus=True)
        # A line that loses its reference, or is moved to an introduction, joins every section.
        self.assert_change("UPDATE line SET heRef=NULL WHERE id=104", genesis=True, exodus=True)
        self.assert_change(f"UPDATE line SET heRef='{TITLE}, {SHEMOT}, הקדמה' WHERE id=104", genesis=True, exodus=True)
        self.assert_change(f"UPDATE line SET heRef='{TITLE}, {SHEMOT},  א, א, א' WHERE id=104",
                           genesis=True, exodus=True)

    def test_line_numbers_stay_signed(self):
        # The artifact cites lines by lineIndex: a line added before a section renumbers that section.
        self.db.execute("UPDATE line SET lineIndex=lineIndex+1 WHERE bookId=? AND lineIndex>=6", (CHIZKUNI,))
        self.assert_change(f"INSERT INTO line VALUES (200, {CHIZKUNI}, 6, '{TITLE}, {BERESHIT},  נ, כו, ג', 'new')",
                           genesis=True, exodus=False)
        before = self.states()
        self.db.execute("UPDATE line SET lineIndex=lineIndex-1 WHERE bookId=? AND lineIndex>=7", (CHIZKUNI,))
        self.assertNotEqual(before[1], self.states()[1])

    def test_the_book_identity_and_section_are_signed(self):
        self.assert_change(f"UPDATE book SET title='other' WHERE id={CHIZKUNI}", genesis=True, exodus=True)
        self.assert_change(f"UPDATE book SET contentHash=99 WHERE id={CHIZKUNI}", genesis=False, exodus=False)
        self.assertNotEqual(fp.consumed_fingerprint(self.db, CHIZKUNI),
                            fp.consumed_fingerprint(self.db, CHIZKUNI, scope=BERESHIT))
        self.assertNotEqual(fp.consumed_fingerprint(self.db, CHIZKUNI, scope=BERESHIT),
                            fp.consumed_fingerprint(self.db, CHIZKUNI, scope=SHEMOT))
        self.assertEqual({0, 1, 2, 3, 4, 5, 6}, fp.scope_lines(self.db, CHIZKUNI, BERESHIT))
        self.assertEqual({0, 1, 2, 3, 6, 7, 8}, fp.scope_lines(self.db, CHIZKUNI, SHEMOT))

    def test_contract_4_has_its_own_signature(self):
        contract3 = spec(GENESIS_ID, contract=3)
        whole = spec(GENESIS_ID)
        states = {fp.input_state(self.db, value, {})[0] for value in (contract3, whole, self.genesis)}
        self.assertEqual(3, len(states))
        # A shared cache must not mix the contracts or the sections of one book.
        cache = {}
        self.assertEqual([fp.input_state(self.db, value, {})[0] for value in (contract3, whole, self.genesis, self.exodus)],
                         [fp.input_state(self.db, value, cache)[0] for value in (contract3, whole, self.genesis, self.exodus)])

    def test_invalid_sections_are_rejected(self):
        bad = [
            {**spec(GENESIS_ID, BERESHIT, contract=3)},
            spec(GENESIS_ID, "other"),
            spec(GENESIS_ID, BERESHIT, books=(1,)),
        ]
        empty = spec(GENESIS_ID)
        empty["recipe"]["torahSections"] = {}
        listed = spec(GENESIS_ID)
        listed["recipe"]["torahSections"] = [BERESHIT]
        numeric = spec(GENESIS_ID)
        numeric["recipe"]["torahSections"] = {CHIZKUNI: BERESHIT}
        for value in [*bad, empty, listed]:
            with self.subTest(recipe=value["recipe"]):
                with self.assertRaises(ValueError):
                    fp.validate_recipe(value)
        with self.assertRaises((ValueError, TypeError)):
            fp.validate_recipe(numeric)
        self.assertEqual({CHIZKUNI: BERESHIT}, fp.recipe_torah_sections(self.genesis))
        self.assertEqual({}, fp.recipe_torah_sections(spec(GENESIS_ID, contract=3)))

    def test_conversion_refuses_lines_outside_the_signed_section(self):
        coverage = {(TITLE, 7): {"bookId": CHIZKUNI, "title": TITLE, "firstLine": 7, "lastLine": 8},
                    (TITLE, 2): {"bookId": CHIZKUNI, "title": TITLE, "firstLine": 2, "lastLine": 2},
                    ("main", 0): {"bookId": 1, "title": "main", "firstLine": 0, "lastLine": 0}}
        mg.check_signed_lines(self.db, self.exodus, coverage)
        mg.check_signed_lines(self.db, spec(EXODUS_ID, contract=3), {
            **coverage, (TITLE, 4): {"bookId": CHIZKUNI, "title": TITLE, "firstLine": 4, "lastLine": 4}})
        for first, last in ((4, 4), (8, 9)):
            with self.subTest(lines=(first, last)):
                outside = {**coverage, (TITLE, first): {"bookId": CHIZKUNI, "title": TITLE,
                                                        "firstLine": first, "lastLine": last}}
                with self.assertRaisesRegex(ValueError, "outside its signed part"):
                    mg.check_signed_lines(self.db, self.exodus, outside)


class TorahEditionsTest(unittest.TestCase):
    def setUp(self):
        registry = json.loads((mg.ROOT / "fixed-pages/editions.json").read_text(encoding="utf-8"))
        self.specs = {k: v for k, v in fp.registry_editions(registry).items() if k.startswith("mikra-")}

    def test_every_edition_signs_its_own_book_for_the_whole_torah_books(self):
        self.assertEqual(set(mg.TORAH_EDITIONS), set(self.specs))
        for edition, section in mg.TORAH_EDITIONS.items():
            value = self.specs[edition]
            with self.subTest(edition=edition):
                self.assertTrue(set(mg.WHOLE_TORAH_BOOKS) <= set(value["books"]))
                self.assertEqual({str(book): section for book in mg.WHOLE_TORAH_BOOKS}, mg.torah_sections(value))

    def test_a_rebuilt_edition_moves_to_contract_4(self):
        for edition, value in self.specs.items():
            with self.subTest(edition=edition):
                built = bridge.build_spec(value, ENGINE)
                self.assertIn(value["recipe"]["contract"], (3, 4))
                self.assertEqual(4, built["recipe"]["contract"])
                self.assertEqual(mg.torah_sections(value), built["recipe"]["torahSections"])
                self.assertEqual({**bridge.build_recipe(value["recipe"], ENGINE), "contract": 4,
                                  "torahSections": mg.torah_sections(value),
                                  "chapters": mg.haftarah_chapters(value)}, built["recipe"])
                fp.validate_recipe(built)
                self.assertEqual(built, bridge.build_spec(built, ENGINE))
                self.assertEqual({k: v for k, v in value.items() if k != "recipe"},
                                 {k: v for k, v in built.items() if k != "recipe"})

    def test_explicit_rebuild_migrates_the_contract_with_the_same_engine(self):
        value = copy.deepcopy(self.specs[GENESIS_ID])
        value["recipe"]["contract"] = 3
        value["recipe"].pop("torahSections", None)
        registry = {"editions": [value]}
        engine = {"sha": value["recipe"]["generator"], "ref": "engine-r031-v2"}
        plan = [{"editionId": GENESIS_ID, "needsBuild": False}]
        self.assertEqual({}, bridge.build_editions(registry, plan, engine, []))
        builds = bridge.build_editions(registry, plan, engine, [GENESIS_ID])
        self.assertEqual({GENESIS_ID}, set(builds))
        self.assertEqual(4, builds[GENESIS_ID]["recipe"]["contract"])
        self.assertEqual({}, bridge.build_editions({"editions": list(builds.values())}, plan, engine, [GENESIS_ID]))

    def test_other_editions_and_contracts_are_only_rebased(self):
        value = next(iter(self.specs.values()))
        for other in ({**value, "id": "other-edition"}, {**value, "books": [1, 2]},
                      {**value, "recipe": {**value["recipe"], "contract": 2}}):
            with self.subTest(edition=other["id"], books=other["books"], contract=other["recipe"]["contract"]):
                self.assertEqual(bridge.build_recipe(other["recipe"], ENGINE),
                                 bridge.build_spec(copy.deepcopy(other), ENGINE)["recipe"])


class SectionedBuildTest(unittest.TestCase):
    def test_migration_import_adoption_and_other_section_edits(self):
        case = engine_lock.MovedLockBuildTest()
        case.setUp()
        self.addCleanup(case.doCleanups)
        db = case.fixture.db
        db.execute("INSERT INTO book VALUES (?,?,?)", (CHIZKUNI, TITLE, 44))
        db.executemany("INSERT INTO line VALUES (?,?,?,?,?)", [
            (4001, CHIZKUNI, 0, f"{TITLE}, {BERESHIT}, א, א, א", "genesis comment"),
            (4002, CHIZKUNI, 1, f"{TITLE}, {SHEMOT}, א, א, א", "exodus comment")])
        db.commit()
        baseline = json.loads(case.case.baseline.read_text("utf-8"))
        baseline["books"]["Genesis"]["books"].append(CHIZKUNI)
        baseline["sourceFingerprints"] = mg.source_fingerprints(db, [101, 102, CHIZKUNI])
        mg.write_json(case.case.baseline, baseline)
        prepared_path = case.case.book / "source-input.json"
        prepared = json.loads(prepared_path.read_text("utf-8"))
        prepared["streams"].append({"title": TITLE, "bookId": CHIZKUNI, "segments": [{
            "lineIndex": 0, "coverage": {"bookId": CHIZKUNI, "title": TITLE, "firstLine": 0, "lastLine": 0,
                "contentSha256": fp.digest(fp.canonical([[0, "genesis comment"]]))}}]})
        mg.write_json(prepared_path, prepared)
        baseline["books"]["Genesis"]["inputSha256"] = mg.file_sha256(prepared_path)
        mg.write_json(case.case.baseline, baseline)

        case.test_changed_source_is_built_by_the_locked_engine_and_adopted_with_its_recipe()
        root = case.fixture.base / "repo/fixed-pages"
        spec = fp.registry_editions(root / "editions.json")[GENESIS_ID]
        self.assertEqual(4, spec["recipe"]["contract"])
        self.assertEqual({str(CHIZKUNI): BERESHIT}, spec["recipe"]["torahSections"])
        state = fp.input_state(db, spec, {})[0]
        pages = db.execute("SELECT payload FROM fixed_page_page").fetchall()
        db.execute("UPDATE line SET content='exodus correction' WHERE id=4002")
        db.execute("UPDATE book SET contentHash=45 WHERE id=?", (CHIZKUNI,))
        db.commit()
        self.assertEqual(state, fp.input_state(db, spec, {})[0])
        report = fp.sync(db, root / "editions.json", root, release_dir=case.fixture.base / "bundle")
        db.commit()
        self.assertFalse(report[0]["needsBuild"])
        self.assertEqual(pages, db.execute("SELECT payload FROM fixed_page_page").fetchall())
        self.assertEqual("45", db.execute("SELECT contentHash FROM fixed_page_dependency WHERE bookId=?",
                                           (CHIZKUNI,)).fetchone()[0])
        db.execute("UPDATE line SET content='genesis correction' WHERE id=4001")
        db.commit()
        self.assertNotEqual(state, fp.input_state(db, spec, {})[0])
        self.assertTrue(fp.sync(db, root / "editions.json", root)[0]["needsBuild"])


if __name__ == "__main__":
    unittest.main()
