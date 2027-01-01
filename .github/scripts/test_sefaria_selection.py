#!/usr/bin/env python3
"""scripts/sefaria_selection.py: what enters, what stays out, and when the build must stop."""
import contextlib
import hashlib
import io
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import unittest

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "scripts"))
sys.path.insert(0, str(Path(__file__).parent))
import sefaria_selection as sel  # noqa: E402
import test_build_provenance  # noqa: E402

COMMENT = "# הסבר\n"
KOTLIN = REPO / "generator/sefariasqlite/src/jvmMain/kotlin/io/github/kdroidfilter/seforimlibrary/sefariasqlite"


class Fixture(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.export = self.root / "export"
        self.lists = self.root / "lists"
        self.lists.mkdir()
        self.otzaria = frozenset()
        for name in sel.LIST_FILES:
            self.list(name)
        self.book("Old", "ישן", {"Ed A": ["א", "ב"]})
        self.register("Old")

    def list(self, name, *lines):
        if name == sel.REGISTRY:
            registry = {"Seed": sel.RegisteredBook("Seed", "זרע", "2026-12-01", {})}
            (self.lists / name).write_text(sel.render_registry(registry), encoding="utf-8")
            return
        if not lines and name not in sel.MAY_BE_EMPTY:
            lines = {sel.PREFERRED: ("ספר מוצהר | Declared.json",)}.get(name, ("ערך אחר",))
        (self.lists / name).write_text(COMMENT + "\n".join(lines) + "\n", encoding="utf-8")

    def book(self, en, he, editions, authors=(), categories=("הלכה",), series=None, versions=None, languages=None):
        """editions: versionTitle -> text; versions: only named in merged.json."""
        schema = {"heCategories": list(categories), "schema": {"title": en, "heTitle": he},
                  "authors": [{"slug": slug, "he": name, "en": slug} for slug, name in authors]}
        if series:
            schema["collective_title"] = {"he": series, "en": series}
        folder = self.export / "json" / en
        (self.export / "schemas").mkdir(parents=True, exist_ok=True)
        folder.mkdir(parents=True, exist_ok=True)
        for old in folder.iterdir():
            old.unlink()
        self.write(self.export / "schemas" / (en.replace(" ", "_") + ".json"), schema)
        text = None
        for number, (title, value) in enumerate(editions.items()):
            text = sel.merge_texts(text, value)
            self.write(folder / f"{title}.json", {
                "versionTitle": title, "versionSource": "src", "text": value, "priority": 10 - number,
                "actualLanguage": (languages or {}).get(title, "he")})
        names = [*editions, *(versions or ())]
        self.write(folder / "merged.json", {"title": en, "heTitle": he, "text": text or ["טקסט"],
                                            "versions": [[name, "src"] for name in names]})

    def remove(self, en):
        for file in (self.export / "json" / en).iterdir():
            file.unlink()
        (self.export / "json" / en).rmdir()
        (self.export / "schemas" / (en.replace(" ", "_") + ".json")).unlink()

    @staticmethod
    def write(path, value):
        path.write_text(json.dumps(value, ensure_ascii=False), encoding="utf-8")

    def register(self, *titles):
        """What a build that had approved these books would have recorded."""
        export = sel.Export(self.export)
        registry = {}
        for book in export.books:
            if book.en in titles:
                registry[book.en] = sel.RegisteredBook(book.en, book.he, "", {
                    e.title: sel.RegisteredEdition(e.source, str(book.main.index(e.title)), export.fingerprint(book, e))
                    for e in book.editions})
        (self.lists / sel.REGISTRY).write_text(sel.render_registry(registry), encoding="utf-8")

    def decide(self):
        self.data = sel.Export(self.export)
        self.selection = sel.decide(self.data, sel.Lists(self.lists), self.otzaria)
        return {b.en: b for b in self.selection.books}

    def decision(self, en):
        return self.decide()[en].decision

    def edition(self, en, title):
        return next(e.decision for e in self.decide()[en].editions if e.title == title)


class Books(Fixture):
    AUTHOR = (("good", "מחבר טוב"),)

    def test_a_new_book_waits_and_a_registered_one_stays(self):
        self.book("New", "חדש", {"Ed": ["א"]}, self.AUTHOR)
        books = self.decide()
        self.assertEqual((books["New"].decision, books["Old"].decision), ("undecided", "allow"))
        self.assertEqual([e.decision for e in books["New"].editions], ["undecided"])
        self.assertEqual(self.selection.blockers, [])

    def test_an_approved_title_in_either_language(self):
        for line in ("חדש", "new", 'ח"דש'):
            with self.subTest(line=line):
                self.book("New", "חדש", {"Ed": ["א"]})
                self.list(sel.BOOKS_WHITE, line)
                book = self.decide()["New"]
                self.assertEqual((book.decision, book.editions[0].decision), ("allow", "allow"))

    def test_a_trusted_author_by_any_name_and_by_slug(self):
        self.book("New", "חדש", {"Ed": ["א"]}, self.AUTHOR)
        self.write(self.export / "authors.json", [
            {"slug": "good", "titles": [{"lang": "he", "text": "רבי מחבר טוב"}, {"lang": "en", "text": "Good"}]}])
        for line, expected in (("מחבר טוב", "allow"), ("רבי מחבר טוב", "allow"), ("מחבר טוב | good", "allow"),
                               ("מחבר טוב | other", "undecided"), ("מחבר", "undecided")):
            with self.subTest(line=line):
                self.list(sel.AUTHORS_WHITE, line)
                self.assertEqual(self.decision("New"), expected)

    def test_a_trusted_name_shared_by_two_authors_approves_neither(self):
        self.book("One", "אחד", {"Ed": ["א"]}, (("a", "יוסף כהן"),))
        self.book("Two", "שניים", {"Ed": ["ב"]}, (("b", "יוסף כהן"),))
        self.list(sel.AUTHORS_WHITE, "יוסף כהן")
        self.assertEqual((self.decision("One"), self.decision("Two")), ("undecided", "undecided"))
        self.assertTrue(any("לכמה מחברים" in a for a in self.selection.alerts))
        self.list(sel.AUTHORS_WHITE, "יוסף כהן | a")
        self.assertEqual((self.decision("One"), self.decision("Two")), ("allow", "undecided"))

    def test_co_authors(self):
        pair = (("good", "מחבר טוב"), ("bad", "מחבר פסול"))
        self.book("New", "חדש", {"Ed": ["א"]}, pair)
        self.list(sel.AUTHORS_WHITE, "מחבר טוב")
        self.assertEqual(self.decision("New"), "undecided")  # the other is unknown
        self.list(sel.AUTHORS_BLACK, "מחבר פסול")
        self.assertEqual(self.decision("New"), "undecided")  # they contradict
        self.assertIn("סותרים", self.decide()["New"].rule)
        self.list(sel.AUTHORS_WHITE)
        self.assertEqual(self.decision("New"), "reject")  # one rejected author is enough
        self.list(sel.BOOKS_WHITE, "חדש")
        self.assertEqual(self.decision("New"), "allow")  # the book's own line is the most specific

    def test_a_blocked_book_of_a_trusted_author_stays_out(self):
        self.book("New", "חדש", {"Ed": ["א"]}, self.AUTHOR)
        self.list(sel.AUTHORS_WHITE, "מחבר טוב")
        for line in ("חדש", "New", "הלכה/חדש"):
            with self.subTest(line=line):
                self.list(sel.BOOKS_BLACK, line)
                self.assertEqual(self.decision("New"), "reject")

    def test_a_blacklist_line_removes_a_registered_book(self):
        self.list(sel.BOOKS_BLACK, "ישן")
        self.assertEqual(self.decision("Old"), "reject")
        self.assertEqual(self.selection.blockers, [])

    def test_groups(self):
        self.book("New", "חדש", {"Ed": ["א"]}, categories=("הלכה", "סדרה א"), series="סדרה")
        for white, black, expected in (
            (["סדרה | סדרה"], [], "allow"), (["קטגוריה | הלכה"], [], "allow"), (["קטגוריה | הלכה/סדרה א"], [], "allow"),
            (["קטגוריה | הלכה/סדרה"], [], "undecided"), ([], ["קטגוריה | הלכה/סדרה א"], "reject"),
            (["סדרה | סדרה"], ["קטגוריה | הלכה/סדרה א"], "undecided"),
        ):
            with self.subTest(white=white, black=black):
                self.list(sel.GROUPS_WHITE, *white)
                self.list(sel.GROUPS_BLACK, *black)
                self.assertEqual(self.decision("New"), expected)

    def test_a_rule_that_contradicts_a_registered_book_stops_the_build(self):
        self.list(sel.GROUPS_BLACK, "קטגוריה | הלכה")
        self.assertEqual(self.decision("Old"), "reject")
        self.list(sel.GROUPS_WHITE, "קטגוריה | הלכה/משנה")
        self.book("Old", "ישן", {"Ed A": ["א", "ב"]}, categories=("הלכה", "משנה"))
        self.assertEqual(self.decision("Old"), "undecided")
        self.assertTrue(any("כבר בספרייה" in b for b in self.selection.blockers))

    def test_a_new_book_never_hides_an_otzaria_book(self):
        self.book("New", "חדש", {"Ed": ["א"]})
        self.list(sel.BOOKS_WHITE, "חדש")
        self.otzaria = frozenset({"חדש", "ישן"})
        self.assertEqual((self.decision("New"), self.decision("Old")), ("undecided", "allow"))
        self.assertTrue(any("אוצריא" in a for a in self.selection.alerts))

    def test_a_book_without_a_hebrew_edition_waits(self):
        self.list(sel.BOOKS_WHITE, "חדש")
        self.book("New", "חדש", {"Yid": ["א"]}, languages={"Yid": "yi"})
        self.assertEqual(self.decision("New"), "undecided")
        self.book("New", "חדש", {}, versions=["Only [yi]"])
        self.assertEqual(self.decision("New"), "undecided")
        self.book("New", "חדש", {}, versions=["Only"])
        self.assertEqual(self.decision("New"), "allow")

    def test_an_approved_book_whose_hebrew_editions_are_blank_is_held(self):
        """The announcement offers no line for a held book: approving this one changes nothing."""
        self.book("New", "חדש", {"Blank": [""], "Foreign": ["א"]}, languages={"Foreign": "en"})
        self.list(sel.BOOKS_WHITE, "חדש")
        book = self.decide()["New"]
        self.assertEqual((book.decision, book.held), ("undecided", True))
        self.assertIn("Foreign", book.rule)


class Editions(Fixture):
    def test_a_new_edition_of_a_library_book_waits(self):
        self.book("Old", "ישן", {"Ed A": ["א", "ב"], "Ed B": ["ג"]})
        self.assertEqual((self.edition("Old", "Ed A"), self.edition("Old", "Ed B")), ("allow", "undecided"))
        self.assertEqual(self.selection.blockers, [])
        for line in ("ישן | Ed B", "Old | ed b", "Ed B"):
            with self.subTest(line=line):
                self.list(sel.VERSIONS_WHITE, line)
                self.assertEqual(self.edition("Old", "Ed B"), "allow")

    def test_a_book_line_beats_a_general_block_and_the_reverse_does_not(self):
        self.book("Old", "ישן", {"Ed A": ["א", "ב"], "Ed B": ["ג"]})
        self.list(sel.VERSIONS_BLACK, "Ed B")
        self.assertEqual(self.edition("Old", "Ed B"), "reject")
        self.list(sel.VERSIONS_WHITE, "ישן | Ed B")
        self.assertEqual(self.edition("Old", "Ed B"), "allow")
        self.list(sel.VERSIONS_BLACK, "ישן | Ed B")
        self.list(sel.VERSIONS_WHITE, "Ed B")
        self.assertEqual(self.edition("Old", "Ed B"), "reject")

    def test_a_foreign_edition_is_never_approved(self):
        self.book("Old", "ישן", {"Ed A": ["א", "ב"], "Yid": ["ג"]}, languages={"Yid": "yi"})
        self.list(sel.VERSIONS_WHITE, "Yid")
        self.assertEqual(self.edition("Old", "Yid"), "reject")

    def test_text_of_an_unapproved_edition_stays_out_of_the_book(self):
        self.book("Old", "ישן", {"Ed A": ["א", "ב"], "Ed B": ["ג", "ד", "זר"]})
        book = self.decide()["Old"]
        self.assertEqual(book.text_from, ["Ed A.json"])
        self.list(sel.VERSIONS_WHITE, "Ed B")
        self.assertIsNone(self.decide()["Old"].text_from)

    def test_the_same_alert_about_many_books_is_one_alert(self):
        for en, he in (("Old", "ישן"), ("Second", "שני")):
            self.book(en, he, {"Ed A": ["א", "ב"]})
        self.register("Old", "Second")
        for en, he in (("Old", "ישן"), ("Second", "שני")):
            self.book(en, he, {"Ed A": ["א", "ב"], "Ed B": ["ג", "ד", "זר"]})
        self.decide()
        self.assertEqual(self.selection.alerts,
                         ["הטקסט נבנה בלי מהדורה שלא אושרה: Ed B. בספרים: «ישן», «שני»"])

    def test_a_blacklisted_edition_still_feeds_the_text_as_its_list_documents(self):
        self.book("Old", "ישן", {"Ed A": ["א", ""], "Ed B": ["", "ב"]})
        self.list(sel.VERSIONS_BLACK, "Ed B")
        self.assertIsNone(self.decide()["Old"].text_from)

    def test_a_library_book_with_no_approved_text_left_stops_the_build(self):
        self.book("Old", "ישן", {"Ed New": ["טקסט אחר לגמרי"]})
        self.decide()
        self.assertTrue(any("כל הטקסט" in b for b in self.selection.blockers))

    def test_a_library_book_registered_with_no_editions_does_not_accept_new_ones(self):
        self.book("Bare", "בלי מהדורות", {"Blocked": ["א"]})
        registry = {"Bare": sel.RegisteredBook("Bare", "בלי מהדורות", "", {})}
        (self.lists / sel.REGISTRY).write_text(sel.render_registry(registry), encoding="utf-8")
        self.list(sel.VERSIONS_BLACK, "Blocked")
        self.book("Bare", "בלי מהדורות", {"Blocked": ["א"], "Another": ["ב"]})
        self.assertEqual(self.edition("Bare", "Another"), "undecided")

    def test_an_unusable_version_file_never_enters(self):
        self.write(self.export / "json/Old/Broken.json", {"versionTitle": "Broken", "actualLanguage": "he"})
        self.list(sel.VERSIONS_WHITE, "Broken")
        self.assertEqual(self.edition("Old", "Broken"), "reject")

    def test_an_edition_without_a_language_stops_the_build(self):
        self.book("Old", "ישן", {"Ed A": ["א", "ב"], "Ed B": ["ג"]}, languages={"Ed B": None})
        self.decide()
        self.assertTrue(any("actualLanguage" in b for b in self.selection.blockers))
        self.book("Old", "ישן", {"Ed A": ["א", "ב"]})
        self.book("New", "חדש", {"Ed": ["א"], "Unknown": ["ב"]}, languages={"Unknown": None})
        self.assertEqual(self.decision("New"), "undecided")
        self.assertEqual(self.selection.blockers, [])
        self.list(sel.BOOKS_WHITE, "חדש")
        self.assertEqual(self.decision("New"), "allow")
        self.assertIn("«חדש | Unknown»: אין actualLanguage", self.selection.blockers[0])

    def test_an_edition_without_a_language_does_not_stop_the_build_over_a_book_it_holds_back(self):
        self.book("New", "חדש", {"Unknown": ["א"], "Blank": [""]}, languages={"Unknown": None})
        self.list(sel.BOOKS_WHITE, "חדש")
        book = self.decide()["New"]
        self.assertEqual((book.decision, book.held), ("undecided", True))
        self.assertIn("Unknown (אין actualLanguage", book.rule)
        self.assertEqual(self.selection.blockers, [])


class Renames(Fixture):
    def renamed(self, en, he, text, edition="Ed A"):
        self.remove("Old")
        self.book(en, he, {edition: text})
        return self.decide()

    def test_a_new_hebrew_title(self):
        self.book("Old", "שם אחר", {"Ed A": ["א", "ב"]})
        self.assertEqual(self.decision("Old"), "allow")

    def test_a_title_that_an_otzaria_book_already_has_stops_the_build(self):
        self.book("Old", "ישן מאוד", {"Ed A": ["א", "ב"]})
        self.otzaria = frozenset({"ישן מאוד"})
        self.assertEqual(self.decision("Old"), "allow")
        self.assertIn("והוא היה נעלם", self.selection.blockers[0])
        self.list(sel.BOOKS_BLACK, "ישן מאוד")
        self.decide()
        self.assertEqual(self.selection.blockers, [])

    def test_a_new_english_title(self):
        self.assertEqual(self.renamed("Fresh", "ישן", ["שונה"])["Fresh"].decision, "allow")
        self.assertTrue(any("שינתה את שם" in a for a in self.selection.alerts))

    def test_both_titles_with_the_same_text(self):
        book = self.renamed("Fresh", "חדש", ["א", "ב"], edition="Ed Z")["Fresh"]
        self.assertEqual((book.decision, book.editions[0].decision), ("allow", "allow"))
        self.assertEqual(self.selection.blockers, [])

    def test_both_titles_and_the_text_stop_the_build_instead_of_losing_the_book(self):
        self.assertEqual(self.renamed("Fresh", "חדש", ["א", "ב", "ג"])["Fresh"].decision, "undecided")
        self.assertTrue(any("נעלם מהייצוא" in b for b in self.selection.blockers))
        for name in (sel.BOOKS_WHITE, sel.BOOKS_BLACK):
            with self.subTest(name=name):
                self.list(name, "חדש")
                self.decide()
                self.assertEqual(self.selection.blockers, [])
                self.list(name)

    def test_two_candidates_for_one_book_stop_the_build(self):
        self.remove("Old")
        self.book("One", "אחד", {"Ed A": ["א", "ב"]})
        self.book("Two", "שניים", {"Ed A": ["א", "ב"]})
        self.assertEqual({self.decision("One"), self.decision("Two")}, {"undecided"})
        self.assertTrue(any("«אחד»" in b and "«שניים»" in b for b in self.selection.blockers))

    def test_a_renamed_edition(self):
        self.book("Old", "ישן", {"Ed Z": ["א", "ב"]})
        self.assertEqual(self.edition("Old", "Ed Z"), "allow")
        self.assertIsNone(self.decide()["Old"].text_from)

    def test_a_renamed_edition_whose_text_changed_stops_the_build(self):
        self.book("Old", "ישן", {"Ed A": ["א", "ב"], "Ed B": ["ג"]})
        self.register("Old")
        self.book("Old", "ישן", {"Ed A": ["א", "ב"], "Ed B2": ["ד"]})
        self.decide()
        self.assertTrue(any("נעלמה המהדורה Ed B" in b and "Ed B2" in b for b in self.selection.blockers))
        self.list(sel.VERSIONS_WHITE, "ישן | Ed B2")
        self.decide()
        self.assertEqual(self.selection.blockers, [])

    def test_an_edition_that_simply_left_sefaria_is_reported_once_for_all_its_books(self):
        for en, he in (("Old", "ישן"), ("Second", "שני")):
            self.book(en, he, {"Ed A": ["א"], "Gone": [f"טקסט {en}"]})
        self.register("Old", "Second")
        for en, he in (("Old", "ישן"), ("Second", "שני")):
            self.book(en, he, {"Ed A": ["א"]})
        self.decide()
        self.assertEqual(self.selection.blockers, [])
        alert, = [a for a in self.selection.alerts if "Gone" in a]
        self.assertIn("יוצאת מהספרייה", alert)
        self.assertIn("«ישן», «שני»", alert)

    def test_a_blocked_book_that_was_renamed_does_not_come_back(self):
        self.book("Bad", "פסול", {"Ed": ["רע"]})
        self.list(sel.BOOKS_BLACK, "פסול")
        self.assertEqual(self.decision("Bad"), "reject")
        self.remove("Bad")
        self.book("Bad 2", "שם נקי", {"Ed": ["רע"]})
        self.assertEqual(self.decision("Bad 2"), "undecided")

    def test_a_book_that_simply_left_sefaria_is_reported(self):
        self.book("Stays", "נשאר", {"Ed S": ["ש"]})
        self.register("Old", "Stays")
        self.remove("Old")
        self.decide()
        self.assertEqual(self.selection.blockers, [])
        self.assertTrue(any("כבר אינו בייצוא" in a for a in self.selection.alerts))

    def test_an_unreadable_book_or_many_missing_ones_stop_the_build(self):
        (self.export / "json/Old/merged.json").write_text("{")
        self.book("Stays", "נשאר", {"Ed S": ["ש"]})
        self.decide()
        self.assertTrue(any("אינו קריא" in b for b in self.selection.blockers))
        titles = [f"B{n}" for n in range(sel.MAX_MISSING + 1)]
        for title in titles:
            self.book(title, title + " עברי", {"Ed " + title: [title]})
        self.register("Stays", *titles)
        for title in titles:
            self.remove(title)
        self.decide()
        self.assertTrue(any("הייצוא פגום" in b for b in self.selection.blockers))


class BrokenInput(Fixture):
    def refused(self, *command):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = sel.main([*command, "--lists", str(self.lists)])
        self.assertEqual(code, 2, out.getvalue())
        return out.getvalue()

    def test_every_list_missing_empty_binary_or_in_conflict(self):
        decide = ("decide", "--export", str(self.export), "--out", str(self.root / "out.json"))
        for name in sel.LIST_FILES:
            path = self.lists / name
            good = path.read_bytes()
            for label, bad in (("missing", None), ("empty", b""), ("blank", b"\n \n"), ("binary", b"\xff\xfe\x00"),
                               ("conflict", good + "<<<<<<< HEAD\nא\n=======\nב\n>>>>>>> x\n".encode())):
                with self.subTest(name=name, bad=label):
                    path.unlink(missing_ok=True) if bad is None else path.write_bytes(bad)
                    self.assertIn(name, self.refused(*decide))
                    self.assertFalse((self.root / "out.json").exists())
            path.write_bytes(good)

    def test_a_blacklist_or_registry_that_lost_its_entries(self):
        for name in set(sel.LIST_FILES) - sel.MAY_BE_EMPTY:
            path = self.lists / name
            good = path.read_text(encoding="utf-8")
            with self.subTest(name=name):
                path.write_text(COMMENT, encoding="utf-8")
                self.refused("check-lists")
            path.write_text(good, encoding="utf-8")

    def test_a_truncated_registry(self):
        path = self.lists / sel.REGISTRY
        lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
        for cut in (lines[:-1], lines[:3] + lines[4:]):
            path.write_text("".join(cut), encoding="utf-8")
            self.refused("check-lists")

    def test_the_same_entry_on_both_sides(self):
        for white, black, line in ((sel.BOOKS_WHITE, sel.BOOKS_BLACK, "ספר"), (sel.AUTHORS_WHITE, sel.AUTHORS_BLACK, "מחבר"),
                                   (sel.GROUPS_WHITE, sel.GROUPS_BLACK, "סדרה | ס"), (sel.VERSIONS_WHITE, sel.VERSIONS_BLACK, "ס | מ")):
            with self.subTest(white=white):
                self.list(white, line)
                self.list(black, line)
                self.assertIn("in both", self.refused("check-lists"))
                self.list(white)
                self.list(black)

    def test_a_book_approved_in_hebrew_and_blocked_in_english(self):
        self.list(sel.BOOKS_WHITE, "ישן")
        self.list(sel.BOOKS_BLACK, "Old")
        with self.assertRaises(sel.SelectionError):
            self.decide()

    def test_malformed_lines(self):
        for name, line in ((sel.GROUPS_WHITE, "סדרה"), (sel.GROUPS_BLACK, "מדף | א"), (sel.VERSIONS_WHITE, "ספר |"),
                           (sel.AUTHORS_WHITE, "| slug"), (sel.BOOKS_WHITE, '"')):
            with self.subTest(name=name):
                self.list(name, line)
                self.assertIn(name, self.refused("check-lists"))
                self.list(name)


class Outputs(Fixture):
    def test_the_decisions_carry_what_the_announcement_shows(self):
        """Read by SefariaExport's forum post, by otzaria-library and by SefariaSelection.kt."""
        self.book("New", "חדש", {"Ed": ["א"]}, (("good", "מחבר טוב"), ("x", "מחבר אחר")), ("הלכה", "אחרונים"))
        self.book("Taken", "תפוס", {"Ed": ["א"]})
        self.book("Old", "ישן", {"Ed A": ["א", "ב"], "Ed B": ["ג"], "Ed C": ["ד"]}, languages={"Ed C": "en"})
        self.list(sel.AUTHORS_WHITE, "מחבר טוב")
        self.otzaria = frozenset({"תפוס"})
        self.decide()
        books = {b["en"]: b for b in sel.as_json(self.selection)["books"]}
        self.assertEqual(books["New"], {
            "path": "json/New/merged.json", "en": "New", "he": "חדש", "category": "הלכה/אחרונים",
            "authors": [{"he": "מחבר טוב", "slug": "good", "decision": "allow"},
                        {"he": "מחבר אחר", "slug": "x", "decision": "undecided"}],
            "registered": False, "decision": "undecided",
            "rule": "רק חלק מהמחברים מאושרים; ללא הכרעה: מחבר אחר", "held": False, "text_from": None,
            "editions": [{"title": "Ed", "file": "Ed.json", "registered": False, "language": "he",
                          "decision": "undecided", "rule": "ממתינה להכרעה על הספר"}]})
        self.assertEqual((books["Taken"]["decision"], books["Taken"]["held"]), ("undecided", True))
        self.assertEqual(books["Old"]["text_from"], ["Ed A.json"])
        self.assertEqual([(e["registered"], e["decision"]) for e in books["Old"]["editions"]],
                         [(True, "allow"), (False, "undecided"), (False, "reject")])

    def test_a_line_that_matches_nothing_is_reported(self):
        self.list(sel.BOOKS_WHITE, "אין ספר כזה")
        self.list(sel.AUTHORS_WHITE, "אין מחבר כזה")
        self.list(sel.VERSIONS_WHITE, "ישן | אין מהדורה כזו")
        self.decide()
        self.assertEqual(sum("אינ" in a and "תוא" in a for a in self.selection.alerts), 3, self.selection.alerts)

    def test_recording_makes_the_approval_permanent_and_follows_a_rename(self):
        self.book("New", "חדש", {"Ed": ["ת"]})
        self.list(sel.BOOKS_WHITE, "חדש")
        self.remove("Old")
        self.book("Old 2", "ישן", {"Ed A": ["א", "ב"]})
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(sel.main(["record", "--today", "2027-01-06", "--export", str(self.export),
                                       "--lists", str(self.lists)]), 0)
        self.list(sel.BOOKS_WHITE)
        self.assertEqual(set(sel.read_registry(self.lists)), {"New", "Old 2"})
        self.assertEqual((self.decision("New"), self.decision("Old 2")), ("allow", "allow"))
        self.assertEqual(self.selection.alerts, [])

    def test_a_book_that_left_and_returned_needs_no_new_approval(self):
        self.book("Stays", "נשאר", {"Ed S": ["ש"]})
        self.register("Old", "Stays")
        self.remove("Old")
        self.decide()
        registry = sel.record(self.data, self.selection, "2027-01-06")
        self.assertEqual(registry["Old"].missing_since, "2027-01-06")
        (self.lists / sel.REGISTRY).write_text(sel.render_registry(registry), encoding="utf-8")
        self.decide()
        self.assertEqual(self.selection.alerts, [])
        self.assertEqual(sel.record(self.data, self.selection, "2027-02-03")["Old"].missing_since, "2027-01-06")
        self.book("Old", "ישן", {"Ed A": ["א", "ב"]})
        self.assertEqual(self.decision("Old"), "allow")

    def test_recording_refuses_while_the_build_would_stop(self):
        self.remove("Old")
        self.book("Fresh", "חדש", {"Ed A": ["אחר"]})
        before = (self.lists / sel.REGISTRY).read_bytes()
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(sel.main(["record", "--today", "2027-01-06", "--export", str(self.export),
                                       "--lists", str(self.lists)]), 1)
        self.assertEqual((self.lists / sel.REGISTRY).read_bytes(), before)

    def test_the_digest_follows_entries_and_not_comments_or_the_registry(self):
        before = sel.digest(sel.Lists(self.lists))
        path = self.lists / sel.BOOKS_WHITE
        path.write_text(path.read_text(encoding="utf-8") + "# עוד הערה\n", encoding="utf-8")
        self.book("New", "חדש", {"Ed": ["א"]})
        self.register("Old", "New")
        self.assertEqual(sel.digest(sel.Lists(self.lists)), before)
        for name in set(sel.LIST_FILES) - {sel.REGISTRY, sel.PREFERRED}:
            with self.subTest(name=name):
                good = (self.lists / name).read_bytes()
                self.list(name, "סדרה | אחרת")
                self.assertNotEqual(sel.digest(sel.Lists(self.lists)), before)
                (self.lists / name).write_bytes(good)

    def test_only_packaged_otzaria_books_count(self):
        library = self.root / "library"
        files = {"manual_links_packaging.py": 'import os\nBOOK_ROOTS = (\n    "KSK/ספרים/אוצריא",\n)\n',
                 "ForDB/sefaria_author_changes.csv": "שם בספריא,שם קנוני\nאבן עזרא,רבנו אברהם אבן עזרא\n",
                 'KSK/ספרים/אוצריא/הלכה/ספר "א".txt': "", "KSK/ספרים/אוצריא/הלכה/ספר א_links.json": "",
                 "KSK/ספרים/אחר/ב.txt": "", "Gone/ספרים/אוצריא/ג.txt": ""}

        def commit():
            for name, content in files.items():
                (library / name).parent.mkdir(parents=True, exist_ok=True)
                (library / name).write_text(content, encoding="utf-8")
            for command in (["init", "-q"], ["add", "-A"],
                            ["-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "x"]):
                subprocess.run(["git", "-C", str(library), *command], check=True)

        library.mkdir()
        with self.assertRaises(sel.SelectionError):
            sel.read_otzaria_library(library)
        commit()
        self.assertEqual(sel.read_otzaria_library(library), ({"ספר א"}, {"אבן עזרא": "רבנו אברהם אבן עזרא"}))
        for broken in ("ROOTS = ()\n", 'BOOK_ROOTS = ("Nothing",)\n'):
            files["manual_links_packaging.py"] = broken
            commit()
            with self.subTest(broken=broken), self.assertRaises(sel.SelectionError):
                sel.read_otzaria_library(library)


class Recording(Fixture):
    """.github/scripts/record_sefaria_registry.sh: the registry is what a published build holds."""
    RESOURCES = Path("generator/sefariasqlite/src/jvmMain/resources")
    COPIED = ("scripts/sefaria_selection.py", ".github/scripts/record_sefaria_registry.sh",
              ".github/scripts/validate_build_provenance.py")
    GH = """#!/bin/bash
set -euo pipefail
case "$1 $2" in
  "api --paginate") exec jq -r "$5" "$FAKE_GITHUB/releases.json" ;;
  "release download") mkdir -p "$9"; echo "$3" >> "$FAKE_GITHUB/downloads"; cp "$FAKE_GITHUB/$5/$3"/$7 "$9" ;;
  *) echo "unexpected: gh $*" >&2; exit 64 ;;
esac
"""

    def setUp(self):
        super().setUp()
        self.write(self.export / "authors.json", [])
        self.github, self.trunk, self.library = (self.root / n for n in ("github", "trunk", "library"))
        for name in self.COPIED:
            (self.trunk / name).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(REPO / name, self.trunk / name)
        shutil.copytree(self.lists, self.trunk / self.RESOURCES)
        self.lists = self.trunk / self.RESOURCES
        for folder in ("ForDB", "books"):
            (self.library / folder).mkdir(parents=True)
        (self.library / "books/ספר של אוצריא.txt").touch()
        (self.library / "manual_links_packaging.py").write_text('BOOK_ROOTS = ["books"]\n', encoding="utf-8")
        (self.library / "ForDB/sefaria_author_changes.csv").write_text("שם בספריא,שם קנוני\n", encoding="utf-8")
        for repository in (self.trunk, self.library):
            self.git(repository, "init", "--quiet", "--initial-branch=otzaria")
            self.git(repository, "config", "uploadpack.allowAnySHA1InWant", "true")
            self.git(repository, "config", "uploadpack.allowFilter", "true")
            self.commit(repository)
        self.fordb_tag = "fordb-sha256-" + "e" * 64
        self.git(self.library, "tag", self.fordb_tag)
        gh = self.root / "bin/gh"
        gh.parent.mkdir()
        gh.write_text(self.GH, encoding="utf-8")
        gh.chmod(0o755)
        self.releases = []

    @staticmethod
    def git(directory, *arguments):
        return subprocess.run(["git", "-C", str(directory), "-c", "user.name=t", "-c", "user.email=t@t", *arguments],
                              check=True, capture_output=True, text=True).stdout.strip()

    def commit(self, repository):
        self.git(repository, "add", "--all")
        self.git(repository, "commit", "--quiet", "--allow-empty", "-m", "x")
        return self.git(repository, "rev-parse", "HEAD")

    def publish(self, number, draft=False, **changes):
        """A build of today's trunk, library and export, published as a pre-release."""
        commit, library = self.commit(self.trunk), self.commit(self.library)
        tag, export_tag = f"v{number}-202612{number:02}000000", f"export-{number}"
        assets = self.github / "Otzaria/SefariaExport" / export_tag
        assets.mkdir(parents=True)
        archive = assets / "sefaria-exports-x.tar.zst"
        subprocess.run(f"tar -c -C '{self.export}' . | zstd -q -o '{archive}'", shell=True, check=True)
        value = test_build_provenance.BuildProvenanceContractTest().value()
        value.update(
            schema_version=7, allocator_seed=None, acronymizer={"tag": "a", "asset": "acronymizer.db", "sha256": "c" * 64},
            source_commit=commit, sefaria_tag=export_tag, correlation_id=f"sefaria:1:2:{export_tag}:{'a' * 64}",
            sefaria_archive_sha256=hashlib.sha256(archive.read_bytes()).hexdigest(), fordb_tag=self.fordb_tag,
            otzaria_target_commit=library, expected_links_commit=library,
            sefaria_selection={"commit": commit, "lists_sha256": sel.digest(sel.Lists(self.lists))})
        value.update(changes)
        value = {key: item for key, item in value.items() if item != "absent"}
        release = self.github / "Otzaria/SeforimLibrary" / tag
        release.mkdir(parents=True)
        (release / "build_provenance.json").write_text(
            json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n", encoding="utf-8")
        self.releases.append({"tag_name": tag, "draft": draft, "prerelease": True,
                              "published_at": f"2026-12-{number:02}T05:00:00Z"})
        return tag

    def record(self):
        """The workflow on a fresh checkout of the trunk; returns the books registered after it."""
        noise = [{"tag_name": tag, "draft": False, "published_at": "2026-12-31T00:00:00Z"}
                 for tag in ("vectors-v99-20261231000000", "v99-20261231000000-s1", "lines-snapshot-1")]
        self.write(self.github / "releases.json", noise + self.releases)
        checkout = Path(tempfile.mkdtemp(dir=self.root))
        self.commit(self.trunk)
        self.git(self.root, "clone", "--quiet", "--depth", "1", f"file://{self.trunk}", str(checkout))
        self.done = subprocess.run(
            ["bash", ".github/scripts/record_sefaria_registry.sh"], cwd=checkout, capture_output=True, text=True,
            env={**os.environ, "PATH": f"{self.root / 'bin'}:{os.environ['PATH']}", "FAKE_GITHUB": str(self.github),
                 "GITHUB_REPOSITORY": "Otzaria/SeforimLibrary", "OTZARIA_LIBRARY_URL": f"file://{self.library}"})
        shutil.copy(checkout / self.RESOURCES / sel.REGISTRY, self.lists / sel.REGISTRY)
        return set(sel.Lists(self.lists).registry)

    def test_a_block_changes_the_registry_only_once_a_build_without_the_book_is_published(self):
        self.book("New", "חדש", {"Ed": ["א"]})
        self.list(sel.BOOKS_WHITE, "חדש")
        self.publish(1)
        self.list(sel.BOOKS_BLACK, "ישן")
        self.assertEqual(self.record(), {"Old", "New"}, self.done)  # what v1 holds, not today's lists
        self.assertEqual(self.record(), {"Old", "New"})
        self.assertIn("recorded already", self.done.stdout)
        self.publish(2)
        self.assertEqual(self.record(), {"New"}, self.done)

    def test_an_approval_enters_with_the_build_and_then_survives_a_rename(self):
        self.publish(1)
        self.book("New", "חדש", {"Ed": ["א"]})
        self.list(sel.BOOKS_WHITE, "חדש")
        self.assertEqual(self.record(), {"Old"}, self.done)
        self.publish(2)
        self.remove("New")
        self.book("Newer", "חדש יותר", {"Ed": ["א"]})  # renamed after the build, before it is recorded
        self.assertEqual(self.record(), {"Old", "New"}, self.done)
        self.assertEqual(self.decision("Newer"), "allow")

    def test_the_newest_published_build_counts_and_a_withdrawn_one_does_not(self):
        self.publish(9)
        self.list(sel.BOOKS_BLACK, "ישן")
        self.book("New", "חדש", {"Ed": ["א"]})
        self.list(sel.BOOKS_WHITE, "חדש")
        self.publish(10)
        self.publish(11, draft=True)
        self.assertEqual(self.record(), {"New"}, self.done)
        self.assertIn("Recorded v10-", self.done.stdout)
        del self.releases[1]
        self.assertEqual(self.record(), {"Old"}, self.done)

    def test_a_build_that_cannot_be_repeated_writes_nothing(self):
        private = {"repo": "Otzaria/private", "tag": "p", "asset_sha256": "c" * 64}
        self.book("New", "חדש", {"Ed": ["א"]})
        self.list(sel.BOOKS_WHITE, "חדש")
        for number, (code, message, changes) in enumerate((
                (0, "built without these lists", {"sefaria_selection": "absent"}),
                (1, "private repository", {"private_books": private}),
                (1, "are not those", {"sefaria_selection": {"commit": self.commit(self.trunk), "lists_sha256": "0" * 64}}),
                (1, "FAILED", {"sefaria_archive_sha256": "0" * 64})), start=1):
            with self.subTest(message=message):
                self.publish(number, **changes)
                self.assertEqual(self.record(), {"Old"})
                self.assertEqual(self.done.returncode, code, self.done)
                self.assertIn(message, self.done.stdout)
        self.releases = []
        self.record()
        self.assertEqual(self.done.returncode, 1)

    def test_every_finished_run_of_the_release_workflow_is_followed(self):
        workflows = REPO / ".github/workflows"
        release = (workflows / "manual-generate-release.yml").read_text(encoding="utf-8").splitlines()[0]
        text = (workflows / "sefaria-registry.yml").read_text(encoding="utf-8")
        self.assertIn(f"workflows:\n      - {release.removeprefix('name: ')}\n    types: [completed]\n", text)
        self.assertNotIn("conclusion ", text)
        self.assertIn("bash .github/scripts/record_sefaria_registry.sh", text)
        others = [path.name for path in workflows.glob("*.yml") if "sefaria_selection.py record" in path.read_text("utf-8")]
        self.assertEqual(others, [])


class Repository(unittest.TestCase):
    """The lists and files the next build will really use."""

    def test_the_lists_are_valid(self):
        lists = sel.Lists(sel.RESOURCES)
        self.assertGreater(len(lists.registry), 5000)
        self.assertRegex(sel.digest(lists), r"^[0-9a-f]{64}$")

    def test_author_names_missing_from_sefaria_match_the_importer(self):
        text = (KOTLIN / "SefariaAuthorNames.kt").read_text(encoding="utf-8")
        block = text[text.index("missingHebrewAuthorNames"):]
        pairs = re.findall(r'"([a-z0-9-]+)" to "((?:[^"\\]|\\.)*)"', block)
        self.assertEqual({slug: name.replace('\\"', '"') for slug, name in pairs}, sel.MISSING_HEBREW_AUTHORS)

    def test_the_build_takes_every_list_from_the_workflow_commit(self):
        text = (REPO / ".github/workflows/manual-generate-release.yml").read_text(encoding="utf-8")
        home = "generator/sefariasqlite/src/jvmMain/resources/"
        sparse = text[text.index("path: .pipeline-control"):]
        sparse = sparse[:sparse.index("persist-credentials")].split()
        self.assertIn("scripts/sefaria_selection.py", sparse)
        self.assertIn("-PsefariaSelectionScript=.pipeline-control/scripts/sefaria_selection.py", text)
        for name in set(sel.LIST_FILES) - {sel.PREFERRED}:  # the importer's own, from source_commit
            self.assertIn(home + name, sparse)
            self.assertIn(".pipeline-control/" + home + name, text)


if __name__ == "__main__":
    unittest.main()
