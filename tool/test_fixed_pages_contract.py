"""The extended page contract: print differences, run targets, styles, faces, the refusal of unknown parts,
the interface data of an edition and the signature of its links."""
import contextlib
import hashlib
import io
import json
import time
import unittest
from unittest import mock

import zstandard

import fixed_pages as fp
import test_fixed_pages_v2 as v2

BOOK = v2.RAMBAM
LINE = "כִּיצַד מתודין, אומר אנא"


class PageCase(unittest.TestCase):
    """Page rules that need no database."""

    def page(self, *elements, **keys):
        elements = elements or ({"c": ["line", "t"], "runs": [["ציון", [], None]]},)
        return {"v": 1, "tract": "כרך", "page": "א", "w": 600, "h": 900, "boldEm": 1, "leadEm": 1,
                "els": list(elements), **keys}

    def check(self, payload):
        fp.page_runs(payload, run_lengths=(2, 3, 4))
        fp.page_sources(payload)
        fp.reject_unknown_parts(payload)

    def assert_rejected(self, payload, message):
        with self.assertRaisesRegex(ValueError, message):
            self.check(payload)


class LayoutKeysTest(PageCase):
    def line(self, **keys):
        return {"c": ["line", "t"], "natural": True, "ta": "justify", "runs": [
            ["אב", [], None], [" ", []], ["ג ", ["mk"], None], ["דה 𝔸 ו", [], None]], **keys}

    def test_gaps_are_utf16_offsets_of_spaces_outside_marks(self):
        # Offsets: א0 ב1 space2 ג3 mark-space4 ד5 ה6 space7 𝔸8-9 space10 ו11.
        for gaps in ([2], [2, 7, 10], [], None):
            with self.subTest(gaps=gaps):
                self.check(self.page(self.line(gaps=gaps)))
        for gaps, message in (([4], "offset 4 is not a space"), ([9], "offset 9 is not a space"),
                              ([1], "not a space"), ([12], "not a space"), ([-1], "not a space"),
                              ([7, 2], "must increase"), ([2, 2], "must increase"), ([True], "array of integers"),
                              ([2.0], "array of integers"), (2, "array of integers")):
            with self.subTest(gaps=gaps):
                self.assert_rejected(self.page(self.line(gaps=gaps)), message)

    def test_gaps_require_a_natural_justified_line_or_heading(self):
        for classes in (["line", "t"], ["head"], ["header"]):
            self.check(self.page(self.line(gaps=[2], c=classes)))
            for change in ({"natural": False}, {"natural": None}, {"ta": "right"}, {"ta": None}):
                with self.subTest(classes=classes, change=change):
                    self.assert_rejected(self.page(self.line(gaps=[2], **{"c": classes, **change})),
                                         "gaps require a natural justified line or heading")
        self.assert_rejected(self.page(self.line(gaps=[2], c=["g"])), "gaps require a natural justified line or heading")

    def test_a_heading_may_have_both_gaps_and_rows(self):
        # A gap in one row only, in both, and at the space where the heading breaks.
        for gaps in ([2], [2, 10], [2, 7, 10]):
            with self.subTest(gaps=gaps):
                self.check(self.page(self.line(c=["head"], gaps=gaps, rows=[7])))
        self.assert_rejected(self.page(self.line(c=["head"], gaps=[4], rows=[7])), "gaps offset 4 is not a space")
        self.assert_rejected(self.page(self.line(c=["header"], gaps=[2], rows=[7])), "rows require a heading")

    def test_only_u0020_is_a_gap(self):
        element = self.line(gaps=[1], runs=[["א ב", [], None]])
        self.assert_rejected(self.page(element), "offset 1 is not a space")

    def test_rows_break_a_heading_between_text(self):
        def head(**keys):
            return {"c": ["head"], "runs": [[" אב גד ", [], None]], **keys}
        self.check(self.page(head(rows=[3], pitch=1.2)))
        self.assert_rejected(self.page(head(rows=[0])), "first and last row")
        self.assert_rejected(self.page(head(rows=[6])), "first and last row")
        self.assert_rejected(self.page(head(rows=[3], c=["line"])), "require a heading")
        for pitch in (0, -1, "1", True, float("inf")):
            with self.subTest(pitch=pitch):
                self.assert_rejected(self.page(head(pitch=pitch)), "pitch must be a positive number")
        self.assert_rejected(self.page(head(natural=1)), "natural must be true or false")

    def test_rule(self):
        rule = {"c": ["rule"], "r": 10, "t": 80, "w": 30, "h": 0.05, "runs": []}
        self.check(self.page(rule))
        self.check(self.page({**{k: v for k, v in rule.items() if k != "r"}, "l": 5}))
        self.assert_rejected(self.page({**rule, "c": ["rule", "line"]}), "its own class and no runs")
        self.assert_rejected(self.page({**rule, "runs": [[" ", []]]}), "its own class and no runs")
        for key in ("r", "t", "w", "h"):
            with self.subTest(key):
                self.assert_rejected(self.page({k: v for k, v in rule.items() if k != key}), "invalid rule placement")
        self.assert_rejected(self.page({**rule, "w": 0}), "invalid rule placement")

    def test_hang_belongs_to_a_mark_in_a_page_header_or_an_enlarged_word(self):
        for classes in (["header"], ["line", "t", "dropword"]):
            with self.subTest(classes):
                self.check(self.page({"c": classes, "runs": [["א", ["mk", "hang"], None]]}))
                self.assert_rejected(self.page({"c": classes, "runs": [["א", ["hang"], None]]}), "hang requires mk")
                # A plain mark beside the hanging one is drawn next to it.
                self.check(self.page({"c": classes, "runs": [
                    ["א", ["mk", "hang"], None], ["ב", ["mk"], None], ["מלה", [], None]]}))
        for classes in (["line"], ["head"]):
            with self.subTest(classes):
                self.check(self.page({"c": classes, "runs": [["א", ["mk"], None]]}))
                self.assert_rejected(self.page({"c": classes, "runs": [["א", ["mk", "hang"], None]]}), "run 0: hang requires")

    def test_numbers_a_float_cannot_hold_are_refused_with_the_page_name(self):
        line = {"c": ["line"], "runs": [["א", [], None]]}
        self.check(self.page({**line, "r": 1 << 62, "t": -1.5, "fs": 4.373}))
        for huge in (10 ** 400, -10 ** 400, float("inf"), float("nan")):
            for payload in (*(self.page({**line, key: huge}) for key in ("r", "t", "w", "fs", "track", "pitch")),
                            *(self.page(**{key: huge}) for key in ("w", "boldEm", "rashiEm", "stretch", "track")),
                            self.page(faces={"label": {"font": "Face", "size": huge}}),
                            self.page({"c": ["rule"], "r": 1, "t": huge, "w": 1, "h": 1, "runs": []}),
                            self.page({"c": ["diagram"], "l": huge, "t": 1, "w": 1, "h": 1, "runs": line["runs"],
                                       "diagram": {"w": 1, "h": 1, "bits": "gA==", "source": "s"}}, v=2)):
                with self.subTest(payload=payload):
                    self.assert_rejected(payload, "^Page כרך א")

    def test_a_font_size_the_renderer_cannot_lay_out_is_refused(self):
        line = {"c": ["line"], "runs": [["א", [], None]]}
        for size in (0, 0.468, 5, 100, None):
            with self.subTest(size=size):
                self.check(self.page({**line, "fs": size}))
        for size in (100.1, 1e308, -1):
            with self.subTest(size=size):
                self.assert_rejected(self.page({**line, "fs": size}), "^Page כרך א, element 0: fs must be from 0 to 100")
                self.assert_rejected(self.page({**line, "s": 0}, styles=[{"fs": size}]), "element 0: fs must be")
        self.check(self.page(boldEm=1.3, leadEm=1.82, rashiEm=0.8))
        for key in ("boldEm", "leadEm", "rashiEm"):
            for size in (1e308, -1):
                with self.subTest(key=key, size=size):
                    self.assert_rejected(self.page(**{key: size}), f"^Page כרך א: Invalid page typography: {key}")

    def test_faces(self):
        face = {"font": "Face-Bold", "size": 0.9, "features": {"ss01": 1}}
        self.check(self.page(faces={"label": face, "plain": {"font": "Face"}}, fonts={"square": "label"}))
        for change, message in (({"size": 0.49}, "0.5 to 2"), ({"size": 2.1}, "0.5 to 2"), ({"size": "1"}, "0.5 to 2"),
                                ({"size": True}, "0.5 to 2"), ({"font": ""}, "needs a font"), ({"font": None}, "needs a font"),
                                ({"features": {"ss1": 1}}, "four-character"), ({"features": {"ss01": -1}}, "four-character"),
                                ({"features": {"ss01": True}}, "four-character"), ({"features": []}, "four-character"),
                                ({"weight": 700}, "Page כרך א, face 'label': unknown face key 'weight'")):
            with self.subTest(change):
                self.assert_rejected(self.page(faces={"label": {**face, **change}}), message)
        self.assert_rejected(self.page(faces=[]), "faces must be an object")
        self.assert_rejected(self.page(faces={"label": "Face"}), "must be an object")


class StylesTest(PageCase):
    def test_an_element_is_checked_with_its_style_applied(self):
        style = {"c": ["line", "mg"], "ta": "justify", "natural": True}
        text = {"s": 0, "runs": [["א ב", [], None]]}
        self.check(self.page({**text, "gaps": [1]}, styles=[style]))
        # The element's own key wins, so the same offsets lose their justification.
        self.assert_rejected(self.page({**text, "gaps": [1], "ta": "right"}, styles=[style]), "natural justified line")
        self.assert_rejected(self.page(text, styles=[{"ta": "right"}]), "Invalid element classes")
        self.assert_rejected(self.page({**text, "c": None}, styles=[style]), "Invalid element classes")
        self.assert_rejected(self.page(text, styles=[{**style, "fs": "1"}]), "geometry: fs")

    def test_style_index_and_table(self):
        style = {"c": ["line"]}
        for index in (1, -1, True, 0.0, "0"):
            with self.subTest(index=index):
                self.assert_rejected(self.page({"s": index, "runs": []}, styles=[style]), "element 0: s must be an index")
        self.assert_rejected(self.page({"s": 0, "c": ["line"], "runs": []}), "s must be an index")
        self.assert_rejected(self.page(styles={}), "styles must be an array")
        self.assert_rejected(self.page(styles=[[]]), "styles must be an array")
        for key in ("s", "r", "runs", "gaps", "rows", "diagram"):
            with self.subTest(key=key):
                self.assert_rejected(self.page(styles=[style, {key: 0}]), f"style 1: unknown style key '{key}'")


class UnknownPartsTest(PageCase):
    def test_every_documented_part_is_accepted(self):
        self.check(self.page(
            {"c": sorted(fp.CLASS_TOKENS - {"diagram", "rule", "header"}), "r": 1, "l": 1, "t": 1, "w": 1, "h": 1, "fs": 1,
             "bw": 1, "ta": "right", "jc": "flex-start", "dw": 1, "df": 1, "track": 0, "ink": 1, "short": "1",
             "dk": "mh", "db": 1, "si": "g", "so": 1, "fonts": {"title": "Face"}, "natural": True, "pitch": 1,
             "runs": [["א", sorted(fp.RUN_FLAGS), None]]},
            stretch=1, rashiEm=1, track=0, fonts={"square": "Face", "rashi": "Face"},
            srcs=[{"ref": "א", "title": BOOK, "lineIndex": 0}]))

    def test_unknown_parts_are_named_with_their_page(self):
        line = {"c": ["line"], "runs": [["א", [], None]]}
        cases = [
            (self.page(capability=1), "Page כרך א: unknown page key 'capability'"),
            (self.page({**line, "layout": "x"}), "Page כרך א, element 0: unknown element key 'layout'"),
            (self.page(line, {**line, "c": ["line", "lines"]}), "element 1: unknown class 'lines'"),
            (self.page({**line, "runs": [["א", [], None], ["ב", ["bold"], None]]}), "run 1: unknown run flag 'bold'"),
            (self.page(srcs=[{"ref": "א", "line": 1}]), "source 0: unknown srcs key 'line'"),
            (self.page(fonts={"Square": "Face"}), "unknown font role 'Square'"),
            (self.page({**line, "fonts": {"bold": "Face"}}), "element 0: unknown font role 'bold'"),
            (self.page(line, styles=[{"c": ["lines"]}]), "style 0: unknown class 'lines'"),
            (self.page(line, styles=[{"c": [["line"]]}]), "style 0: unknown class"),
            (self.page({**line, "ta": "justfy"}), "Page כרך א, element 0: unknown ta value 'justfy'"),
            (self.page({**line, "ta": ""}), "element 0: unknown ta value ''"),
            (self.page({**line, "ta": "right", "s": 0}, styles=[{"ta": "start"}]), "style 0: unknown ta value 'start'"),
            (self.page(line, self.diagram(note="x"), v=2), "Page כרך א, element 1: unknown diagram key 'note'"),
        ]
        for payload, message in cases:
            with self.subTest(message):
                self.assert_rejected(payload, message)

    def diagram(self, **keys):
        return {"c": ["diagram"], "l": 1, "t": 1, "w": 1, "h": 1, "runs": [["א", [], None]],
                "diagram": {"w": 1, "h": 1, "bits": "gA==", "source": "s", **keys}}

    def test_every_alignment_and_diagram_key_of_the_renderer_is_accepted(self):
        for align in ("left", "right", "center", "justify", None):
            with self.subTest(align=align):
                self.check(self.page({"c": ["line"], "ta": align, "runs": [["א", [], None]]}))
        self.check(self.page(self.diagram(), v=2))

    def test_format_1_pages_are_not_refused_for_unknown_keys(self):
        payload = self.page({"c": ["line", "old"], "note": 1, "ta": "start", "runs": [["א", ["old"]]]},
                            self.diagram(note="x"), extra=True, v=2)
        self.assertEqual(len(fp.page_runs(payload, run_lengths=(2, 3))), 2)
        with self.assertRaisesRegex(ValueError, "Invalid text run"):
            fp.page_runs(self.page({"c": ["line"], "runs": [["א", [], None, 0]]}))


class RequiredRendererTest(PageCase):
    def test_each_new_capability_needs_0_11_and_defaults_do_not(self):
        def line(text="א ב", flags=(), extra=(None,), **keys):
            return {"c": ["line"], "runs": [[text, list(flags), *extra]], **keys}
        head = {"c": ["head"], "runs": [["א ב", [], None]]}
        cases = [
            (self.page(line()), (0, 2, 0)),
            (self.page(line(natural=False, gaps=[], rows=[], pitch=1.2), faces={}, styles=[]), (0, 2, 0)),
            (self.page(line(extra=([0, 0, 2],))), (0, 2, 0)),
            (self.page(line(extra=([0, 0, 1, 2],))), (0, 11, 0)),
            (self.page(line(extra=(None, 0))), (0, 11, 0)),
            (self.page(line(flags=["square"])), (0, 11, 0)),
            (self.page(line(flags=["title"])), (0, 11, 0)),
            (self.page({"c": ["header"], "runs": [["א", ["mk", "hang"], None]]}), (0, 11, 0)),
            (self.page(line(natural=True)), (0, 11, 0)),
            (self.page(line(natural=True, ta="justify", gaps=[1])), (0, 11, 0)),
            (self.page({**head, "rows": [1]}), (0, 11, 0)),
            (self.page({"c": ["rule"], "r": 1, "t": 1, "w": 1, "h": 1, "runs": []}), (0, 11, 0)),
            (self.page(line(), faces={"label": {"font": "Face"}}), (0, 11, 0)),
            (self.page({"s": 0, "runs": []}, styles=[{"c": ["line"]}]), (0, 11, 0)),
            (self.page(line(), styles=[{"c": ["line"]}]), (0, 11, 0)),
        ]
        for payload, expected in cases:
            with self.subTest(payload=payload):
                self.check(payload)
                self.assertEqual(fp.required_renderer(payload), expected)


class PresentationTest(unittest.TestCase):
    """The declaration alone; storage is covered by ContractImportTest."""
    GROUP = {"id": "set", "title": "כותרת", "order": 1}

    def spec(self, presentation, edition_id="edition"):
        return {"id": edition_id, "books": [101, 102], "presentation": presentation}

    def test_valid_declarations(self):
        self.assertIsNone(fp.declared_presentation({"id": "edition", "books": [101]}))
        for value in ({}, {"group": self.GROUP}, {"group": {**self.GROUP, "order": -1}}, {"primaryBooks": [102]},
                      {"firstSide": "left"}, {"group": self.GROUP, "primaryBooks": [101, 102], "firstSide": "right"}):
            with self.subTest(value=value):
                self.assertEqual(fp.declared_presentation(self.spec(value)), value)

    def test_invalid_declarations(self):
        def group(**keys):
            return {"group": {**self.GROUP, **keys}}
        cases = [
            (None, "must be an object"), ([], "must be an object"),
            ({"color": "red"}, "edition edition: unknown key 'color'"),
            ({"group": None}, "needs an id, a title and an order"), ({"group": "set"}, "needs an id"),
            ({"group": {"id": "set", "title": "כותרת"}}, "needs an id, a title and an order"),
            (group(short="ש"), "unknown group key 'short'"),
            (group(id=""), "non-empty strings"), (group(id=1), "non-empty strings"),
            (group(title=None), "non-empty strings"),
            (group(order="1"), "order must be an integer"), (group(order=1.0), "order must be an integer"),
            (group(order=True), "order must be an integer"), (group(order=1 << 63), "order must be an integer"),
            *(({"primaryBooks": books}, "distinct books of the edition")
              for books in (None, [], 101, [103], [101, 101], ["101"], [True], [101.0], [[101]])),
            *(({"firstSide": side}, "firstSide must be one of") for side in (None, "", "Right", "center", 1, [])),
        ]
        for value, message in cases:
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, message):
                fp.declared_presentation(self.spec(value))

    def test_a_group_has_one_title_and_distinct_places(self):
        def check(*groups):
            fp.check_groups({str(i): self.spec({"group": group} if group else {}, str(i)) for i, group in enumerate(groups)})
        check(self.GROUP, {**self.GROUP, "order": 2}, None, {"id": "other", "title": "אחר", "order": 1})
        with self.assertRaisesRegex(ValueError, "group 'set' declare different titles"):
            check(self.GROUP, {**self.GROUP, "order": 2, "title": "כותרת אחרת"})
        with self.assertRaisesRegex(ValueError, "group 'set' declare the order 1"):
            check(self.GROUP, None, self.GROUP)


class RunTextTest(unittest.TestCase):
    def problem(self, printed, official, differs=False):
        return fp.run_text_problem(fp.WORD.findall(printed), fp.WORD.findall(official), differs)

    def test_letters_ignore_marks_punctuation_and_final_forms(self):
        self.assertEqual(fp.letters("שָׁל֖וֹם,"), fp.letters("שלומ"))
        self.assertEqual(fp.letters("שׁל"), fp.letters("שׁל"))
        self.assertEqual(fp.letters("רש״י"), "רשי")
        self.assertEqual(fp.letters("על־ידי"), "עלידי")
        self.assertNotEqual(fp.letters("אב"), fp.letters("אבג"))

    def test_only_the_outer_words_may_be_fragments(self):
        for printed, official in (("שלום רב לכם", "ושלום רב לכםאל"), ("לו", "שלום"), (", רב", "שלום, רב"),
                                  ("שלום ⁠ לכם", "שלום רב לכם"), ("⁠", "שלום"), ("של⁠ום", "שלום")):
            with self.subTest(printed):
                self.assertIsNone(self.problem(printed, official))
        for printed, official in (("שלום רב", "שלוםא רב"), ("שלום רב", "שלום ורב"), ("א ב ג", "א בב ג"),
                                  ("לוא", "שלום"), ("שלום", "של")):
            with self.subTest(printed=printed, official=official):
                self.assertIn("differs", self.problem(printed, official))

    def test_punctuation_alone_is_a_fragment_only_of_the_word_that_has_it(self):
        for printed, official in ((", רב", "שלום, רב"), ("שלום (", "שלום (רב)"), ("–", "–"), ("– רב", "— רב"),
                                  ("שלום – רב", "שלום — רב"), ("־", "כל־הארץ"), (",", "שלום,"), ("״", "רש״י"),
                                  ("\u2060, רב", "שָׁלוֹם, רב"), ("שלום ⁠", "שלום רב")):
            with self.subTest(printed=printed, official=official):
                self.assertIsNone(self.problem(printed, official))
        for printed, official in (("– רב", "שלום רב"), ("שלום –", "שלום רב"), ("–", "שלום"), (", רב", ",שלום רב"),
                                  ("שלום )", "שלום (רב)"), ("א – ב", "א רב ב"), ("רב", "–")):
            with self.subTest(printed=printed, official=official):
                self.assertIn("differs", self.problem(printed, official))
        # The anchor that declares the difference is then the valid one.
        self.assertIsNone(self.problem("–", "שלום", True))

    def test_a_declared_difference_must_differ(self):
        self.assertIn("equals", self.problem("שָׁלום, רב", "שלומ רב", True))
        for printed, official in (("ת״ש", "תא שמע"), ("אמר", "אמרו"), ("אב ג", "א בג"), ("על ידי", "על־ידי"), ("א", "")):
            with self.subTest(printed):
                self.assertIsNone(self.problem(printed, official, True))


@unittest.skipIf(v2.zstandard is None, "zstandard is required for format 2")
class ContractImportTest(unittest.TestCase):
    def setUp(self):
        self.fixture = v2.FormatTwoTest()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.db, self.spec = self.fixture.db, self.fixture.spec
        self.spec["recipe"].update(renderer="0.11.0", fonts={"Face-Regular.ttf": "a" * 64})
        self.db.execute("UPDATE line SET content=? WHERE id=1002", (LINE,))
        # A book no page depends on, for targets.
        self.db.execute("INSERT INTO book VALUES (300,'ספר היעד',33)")
        self.db.executemany("INSERT INTO line VALUES (?,300,?,?,?)", [
            (3001, 0, "א א", "א"), (3002, 1, "א ב", "ב"), (3003, 2, "א ב", "ג"), (3004, 3, None, "ד")])
        self.db.commit()

    def record(self, *runs, **keys):
        """One page: runs on the second line of the base book."""
        payload = {"v": 1, "tract": "כרך", "page": "א", "w": 600, "h": 900, "boldEm": 1, "leadEm": 1,
                   "srcs": [{"ref": "תשובה א ב", "title": BOOK, "lineIndex": 1},
                            {"ref": "א א", "title": "ספר היעד", "lineIndex": 99}],
                   "els": [{"c": ["line", "t"], "runs": [["כיצד", [], [0, 0, 1]], *map(list, runs)]}], **keys}
        return {"payload": payload, "coverage": [v2.source(101, BOOK, 1, [LINE])]}

    def verify(self, record, exact_text=True):
        return fp.verify_page_v2(self.db, record, {101, 102}, exact_text=exact_text)

    def publish(self, *records):
        self.fixture.artifact(list(records))
        return self.fixture.sync()[0]

    def receipt(self):
        return json.loads(self.db.execute("SELECT recipeJson FROM fixed_page_edition").fetchone()[0])["reviewedArtifact"]

    # ── anchors ───────────────────────────────────────────────────────────────
    def test_a_four_part_anchor_counts_print_and_source_apart(self):
        for run in (["כ״מ", [], [0, 0, 2, 1]], ["אז ועתה", [], [0, 2, 1, 2]], ["ועוד", [], [0, 4, 0, 1]],
                    ["נא", [], [0, 3, 1, 1]], ["ועוד", [], [0, 0, 0, 1]]):
            with self.subTest(run=run):
                self.verify(self.record(run))

    def test_a_source_range_beyond_sqlite_integers_is_refused(self):
        for first, last in ((1, 1 << 63), (1 << 63, 1 << 63), (10 ** 400, 10 ** 400)):
            with self.subTest(first=first), self.assertRaisesRegex(ValueError, "Invalid source range"):
                record = self.record()
                record["coverage"][0].update(firstLine=first, lastLine=last)
                self.verify(record)

    def test_count_and_bounds_problems_are_always_errors(self):
        cases = [
            (["א ב", [], [0, 0, 2, 1]], "run 1, line 1 .*the run has 2 words but its anchor names 1"),
            (["א", [], [0, 3, 2, 1]], r"anchor words 3\.\.4 exceed the line's 4 words"),
            (["א", [], [0, 5, 0, 1]], "anchor position 5 exceeds the line's 4 words"),
            (["א", [], [0, 0, 1, 0]], "nText of at least 1"),
            (["א", [], [0, 0, -1, 1]], "nText of at least 1"),
            (["א", [], [0, 0, True, 1]], "nText"),
            (["א", [], [0, 0, 1, 1, 1]], "nText"),
            (["א", [], [0, 0, 0]], "nWords of at least 1"),
            (["א", [], [2, 0, 0, 1]], "missing page source"),
            (["  ", [], [0, 0, 0, 1]], "no source classification"),
        ]
        for run, message in cases:
            for exact in (False, True):
                with self.subTest(run=run, exact=exact), self.assertRaisesRegex(ValueError, message):
                    self.verify(self.record(run), exact)

    def test_text_problems_warn_on_request_and_fail_an_exact_edition(self):
        for run, message in ((["אומרת", [], [0, 2, 1]], "differs from its anchored words"),
                             (["אוֹמֵר", [], [0, 2, 1, 1]], "declares a difference")):
            with self.subTest(message):
                record, output = self.record(run), io.StringIO()
                with contextlib.redirect_stdout(output):
                    self.verify(record, False)
                    self.assertEqual(output.getvalue(), "")
                    with mock.patch.object(fp.SourceInputs, "check_run_text", True):
                        self.verify(record, False)
                self.assertRegex(output.getvalue(), f"^::warning::Page .*run 1, line 1 .*{message}")
                with self.assertRaisesRegex(ValueError, message):
                    self.verify(record)

    def test_a_reference_mark_has_no_anchor(self):
        for extra in ([None], [None, 1]):
            with self.subTest(extra=extra):
                self.verify(self.record(["א", ["mk"], *extra]))
        for anchor in ([0, 3, 1], [0, 3, 1, 1], [0, 0, 0, 1]):
            for exact in (False, True):
                with self.subTest(anchor=anchor, exact=exact), self.assertRaisesRegex(ValueError, "mk run must be null"):
                    self.verify(self.record(["אנא", ["mk"], anchor]), exact)

    # ── references of anchored sources ────────────────────────────────────────
    def test_the_ref_of_an_anchored_source_is_its_lines(self):
        record = self.record(["מתודין", [], [0, 1, 1]])
        for ref in ("תשובה א ב", ""):
            with self.subTest(ref=ref):
                record["payload"]["srcs"][0]["ref"] = ref
                self.verify(record)
        # A source no run is anchored to is not compared.
        record["payload"]["srcs"].append({"ref": "ת ת", "title": BOOK, "lineIndex": 1})
        self.verify(record)
        record["payload"]["srcs"][0]["ref"] = "א א"
        message = "^Page כרך א, source 0: ref 'א א' differs from the reference 'תשובה א ב' of line 1 of"
        with self.assertRaisesRegex(ValueError, message):
            self.verify(record)
        with self.assertRaisesRegex(ValueError, message):
            fp.verify_page_v2(self.db, record, {101, 102}, exact_text=True, wrong_refs=[])
        wrong = []
        fp.verify_page_v2(self.db, record, {101, 102}, wrong_refs=wrong)
        self.assertEqual(len(wrong), 1, "one problem for a source, whatever the number of its runs")

    def test_a_line_without_a_reference_takes_only_an_empty_ref(self):
        self.db.execute("UPDATE line SET heRef=NULL WHERE id=1002")
        record = self.record()
        with self.assertRaisesRegex(ValueError, "ref 'תשובה א ב' differs from the reference ''"):
            self.verify(record)
        record["payload"]["srcs"][0]["ref"] = ""
        self.verify(record)

    def test_wrong_refs_are_one_warning_for_an_edition_and_fail_an_exact_one(self):
        records = [self.record() for _ in range(7)]
        for i, record in enumerate(records):
            record["payload"]["page"] = str(i)
            record["payload"]["srcs"][0]["ref"] = "ת ת"
        self.fixture.artifact(records)
        report, warnings = self.warnings()
        self.assertEqual((report["needsBuild"], len(warnings)), (False, 1))
        self.assertRegex(warnings[0], "^::warning::Edition rambam-teshuva: 7 anchored page sources have a ref")
        self.assertEqual(warnings[0].count("differs from the reference"), 5)
        self.spec["exactText"] = True
        with self.assertRaisesRegex(ValueError, "Page כרך 0, source 0: ref 'ת ת' differs"):
            self.fixture.sync()
        for record in records:
            record["payload"]["srcs"][0]["ref"] = "תשובה א ב"
        self.fixture.artifact(records)
        report, warnings = self.warnings()
        self.assertEqual((report["needsBuild"], warnings), (False, []))

    # ── targets ───────────────────────────────────────────────────────────────
    def test_a_target_names_one_line_and_is_not_a_dependency(self):
        record = self.record(["מראה מקום", [], None, 1], ["א", ["mk"], None, 1], ["מתודין", [], [0, 1, 1], 1])
        del record["payload"]["srcs"][1]["lineIndex"]
        self.assertFalse(self.publish(record)["needsBuild"])
        self.assertEqual(self.receipt()["requiredRenderer"], "0.11.0")
        self.assertEqual({row[0] for row in self.db.execute("SELECT bookId FROM fixed_page_dependency")}, {101, 102})
        # A change in the target's book leaves the edition ready.
        self.db.execute("UPDATE book SET contentHash=34 WHERE id=300")
        self.db.execute("UPDATE line SET heRef='א ג' WHERE id=3001")
        self.assertFalse(self.fixture.sync()[0]["needsBuild"])

    def test_invalid_targets(self):
        def change(**keys):
            return lambda r: r["payload"]["srcs"][1].update(keys)
        cases = [
            (2, None, "index into the page's srcs"), (-1, None, "index into"), (True, None, "index into"),
            (None, None, "index into"), (1.0, None, "index into"),
            (1, lambda r: r["payload"]["srcs"][1].pop("title"), "needs a title and a ref"),
            (1, change(ref=""), "needs a title and a ref"),
            (1, change(title="אין כזה"), "element 0, run 1: target book 'אין כזה' is missing"),
            (1, change(ref="ת ת"), "target 'ת ת' is missing from"),
            (1, change(ref="א ב"), "target 'א ב' is not unique"),
            (1, change(lineIndex="0"), "source line index"),
        ]
        for target, edit, message in cases:
            with self.subTest(target=target, message=message):
                record = self.record(["א", ["mk"], None, target])
                if edit:
                    edit(record)
                with self.assertRaisesRegex(ValueError, message):
                    self.verify(record)
        with self.assertRaisesRegex(ValueError, "no target"):
            self.verify(self.record([" ", [], None, 1]))
        self.db.execute("INSERT INTO book VALUES (301,'ספר היעד',1)")
        with self.assertRaisesRegex(ValueError, "target book 'ספר היעד' is not unique"):
            self.verify(self.record(["א", ["mk"], None, 1]))

    def warnings(self, *args, **kwargs):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            report = self.fixture.sync(*args, **kwargs)
        return report[0], [line for line in output.getvalue().splitlines() if line.startswith("::warning::")]

    def test_a_reverified_artifact_warns_about_lost_targets_and_stays(self):
        record = self.record(*([f"א{i}", ["mk"], None, 1] for i in range(7)))
        self.publish(record)
        self.assertEqual(self.warnings()[1], [])
        before = self.db.execute("SELECT * FROM fixed_page_page").fetchall()
        self.db.execute("DELETE FROM line WHERE id=3001")
        # The library restamps a source book whose signed inputs did not change.
        self.db.execute("UPDATE book SET contentHash=12 WHERE id=101")
        report, warnings = self.warnings()
        self.assertFalse(report["needsBuild"])
        self.assertEqual(len(warnings), 1)
        self.assertRegex(warnings[0], "^::warning::Edition rambam-teshuva: 7 run targets .* the pages are kept")
        self.assertEqual(warnings[0].count("is missing from 'ספר היעד'"), 5)
        self.assertIn("Page כרך א, element 0, run 1: target 'א א'", warnings[0])
        self.assertEqual(self.db.execute("SELECT * FROM fixed_page_page").fetchall(), before)
        self.assertEqual(self.warnings()[1], [], "an unchanged library is not verified again")
        # A whole missing book, and a reference that is no longer unique, are treated alike.
        for statement, problem in (("UPDATE line SET heRef='א א' WHERE id IN (3002,3003)", "target 'א א' is not unique"),
                                   ("UPDATE book SET title='שם חדש' WHERE id=300", "target book 'ספר היעד' is missing")):
            with self.subTest(problem):
                self.db.execute(statement)
                self.db.execute("UPDATE book SET contentHash=contentHash+1 WHERE id=101")
                report, warnings = self.warnings()
                self.assertEqual((report["needsBuild"], len(warnings)), (False, 1))
                self.assertIn(problem, warnings[0])

    def test_a_first_or_revised_artifact_fails_on_a_missing_target(self):
        self.db.execute("DELETE FROM line WHERE id=3001")
        self.db.commit()
        with self.assertRaisesRegex(ValueError, "target 'א א' is missing"):
            self.publish(self.record(["א", ["mk"], None, 1]))
        self.assertEqual(self.fixture.pages(self.db), 0)
        self.assertFalse(self.publish(self.record())["needsBuild"])
        # Other bytes for an imported edition were never checked.
        with self.assertRaisesRegex(ValueError, "target 'א א' is missing"):
            self.publish(self.record(["א", ["mk"], None, 1]))

    def test_malformed_targets_and_changed_sources_still_fail_a_reverified_artifact(self):
        with self.assertRaisesRegex(ValueError, "index into"):
            fp.verify_page_v2(self.db, self.record(["א", ["mk"], None, 9]), {101, 102}, lost_targets=[])
        self.publish(self.record(["א", ["mk"], None, 1]))
        self.db.execute("DELETE FROM line WHERE id=3001")
        self.db.execute("UPDATE line SET content='נוסח אחר' WHERE id=1002")
        self.db.execute("UPDATE book SET contentHash=12 WHERE id=101")
        report, warnings = self.warnings()
        self.assertEqual((report["needsBuild"], warnings), (True, []))

    def release(self, directory="fetched"):
        """Move the registry artifact into a fetched release asset, and pin it."""
        artifact = self.fixture.base / self.spec.pop("artifact")
        decoded = artifact.read_bytes()
        artifact.unlink()
        data = zstandard.ZstdCompressor().compress(decoded)
        name = f"{self.spec['id']}.json.zst"
        (self.fixture.base / directory).mkdir(exist_ok=True)
        (self.fixture.base / directory / name).write_bytes(data)
        self.spec["releaseAsset"] = {
            "repo": "Otzaria/editions", "tag": "set-1", "name": name, "sha256": hashlib.sha256(data).hexdigest(),
            "bytes": len(data), "decodedSha256": hashlib.sha256(decoded).hexdigest(),
            "inputHash": json.loads(decoded)["inputHash"]}
        return self.fixture.base / directory

    def test_both_registries_vouch_for_the_exact_asset_in_a_new_database(self):
        self.fixture.artifact([self.record(["א", ["mk"], None, 1])])
        fetched = self.release()
        self.db.execute("DELETE FROM line WHERE id=3001")
        self.db.commit()
        pin = self.spec["releaseAsset"]

        def sync(previous, **directories):
            output = io.StringIO()
            with contextlib.redirect_stdout(output), self.db:
                report = fp.sync(self.db, {"editions": [self.spec]}, self.fixture.base, {"editions": [previous]},
                                 **directories)
            return report[0]["needsBuild"], output.getvalue()
        unpinned = {key: value for key, value in self.spec.items() if key != "releaseAsset"}
        # An edition that was only registered, or whose asset was replaced, was never imported with these bytes.
        for previous in (unpinned, {**self.spec, "releaseAsset": {**pin, "sha256": "0" * 64}},
                         {**self.spec, "releaseAsset": None}, {**self.spec, "id": "other"}):
            with self.subTest(previous=previous):
                with self.assertRaisesRegex(ValueError, "target 'א א' is missing"):
                    sync(previous, release_dir=fetched)
                self.assertEqual(self.fixture.pages(self.db), 0)
        # A directory artifact with other bytes, here the same JSON uncompressed, is not the pinned asset.
        built = self.fixture.base / "built"
        built.mkdir()
        (built / f"{self.spec['id']}.json").write_bytes(
            zstandard.ZstdDecompressor().decompress((fetched / pin["name"]).read_bytes()))
        with self.assertRaisesRegex(ValueError, "target 'א א' is missing"):
            sync(self.spec, artifact_dir=built)
        # The release that carried the asset and a key that a past registry held do not matter.
        needs_build, output = sync({**self.spec, "releaseAsset": {**pin, "tag": "set-0"}, "retired": 1},
                                   release_dir=fetched)
        self.assertFalse(needs_build)
        self.assertIn("1 run targets do not name one line", output)

    def test_a_first_import_with_valid_targets_needs_no_pin(self):
        self.fixture.artifact([self.record(["א", ["mk"], None, 1])])
        with self.db:
            report = fp.sync(self.db, {"editions": [self.spec]}, self.fixture.base, {"editions": [self.spec]})
        self.assertFalse(report[0]["needsBuild"])

    # ── edition ───────────────────────────────────────────────────────────────
    def stored(self):
        return json.loads(self.db.execute("SELECT recipeJson FROM fixed_page_edition").fetchone()[0])

    def test_an_unknown_registry_key_is_refused(self):
        self.fixture.artifact([self.record()])
        for key in ("exact_text", "presentations", "fonts", "Artifact"):
            with self.subTest(key=key), self.assertRaisesRegex(
                    ValueError, f"Edition rambam-teshuva: unknown registry key '{key}'"):
                self.fixture.sync(registry={"editions": [{**self.spec, key: True}]})
            self.assertEqual(self.fixture.pages(self.db), 0)
        self.spec.update(emptyPages=[], exactText=False, presentation={}, embedFonts=[], productionReceipt={"any": 1})
        self.assertFalse(self.fixture.sync()[0]["needsBuild"])
        self.assertNotIn("productionReceipt", self.stored())

    def test_the_registries_in_the_tree_pass_the_registry_rules(self):
        for name in ("editions.json", "mikraot-gedolot/registry.json"):
            editions = fp.registry_editions(fp.ROOT / "fixed-pages" / name)
            fp.check_groups(editions)
            for edition, spec in editions.items():
                with self.subTest(registry=name, edition=edition):
                    fp.reject_unknown(spec, fp.EDITION_KEYS, "registry key", edition)
                    fp.validate_recipe(spec)
                    fp.release_asset_pin(spec)
                    fp.declared_fonts(spec)
                    fp.declared_exact_text(spec)

    def test_presentation_is_stored_beside_the_recipe_and_never_rebuilds(self):
        signature = fp.input_state(self.db, self.spec, {})[0]
        self.publish(self.record())
        self.assertNotIn("presentation", self.stored())
        pages = self.db.execute("SELECT * FROM fixed_page_page").fetchall()
        value = {"group": {"id": "set", "title": "כותרת", "order": 1}, "primaryBooks": [101], "firstSide": "right"}
        self.spec["presentation"] = value
        self.assertEqual(fp.input_state(self.db, self.spec, {})[0], signature)
        self.assertFalse(self.fixture.sync()[0]["needsBuild"])
        stored = self.stored()
        self.assertEqual(stored["presentation"], value)
        self.assertNotIn("presentation", stored["recipe"])
        self.assertEqual(self.receipt()["requiredRenderer"], "0.2.0")
        self.assertEqual(self.db.execute("SELECT * FROM fixed_page_page").fetchall(), pages)
        self.db.commit()
        changes = self.db.total_changes
        self.fixture.sync()
        self.assertEqual(self.db.total_changes, changes)
        self.spec["presentation"] = {"unknown": 1}
        with self.assertRaisesRegex(ValueError, "unknown key 'unknown'"):
            self.fixture.sync()
        self.assertEqual(self.stored(), stored)
        del self.spec["presentation"]
        self.fixture.sync()
        self.assertNotIn("presentation", self.stored())

    def test_presentation_does_not_sign_an_edition_with_missing_books(self):
        self.publish(self.record())
        self.db.execute("PRAGMA foreign_keys=OFF")
        self.db.execute("DELETE FROM line WHERE bookId=102")
        self.db.execute("DELETE FROM book WHERE id=102")
        self.db.commit()
        plain = self.fixture.sync()[0]
        self.spec["presentation"] = {"firstSide": "right"}
        self.assertEqual(self.fixture.sync()[0], plain)
        self.assertEqual(self.stored()["presentation"], {"firstSide": "right"})

    def test_group_titles_are_compared_across_the_registry(self):
        def edition(name, title):
            return {**self.spec, "id": name, "artifact": None,
                    "presentation": {"group": {"id": "set", "title": title, "order": len(name)}}}
        self.fixture.sync(registry={"editions": [edition("a", "כותרת"), edition("bb", "כותרת")]})
        with self.assertRaisesRegex(ValueError, "different titles"):
            self.fixture.sync(registry={"editions": [edition("a", "כותרת"), edition("bb", "אחרת")]})

    def test_exact_text_is_outside_the_signature_and_reverifies_the_pages(self):
        record = self.record(["אומרת", [], [0, 2, 1]])
        signature = fp.input_state(self.db, self.spec, {})[0]
        self.assertFalse(self.publish(record)["needsBuild"])
        self.assertNotIn("exactText", self.receipt())
        self.spec["exactText"] = True
        self.assertEqual(fp.input_state(self.db, self.spec, {})[0], signature)
        with self.assertRaisesRegex(ValueError, "differs from its anchored words"):
            self.fixture.sync()
        self.publish(self.record(["אומר", [], [0, 2, 1]]))
        self.assertIs(self.receipt()["exactText"], True)
        self.db.commit()
        changes = self.db.total_changes
        self.fixture.sync()
        self.assertEqual(self.db.total_changes, changes)
        del self.spec["exactText"]
        self.fixture.sync()
        self.assertNotIn("exactText", self.receipt())

    def test_exact_text_declaration(self):
        for value in (1, "true", None):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "exactText must be"):
                fp.declared_exact_text({"exactText": value, "formatVersion": 2})
        with self.assertRaisesRegex(ValueError, "requires formatVersion 2"):
            fp.declared_exact_text({"exactText": True})

    def test_styles_are_stored_as_given(self):
        record = self.record()
        record["payload"]["styles"] = [{"c": record["payload"]["els"][0].pop("c"), "ta": "right"}]
        record["payload"]["els"][0]["s"] = 0
        self.assertFalse(self.publish(record)["needsBuild"])
        stored = json.loads(self.fixture.decode(self.db.execute("SELECT payload FROM fixed_page_page").fetchone()[0]))
        self.assertEqual(stored, record["payload"])

    def test_a_page_with_faces_uses_pinned_fonts_only(self):
        faces = {"label": {"font": "Face-Regular", "size": 0.9}}
        self.assertFalse(self.publish(self.record(faces=faces, fonts={"square": "label", "title": "Face-Regular"}))["needsBuild"])
        line = {"c": ["line"], "runs": [["א", [], None]]}
        cases = [
            self.record(faces={"label": {"font": "Other"}}),
            self.record(faces=faces, fonts={"square": "Other"}),
            self.record(faces=faces, styles=[{"fonts": {"rashi": "Other"}}]),
            self.record(faces=faces),
        ]
        cases[2]["payload"]["els"].append({**line, "s": 0})
        cases[3]["payload"]["els"].append({**line, "fonts": {"rashi": "Other"}})
        for record in cases:
            with self.subTest(record=record["payload"]), self.assertRaisesRegex(
                    ValueError, r"Page כרך א: fonts \['Other'\] are not pinned"):
                self.publish(record)
        # Without faces a name keeps its earlier, looser meaning.
        self.assertFalse(self.publish(self.record(fonts={"square": "Other"}))["needsBuild"])

    def test_faces_may_request_an_embedded_font_that_is_the_bold_of_another(self):
        files = {"Face-Regular.ttf": b"regular", "Face-Bold.ttf": b"bold"}
        (self.fixture.base / "fonts").mkdir()
        for name, data in files.items():
            (self.fixture.base / "fonts" / name).write_bytes(data)
        self.spec["recipe"]["fonts"] = {name: hashlib.sha256(data).hexdigest() for name, data in files.items()}
        self.spec["embedFonts"] = [{"file": "Face-Regular.ttf", "license": "OFL-1.1", "bold": "Face-Bold.ttf"},
                                   {"file": "Face-Bold.ttf", "license": "OFL-1.1"}]
        for keys in ({"faces": {"label": {"font": "Face-Bold", "size": 0.9}}},
                     {"faces": {"label": {"font": "Face-Regular"}}, "fonts": {"title": "Face-Bold"}}):
            with self.subTest(keys):
                self.assertFalse(self.publish(self.record(**keys))["needsBuild"])
                self.assertEqual(self.receipt()["requiredRenderer"], "0.11.0")
        with self.assertRaisesRegex(ValueError, r"fonts \['Face-Light'\] are not pinned"):
            self.publish(self.record(faces={"label": {"font": "Face-Light"}}))

    def test_lppl_fonts_may_be_embedded(self):
        self.spec["embedFonts"] = [{"file": "Face-Regular.ttf", "license": "LPPL-1.3c"}]
        self.assertEqual(fp.declared_fonts(self.spec), {"Face-Regular": ("Face-Regular.ttf", None)})

    # ── links ─────────────────────────────────────────────────────────────────
    def link_tables(self):
        self.db.executescript("""
            CREATE TABLE connection_type(id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE);
            CREATE TABLE link(id INTEGER PRIMARY KEY, sourceBookId INTEGER, targetBookId INTEGER, sourceLineId INTEGER,
                targetLineId INTEGER, targetLineIndex INTEGER, connectionTypeId INTEGER);
            INSERT INTO connection_type VALUES (1,'EIN_MISHPAT'),(2,'MESORAT_HASHAS'),(3,'COMMENTARY');
            INSERT INTO book VALUES (400,'ספר אחר',44);
            INSERT INTO line VALUES (4001,400,0,'א א','ה');
            INSERT INTO link VALUES (1,101,300,1001,3001,0,1),(2,300,101,3004,1002,1,2),(3,101,300,1001,3002,1,3),
                (4,300,400,3001,4001,0,1);
        """)
        self.spec["recipe"]["links"] = ["EIN_MISHPAT", "MESORAT_HASHAS"]

    def state(self):
        return fp.input_state(self.db, self.spec, {})[0]

    def test_links_sign_the_declared_types_by_title_and_reference(self):
        plain = self.state()
        self.link_tables()
        links = self.spec["recipe"].pop("links")
        self.assertEqual(self.state(), plain, "contract 3 without links is unchanged")
        self.spec["recipe"]["links"] = links
        signed = self.state()
        self.assertNotEqual(signed, plain)
        unsigned = [
            "UPDATE link SET id=id+100", "UPDATE link SET targetLineIndex=7",
            "UPDATE line SET lineIndex=lineIndex+5 WHERE bookId=300",
            "UPDATE line SET content='אחר' WHERE bookId=300",
            "UPDATE link SET targetLineId=3004 WHERE id=3", "DELETE FROM link WHERE id=3",
            "DELETE FROM link WHERE id=4",
            "UPDATE connection_type SET id=id+10; UPDATE link SET connectionTypeId=connectionTypeId+10",
            "INSERT INTO link SELECT 9,sourceBookId,targetBookId,sourceLineId,targetLineId,targetLineIndex,connectionTypeId "
            "FROM link WHERE id=1; DELETE FROM link WHERE id=1",
        ]
        changed = [
            "DELETE FROM link WHERE id=1", "DELETE FROM link WHERE id=2", "UPDATE link SET connectionTypeId=2 WHERE id=1",
            "UPDATE link SET targetLineId=3002 WHERE id=1", "UPDATE link SET sourceLineId=1002 WHERE id=1",
            "UPDATE line SET heRef='ב ב' WHERE id=3001", "UPDATE book SET title='שם חדש' WHERE id=300",
            "UPDATE link SET connectionTypeId=1 WHERE id=3", "INSERT INTO link VALUES (9,102,300,2001,3001,0,1)",
        ]
        for statements, expected in ((unsigned, True), (changed, False)):
            for statement in statements:
                with self.subTest(statement):
                    self.db.execute("SAVEPOINT change")
                    for part in statement.split(";"):
                        self.db.execute(part)
                    self.assertEqual(self.state() == signed, expected)
                    self.db.execute("ROLLBACK TO change")
                    self.db.execute("RELEASE change")

    def test_a_changed_link_requires_a_rebuild(self):
        self.link_tables()
        self.assertFalse(self.publish(self.record())["needsBuild"])
        self.db.execute("UPDATE link SET targetLineId=3002 WHERE id=3")
        self.assertFalse(self.fixture.sync()[0]["needsBuild"])
        self.db.execute("UPDATE link SET targetLineId=3002 WHERE id=1")
        self.assertTrue(self.fixture.sync()[0]["needsBuild"])

    def test_invalid_links(self):
        with self.assertRaisesRegex(ValueError, "require a library with link"):
            self.spec["recipe"]["links"] = ["EIN_MISHPAT"]
            self.state()
        self.link_tables()
        for value in (None, [], "EIN_MISHPAT", ["EIN_MISHPAT", "EIN_MISHPAT"], [""], [1], [["EIN_MISHPAT"]]):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "array of distinct connection types"):
                self.spec["recipe"]["links"] = value
                self.state()
        self.spec["recipe"]["links"] = ["EIN_MISHPAT", "ein_mishpat"]
        with self.assertRaisesRegex(ValueError, r"unknown connection types: \['ein_mishpat'\]"):
            self.state()
        self.spec["recipe"]["links"] = ["EIN_MISHPAT"]
        for contract in (2, None):
            with self.subTest(contract=contract), self.assertRaisesRegex(ValueError, "links require contract 3"):
                self.spec["recipe"].pop("contract", None)
                if contract:
                    self.spec["recipe"]["contract"] = contract
                fp.validate_recipe(self.spec)

    # ── notes ─────────────────────────────────────────────────────────────────
    def note_table(self):
        self.db.executescript("""
            CREATE TABLE line_note(lineId INTEGER NOT NULL, noteIndex INTEGER NOT NULL, charPos INTEGER NOT NULL,
                hasMarker INTEGER NOT NULL, body TEXT NOT NULL, PRIMARY KEY (lineId, noteIndex)) WITHOUT ROWID;
            INSERT INTO line_note VALUES (1001,0,2,1,'הערה'),(1001,1,3,0,'שנייה'),(3001,0,0,1,'של ספר אחר');
        """)
        self.spec["recipe"]["notes"] = True

    def test_notes_sign_the_notes_of_the_declared_books(self):
        plain = self.state()
        self.note_table()
        del self.spec["recipe"]["notes"]
        self.assertEqual(self.state(), plain, "contract 3 without notes is unchanged")
        self.spec["recipe"]["notes"] = True
        signed = self.state()
        self.assertNotEqual(signed, plain)
        for statement, expected in (
                ("UPDATE line_note SET body='אחרת' WHERE lineId=3001", True),
                ("DELETE FROM line_note WHERE lineId=3001", True),
                ("UPDATE line_note SET body='אחרת' WHERE lineId=1001 AND noteIndex=0", False),
                ("UPDATE line_note SET charPos=1 WHERE lineId=1001 AND noteIndex=0", False),
                ("UPDATE line_note SET hasMarker=1 WHERE lineId=1001 AND noteIndex=1", False),
                ("UPDATE line_note SET lineId=1002 WHERE lineId=1001", False),
                ("DELETE FROM line_note WHERE lineId=1001 AND noteIndex=1", False),
                ("INSERT INTO line_note VALUES (1002,0,0,1,'חדשה')", False)):
            with self.subTest(statement):
                self.db.execute("SAVEPOINT change")
                self.db.execute(statement)
                self.assertEqual(self.state() == signed, expected)
                self.db.execute("ROLLBACK TO change")
                self.db.execute("RELEASE change")
        self.db.execute("UPDATE line_note SET lineId=lineId+7000")
        self.db.execute("UPDATE line SET id=id+7000")
        self.assertEqual(self.state(), signed, "line IDs may change between builds")

    def test_a_changed_note_requires_a_rebuild(self):
        self.note_table()
        self.assertFalse(self.publish(self.record())["needsBuild"])
        self.db.execute("UPDATE line_note SET body='אחרת' WHERE lineId=1001 AND noteIndex=0")
        self.assertTrue(self.fixture.sync()[0]["needsBuild"])

    def test_invalid_notes(self):
        self.spec["recipe"]["notes"] = True
        with self.assertRaisesRegex(ValueError, "require a library with a line_note table"):
            self.state()
        for value in (None, False, 1, "true", []):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "notes must be true"):
                self.spec["recipe"]["notes"] = value
                fp.validate_recipe(self.spec)
        self.spec["recipe"]["notes"] = True
        for contract in (2, None):
            with self.subTest(contract=contract), self.assertRaisesRegex(ValueError, "notes require contract 3"):
                self.spec["recipe"].pop("contract", None)
                if contract:
                    self.spec["recipe"]["contract"] = contract
                fp.validate_recipe(self.spec)

    # ── scale ─────────────────────────────────────────────────────────────────
    def page_of(self, count):
        """One element of `count` anchored and targeted words, with a gap at every space."""
        words = [f"מלה{i}" for i in range(count)]
        self.db.execute("UPDATE line SET content=? WHERE id=1002", (" ".join(words),))
        runs, gaps, at = [], [], 0
        for i, word in enumerate(words):
            runs += [[word, [], [0, i, 1], 1], [" ", []]]
            at += len(word)
            gaps.append(at)
            at += 1
        record = self.record()
        record["payload"].update(styles=[{"c": ["line", "t"], "ta": "justify", "natural": True}],
                                 els=[{"s": 0, "gaps": gaps, "runs": runs}])
        record["coverage"] = [v2.source(101, BOOK, 1, [" ".join(words)])]
        return record

    def test_verification_is_linear_in_the_runs(self):
        statements, calls = [], []
        letters = fp.letters
        with mock.patch.object(fp, "letters", side_effect=lambda word: calls.append(1) or letters(word)):
            for count in (1000, 4000):
                record = self.page_of(count)
                calls.clear()
                statements.clear()
                self.db.set_trace_callback(statements.append)
                started = time.perf_counter()
                self.verify(record)
                elapsed = time.perf_counter() - started
                self.db.set_trace_callback(None)
                self.assertEqual(len(calls), 2 * count)
                self.assertLess(len(statements), 20, "queries must not grow with the runs")
                # Far above a linear pass on a slow machine, far below a quadratic one.
                self.assertLess(elapsed, 5)


if __name__ == "__main__":
    unittest.main()
