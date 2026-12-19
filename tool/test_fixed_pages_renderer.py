"""The renderer an edition's pages need (reviewedArtifact.requiredRenderer) and the recipe's renderer pin."""
import base64
import copy
import json
import unittest

import fixed_pages as fp
import test_fixed_pages as fixtures

# 10x2 pixels, rows byte-aligned with zero padding: one ink span per row.
BITS = base64.b64encode(b"\xf0\x00\x0f\xc0").decode()


def diagram(**changes):
    element = {"c": ["diagram"], "l": 10, "t": 10, "w": 20, "h": 10, "runs": [["איור הכלים", []]],
               "diagram": {"w": 10, "h": 2, "bits": BITS, "source": "scan:vilna/1a"}}
    element.update(changes)
    return element


class RendererTest(unittest.TestCase):
    def setUp(self):
        self.fixture = fixtures.FixedPagesTest()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.db = self.fixture.db
        self.spec = self.fixture.spec

    def page(self, version=1, extra=None, **page_keys):
        """The fixture page, with an optional extra element whose single run is reviewed unrestricted."""
        record = self.fixture.record()
        record["payload"].update(v=version, **page_keys)
        if extra is not None:
            record["payload"]["els"].append(extra)
            record["coverage"].append({"element": 1, "run": 0, "textSha256": fp.digest(extra["runs"][0][0]),
                                       "reviewedUnrestricted": True})
        return record

    def publish(self, record, renderer="0.9.0"):
        self.spec["recipe"]["renderer"] = renderer
        self.fixture.artifact([record])
        return self.fixture.sync()[0]

    def required(self):
        row = self.db.execute(
            "SELECT json_extract(recipeJson,'$.reviewedArtifact.requiredRenderer') FROM fixed_page_edition").fetchone()
        return row[0] if row else None

    def pages(self):
        return self.db.execute("SELECT count(*) FROM fixed_page_page").fetchone()[0]

    def test_recipe_renderer_must_pin_a_release(self):
        for value, expected in (("0.9.0", (0, 9, 0)), ("0.10.0", (0, 10, 0)), ("1.0.0+1985f43", (1, 0, 0)),
                                ("0.9.1+build.7-rc", (0, 9, 1))):
            with self.subTest(value=value):
                self.assertEqual(fp.renderer_version(value), expected)
        for value in ("sha-renderer", "v0.9.0", "0.9", "0.9.0-dev.1", "01.9.0", "0.9.0+", 9):
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "Recipe renderer"):
                spec = copy.deepcopy(self.spec)
                spec["recipe"]["renderer"] = value
                fp.validate_recipe(spec)

    def test_a_plain_page_needs_the_base_renderer(self):
        self.assertFalse(self.publish(self.page())["needsBuild"])
        self.assertEqual(self.required(), "0.2.0")

    def test_each_feature_raises_the_requirement_and_defaults_do_not(self):
        cases = [
            ({}, None, "0.2.0"),
            ({"stretch": 1, "rashiEm": 1, "track": 0, "fonts": {}}, None, "0.2.0"),
            ({"stretch": 1.03}, None, "0.4.0"),
            ({"fonts": {"square": "OTVilna-Regular"}}, None, "0.5.0"),
            ({"rashiEm": 0.85}, None, "0.6.0"),
            ({"track": 0.04}, None, "0.7.0"),
            ({}, {"c": ["line"], "fonts": {"rashi": "Mekorot-Medium"}, "runs": [["ציון", []]]}, "0.7.0"),
            ({}, {"c": ["line"], "track": None, "runs": [["ציון", []]]}, "0.2.0"),
            ({}, {"c": ["line"], "track": 0, "runs": [["ציון", []]]}, "0.9.0"),
            ({}, {"c": ["line"], "runs": [["ציון", ["rashi"]]]}, "0.3.0"),
            ({}, {"c": ["line"], "runs": [["ציון \u2060", []]]}, "0.10.0"),
        ]
        for page_keys, extra, expected in cases:
            with self.subTest(page=page_keys, element=extra):
                payload = self.page(extra=extra, **page_keys)["payload"]
                fp.page_runs(payload)
                self.assertEqual(fp.version_text(fp.required_renderer(payload)), expected)
        payload = self.page(version=2, extra=diagram())["payload"]
        fp.page_runs(payload)
        self.assertEqual(fp.version_text(fp.required_renderer(payload)), "0.8.0")

    def test_a_pin_below_the_pages_requirement_is_rejected_without_publishing(self):
        record = self.page(extra={"c": ["line"], "track": 0.1, "runs": [["ציון", []]]})
        with self.assertRaisesRegex(ValueError, "need renderer 0.9.0, but its recipe pins 0.8.0"):
            self.publish(record, renderer="0.8.0")
        self.assertEqual(self.pages(), 0)
        self.assertFalse(self.publish(record, renderer="0.9.0+abc")["needsBuild"])
        self.assertEqual(self.required(), "0.9.0")

    def test_a_rejected_pin_keeps_the_previous_pages_and_requirement(self):
        self.publish(self.page())
        before = self.db.execute("SELECT recipeJson,builtInputHash FROM fixed_page_edition").fetchone()
        with self.assertRaisesRegex(ValueError, "need renderer 0.8.0"):
            self.publish(self.page(version=2, extra=diagram()), renderer="0.7.0")
        self.assertEqual(self.db.execute("SELECT recipeJson,builtInputHash FROM fixed_page_edition").fetchone(), before)
        self.assertEqual(self.pages(), 1)

    def test_diagram_pages_import_as_payload_v2(self):
        self.assertFalse(self.publish(self.page(version=2, extra=diagram()), renderer="0.8.0")["needsBuild"])
        self.assertEqual(self.required(), "0.8.0")
        stored = json.loads(self.db.execute("SELECT payload FROM fixed_page_page").fetchone()[0])
        self.assertEqual(stored["v"], 2)

    def test_invalid_diagrams_are_rejected(self):
        padded = base64.b64encode(b"\xf0\x01\x0f\xc0").decode()
        cases = [
            (1, diagram(), "require page payload v2"),
            (2, diagram(c=["diagram", "line"]), "its own class"),
            (2, diagram(runs=[["  ", []]]), "its own class"),
            (2, diagram(l=90), "placement"),
            (2, diagram(w=0), "placement"),
            (2, diagram(diagram={"w": 10, "h": 2, "bits": padded, "source": "scan"}), "padding"),
            (2, diagram(diagram={"w": 10, "h": 2, "bits": BITS, "source": " "}), "data or source"),
            (2, diagram(diagram={"w": 2000, "h": 1, "bits": BITS, "source": "scan"}), "dimensions"),
            (2, diagram(diagram={"w": 10, "h": 2, "bits": BITS[:-1] + "!", "source": "scan"}), "base64"),
        ]
        for version, element, message in cases:
            with self.subTest(message=message, element=element):
                with self.assertRaisesRegex(ValueError, message):
                    fp.page_runs(self.page(version=version, extra=element)["payload"])
        with self.assertRaisesRegex(ValueError, "Unsupported page format"):
            fp.page_runs(self.page(version=3)["payload"])
        with self.assertRaisesRegex(ValueError, "track"):
            fp.page_runs(self.page(extra={"c": ["line"], "track": "0.1", "runs": [["ציון", []]]})["payload"])

    def test_diagram_spans_follow_the_renderer(self):
        self.assertEqual(fp.diagram_spans({"w": 10, "h": 2, "bits": BITS}), 2)
        self.assertEqual(fp.diagram_spans({"w": 8, "h": 1, "bits": base64.b64encode(b"\xaa").decode()}), 4)

    def test_requirement_survives_an_unchanged_reimport_and_follows_a_changed_artifact(self):
        self.publish(self.page(extra={"c": ["line"], "track": 0.1, "runs": [["ציון", []]]}))
        self.db.commit()
        changes = self.db.total_changes
        self.fixture.sync()
        self.assertEqual(self.db.total_changes, changes)
        self.assertEqual(self.required(), "0.9.0")
        self.fixture.artifact([self.page()])
        self.fixture.sync()
        self.assertEqual(self.required(), "0.2.0")

    def test_a_receipt_without_a_requirement_is_verified_again(self):
        self.publish(self.page(rashiEm=0.9))
        self.db.execute("UPDATE fixed_page_edition SET recipeJson=json_remove(recipeJson,'$.reviewedArtifact.requiredRenderer')")
        self.db.commit()
        self.assertFalse(self.fixture.sync()[0]["needsBuild"])
        self.assertEqual(self.required(), "0.6.0")


if __name__ == "__main__":
    unittest.main()
