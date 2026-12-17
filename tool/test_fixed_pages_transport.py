"""Compressed transport preserves format-1 pages and transactional import behavior."""
import hashlib
import json
import unittest
from unittest import mock

import zstandard

import fixed_pages as fp
import test_fixed_pages as fixtures


class CompressedArtifactTest(unittest.TestCase):
    def setUp(self):
        self.fixture = fixtures.FixedPagesTest()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)

    def compressed_artifact(self):
        artifact = self.fixture.artifact()
        path = self.fixture.base / "reviewed.json.zst"
        path.write_bytes(zstandard.ZstdCompressor().compress(fp.canonical(artifact).encode()))
        self.fixture.spec["artifact"] = path.name
        return path, artifact

    def test_compressed_import_and_unchanged_reuse_preserve_payload(self):
        path, artifact = self.compressed_artifact()
        self.assertFalse(self.fixture.sync()[0]["needsBuild"])
        payload, = self.fixture.db.execute("SELECT payload FROM fixed_page_page").fetchone()
        self.assertEqual(json.loads(payload), artifact["pages"][0]["payload"])
        recipe = json.loads(self.fixture.db.execute("SELECT recipeJson FROM fixed_page_edition").fetchone()[0])
        self.assertEqual(recipe["reviewedArtifact"]["sha256"], hashlib.sha256(path.read_bytes()).hexdigest())
        changes = self.fixture.db.total_changes
        self.assertFalse(self.fixture.sync()[0]["needsBuild"])
        self.assertEqual(changes, self.fixture.db.total_changes)

    def test_compressed_directory_artifact_is_discovered(self):
        path, _ = self.compressed_artifact()
        directory = self.fixture.base / "artifacts"
        directory.mkdir()
        compressed = directory / (self.fixture.spec["id"] + ".json.zst")
        path.rename(compressed)
        self.assertFalse(fp.sync(self.fixture.db, self.fixture.registry, self.fixture.base,
                                 artifact_dir=directory)[0]["needsBuild"])

    def test_two_directory_artifacts_are_rejected(self):
        directory = self.fixture.base / "artifacts"
        directory.mkdir()
        for suffix in (".json", ".json.zst"):
            (directory / (self.fixture.spec["id"] + suffix)).write_bytes(b"ambiguous")
        with self.assertRaisesRegex(ValueError, "Multiple artifact"):
            fp.sync(self.fixture.db, self.fixture.registry, self.fixture.base, artifact_dir=directory)

    def test_decoded_transport_limit_is_enforced(self):
        path, _ = self.compressed_artifact()
        with mock.patch.object(fp, "MAX_ARTIFACT_BYTES", 10):
            with self.assertRaisesRegex(ValueError, "decoded bytes"):
                fp.read_artifact(path, None)

    def test_exact_gpl_font_license_expressions_are_accepted(self):
        for license in ("GPL-2.0-only", "GPL-2.0-only WITH Font-exception-2.0"):
            with self.subTest(license=license):
                spec = {"id": "font", "recipe": {"fonts": {"Font.ttf": "a" * 64}},
                        "embedFonts": [{"file": "Font.ttf", "license": license}]}
                self.assertEqual(fp.declared_fonts(spec), {"Font": ("Font.ttf", None)})


if __name__ == "__main__":
    unittest.main()
