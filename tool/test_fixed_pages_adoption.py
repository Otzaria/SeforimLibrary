"""Reviewed private-engine bundles are adopted into fixed-pages/ completely and verifiably."""
import contextlib
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import fixed_pages as fp
import mikraot_gedolot as mg
import private_fixed_page_engine as bridge
import test_fixed_pages_mikraot as conversion

GENESIS, EXODUS = "mikra-genesis-complete", "mikra-exodus-complete"
TOOL = Path(__file__).resolve().parent


def sha(data):
    return hashlib.sha256(data).hexdigest()


def spec_for(edition, engine, font="Font.ttf", font_bytes=b"font", rules=1):
    return {"id": edition, "title": edition, "books": [101], "formatVersion": 1,
            "recipe": {"contract": 3, "generator": engine, "rules": {"rev": rules},
                       "renderer": "0.2.0+" + engine, "fonts": {font: sha(font_bytes)},
                       "pageWidth": 600, "pageHeight": 900},
            "embedFonts": [{"file": font, "license": "OFL-1.1"}]}


class AdoptionTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.base = Path(temporary.name)
        self.root = self.base / "fixed-pages"
        (self.root / "mikraot-gedolot/font-licenses").mkdir(parents=True)
        (self.root / "fonts").mkdir()
        (self.root / "mikraot-gedolot/README.md").write_text("kept\n", encoding="utf-8")
        (self.root / "mikraot-gedolot/LICENSE").write_bytes(b"layout license\n")
        (self.root / "fonts/Unrelated.ttf").write_bytes(b"pre-staged font")
        self.counter = 0
        self.engine = {"repo": bridge.PRIVATE_REPO, "ref": "engine-v1", "sha": "a" * 40}
        self.write_lock(self.engine)
        self.write_active([spec_for(GENESIS, "a" * 40), spec_for(EXODUS, "a" * 40)])

    def write_lock(self, engine):
        (self.root / "private-engine.json").write_bytes(bridge.canonical(engine) + b"\n")

    def write_active(self, editions):
        (self.root / "editions.json").write_bytes(bridge.canonical({"editions": editions}) + b"\n")

    def active(self):
        return fp.registry_editions(json.loads((self.root / "editions.json").read_text("utf-8")))

    def candidate(self, specs, engine=None, artifacts=None, change=None):
        """A bundle shaped like convert_all output, unpacked with its approval receipt."""
        engine = engine or self.engine
        self.counter += 1
        files = {"LICENSE": b"layout license\n", "font-licenses/OFL.txt": b"OFL text\n"}
        editions = []
        for spec in specs:
            spec = {**spec, "artifact": spec["id"] + ".json.zst"}
            data = (artifacts or {}).get(spec["id"], f"{spec['id']} build {self.counter}".encode())
            files[spec["artifact"]] = data
            for entry in spec["embedFonts"]:
                files["fonts/" + entry["file"]] = self.font_bytes[entry["file"]]
            editions.append({"editionId": spec["id"], "artifact": spec["artifact"], "inputHash": f"{self.counter:064x}",
                             "sha256": sha(data), "size": len(data), "pageCount": 1})
        files["registry.json"] = bridge.canonical({"editions": [
            {**s, "artifact": s["id"] + ".json.zst"} for s in specs]}) + b"\n"
        manifest = {"version": 1, "engineCommit": engine["sha"], "approvedBaselineSha256": "0" * 64,
                    "editions": editions,
                    "files": {name: {"sha256": sha(data), "size": len(data)} for name, data in sorted(files.items())}}
        request = {"protocolVersion": 1, "mode": "rebuild", "engine": engine, "libraryCommit": "b" * 40,
                   "requester": {"repo": "Otzaria/SeforimLibrary", "runId": self.counter, "headSha": "b" * 40},
                   "source": {"file": "source.db.zst", "sha256": "c" * 64, "registrySha256": "d" * 64},
                   "editions": sorted(s["id"] for s in specs),
                   "inputHashes": {e["editionId"]: e["inputHash"] for e in editions}}
        if change:
            change(manifest, files, request)
        files["bundle-manifest.json"] = bridge.canonical(manifest) + b"\n"
        request["requestId"] = bridge.request_id(request)
        receipt = {"protocolVersion": 2, "requestId": request["requestId"], "engineCommit": engine["sha"],
                   "files": {name: sha(data) for name, data in files.items()}}
        directory = self.base / f"candidate-{self.counter}"
        for name, data in files.items():
            (directory / name).parent.mkdir(parents=True, exist_ok=True)
            (directory / name).write_bytes(data)
        (directory / "approved-receipt.json").write_bytes(bridge.canonical(receipt) + b"\n")
        return directory, request

    font_bytes = {"Font.ttf": b"font", "New.ttf": b"new font"}

    def snapshot(self):
        return {p.relative_to(self.root).as_posix(): p.read_bytes() for p in self.root.rglob("*") if p.is_file()}

    def persist(self, specs, **options):
        directory, request = self.candidate(specs, **options)
        bridge.persist(self.root, directory, request)
        return request["requestId"]

    def test_first_adoption_writes_a_complete_idempotent_family(self):
        rid = self.persist(list(self.active().values()))
        family = self.root / "mikraot-gedolot"
        self.assertEqual({p.name for p in (family / "reviews").iterdir()}, {rid})
        self.assertEqual(self.active()[GENESIS]["artifact"], "mikraot-gedolot/mikra-genesis-complete.json.zst")
        registry = json.loads((family / "registry.json").read_text("utf-8"))
        self.assertEqual([s["artifact"] for s in registry["editions"]],
                         ["mikra-exodus-complete.json.zst", "mikra-genesis-complete.json.zst"])
        self.assertEqual((self.root / "fonts/Font.ttf").read_bytes(), b"font")
        self.assertFalse((family / "fonts").exists())
        self.assertEqual((family / "README.md").read_text("utf-8"), "kept\n")
        self.assertEqual((self.root / "fonts/Unrelated.ttf").read_bytes(), b"pre-staged font")
        self.assertEqual(bridge.verify_adopted(self.root)["editions"], 2)
        before = self.snapshot()
        directory = self.base / "candidate-1"
        request = json.loads(json.dumps(self._request_of(directory)))
        self.assertEqual(bridge.plan_adoption(self.root, directory, request), {"write": {}, "delete": []})
        self.assertEqual(before, self.snapshot())

    def _request_of(self, directory):
        # Rebuild the request the candidate was made for, from its own receipt and manifest.
        manifest = json.loads((directory / "bundle-manifest.json").read_text("utf-8"))
        receipt = json.loads((directory / "approved-receipt.json").read_text("utf-8"))
        request = {"protocolVersion": 1, "mode": "rebuild", "engine": self.engine, "libraryCommit": "b" * 40,
                   "requester": {"repo": "Otzaria/SeforimLibrary", "runId": 1, "headSha": "b" * 40},
                   "source": {"file": "source.db.zst", "sha256": "c" * 64, "registrySha256": "d" * 64},
                   "editions": sorted(e["editionId"] for e in manifest["editions"]),
                   "inputHashes": {e["editionId"]: e["inputHash"] for e in manifest["editions"]}}
        request["requestId"] = bridge.request_id(request)
        self.assertEqual(request["requestId"], receipt["requestId"])
        return request

    def test_bundle_manifest_must_describe_the_reviewed_bytes(self):
        def font_outside_fonts(manifest, files, request):
            files["Font.ttf"] = files.pop("fonts/Font.ttf")
            manifest["files"]["Font.ttf"] = manifest["files"].pop("fonts/Font.ttf")

        changes = {
            "font path": font_outside_fonts,
            "unlisted": lambda m, f, r: m["files"].pop("LICENSE"),
            "wrong digest": lambda m, f, r: m["files"]["fonts/Font.ttf"].update(sha256="0" * 64),
            "wrong size": lambda m, f, r: m["files"]["registry.json"].update(size=1),
            "input": lambda m, f, r: r["inputHashes"].update({GENESIS: "f" * 64}),
            "engine": lambda m, f, r: m.update(engineCommit="f" * 40),
            "font pin": lambda m, f, r: (f.update({"fonts/Font.ttf": b"other"}),
                                         m["files"]["fonts/Font.ttf"].update(sha256=sha(b"other"))),
        }
        before = self.snapshot()
        for name, change in changes.items():
            with self.subTest(name):
                directory, request = self.candidate([self.active()[GENESIS]], change=change)
                with self.assertRaises(ValueError):
                    bridge.persist(self.root, directory, request)
                self.assertEqual(before, self.snapshot())

    def test_candidate_cannot_rewrite_reviewed_license_texts(self):
        def change(manifest, files, request):
            files["LICENSE"] = b"other terms\n"
            manifest["files"]["LICENSE"] = {"sha256": sha(files["LICENSE"]), "size": len(files["LICENSE"])}
        directory, request = self.candidate([self.active()[GENESIS]], change=change)
        with self.assertRaisesRegex(ValueError, "LICENSE differs"):
            bridge.plan_adoption(self.root, directory, request)

    def test_unreviewed_file_in_candidate_is_rejected(self):
        directory, request = self.candidate([self.active()[GENESIS]])
        (directory / "fonts/Extra.ttf").write_bytes(b"x")
        with self.assertRaisesRegex(ValueError, "changed before import"):
            bridge.plan_adoption(self.root, directory, request)

    def test_adopted_manifest_maps_fonts_to_the_shared_store_and_detects_drift(self):
        rid = self.persist(list(self.active().values()))
        family = self.root / "mikraot-gedolot"
        manifest = json.loads((family / "bundle-manifest.json").read_text("utf-8"))
        self.assertEqual(manifest["paths"], {"fonts/": "../fonts/"})
        self.assertEqual(manifest["files"]["fonts/Font.ttf"]["sha256"], sha(b"font"))
        self.assertNotIn("fonts/Unrelated.ttf", manifest["files"])
        self.assertEqual((family / f"reviews/{rid}/bundle-manifest.json").read_bytes(),
                         (self.base / "candidate-1/bundle-manifest.json").read_bytes())
        tampering = [
            (self.root / "fonts/Font.ttf", b"changed"),
            (family / "mikra-genesis-complete.json.zst", b"changed"),
            (family / "mikra-numbers-complete.json.zst", b"orphan"),
            (family / "reviews/0123/approved-receipt.json", b"{}"),
            (family / "font-licenses/OFL.txt", b"changed"),
        ]
        for path, data in tampering:
            with self.subTest(path.name):
                original = path.read_bytes() if path.exists() else None
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(data)
                with self.assertRaises(ValueError):
                    bridge.verify_adopted(self.root)
                if original is None:
                    path.unlink()
                    with contextlib.suppress(OSError):
                        path.parent.rmdir()
                else:
                    path.write_bytes(original)
                bridge.verify_adopted(self.root)
        (family / f"reviews/{rid}/registry.json").unlink()
        with self.assertRaisesRegex(ValueError, "differs from the bundle manifest"):
            bridge.verify_adopted(self.root)

    def test_partial_rebuild_keeps_live_reviews_and_drops_superseded_ones(self):
        first = self.persist(list(self.active().values()))
        second = self.persist([self.active()[EXODUS]])
        manifest = json.loads((self.root / "mikraot-gedolot/bundle-manifest.json").read_text("utf-8"))
        self.assertEqual(manifest["reviews"], {EXODUS: second, GENESIS: first})
        self.assertEqual((self.root / "mikraot-gedolot/mikra-exodus-complete.json.zst").read_bytes(),
                         b"mikra-exodus-complete build 2")
        bridge.verify_adopted(self.root)
        third = self.persist([self.active()[GENESIS]])
        reviews = {p.name for p in (self.root / "mikraot-gedolot/reviews").iterdir()}
        self.assertEqual(reviews, {second, third})
        bridge.verify_adopted(self.root)

    def test_engine_update_replaces_artifacts_and_leaves_nothing_orphaned(self):
        # A font the reviewed font manifest still lists stays a conversion input.
        (self.root / "mikraot-gedolot/fonts.json").write_text('{"files":[{"file":"Listed.ttf"}]}', encoding="utf-8")
        listed = spec_for(GENESIS, "a" * 40, font="Listed.ttf", font_bytes=b"listed")
        self.font_bytes = {**self.font_bytes, "Listed.ttf": b"listed"}
        self.write_active([{**listed, "embedFonts": listed["embedFonts"] + spec_for(GENESIS, "a" * 40)["embedFonts"],
                            "recipe": {**listed["recipe"], "fonts": {"Listed.ttf": sha(b"listed"),
                                                                     "Font.ttf": sha(b"font")}}},
                           spec_for(EXODUS, "a" * 40)])
        old = self.persist(list(self.active().values()))
        self.assertTrue((self.root / "fonts/Listed.ttf").exists())
        engine = {**self.engine, "ref": "engine-v2", "sha": "c" * 40}
        updated = [spec_for(e, "c" * 40, font="New.ttf", font_bytes=b"new font") for e in (GENESIS, EXODUS)]
        directory, request = self.candidate(updated, engine=engine)
        with self.assertRaisesRegex(ValueError, "private-engine.json"):
            bridge.plan_adoption(self.root, directory, request)
        self.write_lock(engine)
        with self.assertRaisesRegex(ValueError, "changed after its build was requested"):
            bridge.plan_adoption(self.root, directory, request)
        self.write_active(updated)
        plan = bridge.persist(self.root, directory, request)
        self.assertIn("fonts/Font.ttf", plan["delete"])
        self.assertIn(f"mikraot-gedolot/reviews/{old}/approved-receipt.json", plan["delete"])
        self.assertFalse((self.root / "fonts/Font.ttf").exists())
        self.assertEqual((self.root / "fonts/New.ttf").read_bytes(), b"new font")
        self.assertTrue((self.root / "fonts/Unrelated.ttf").exists())
        self.assertTrue((self.root / "fonts/Listed.ttf").exists())
        self.assertEqual({p.name for p in (self.root / "mikraot-gedolot/reviews").iterdir()},
                         {request["requestId"]})
        self.assertEqual(self.active()[GENESIS]["recipe"]["generator"], "c" * 40)
        self.assertEqual(bridge.verify_adopted(self.root)["editions"], 2)

    def test_retired_edition_is_removed_with_its_files(self):
        self.persist(list(self.active().values()))
        active = self.active()
        self.write_active([active[GENESIS]])
        with self.assertRaisesRegex(ValueError, "disagree"):
            bridge.verify_adopted(self.root)
        self.persist([active[GENESIS]])
        self.assertFalse((self.root / "mikraot-gedolot/mikra-exodus-complete.json.zst").exists())
        self.assertEqual(bridge.verify_adopted(self.root)["editions"], 1)

    def test_shared_font_name_must_keep_one_content(self):
        other = {**spec_for("rambam-teshuva", "g" * 40, font_bytes=b"other bytes"), "artifact": "rambam.json"}
        self.write_active([*self.active().values(), other])
        directory, request = self.candidate([self.active()[GENESIS]])
        with self.assertRaisesRegex(ValueError, "one file per name"):
            bridge.plan_adoption(self.root, directory, request)

    def test_unreviewed_published_edition_blocks_adoption(self):
        stray = {**spec_for("mikra-numbers-complete", "a" * 40), "artifact": "mikraot-gedolot/stray.json.zst"}
        self.write_active([*self.active().values(), stray])
        directory, request = self.candidate([self.active()[GENESIS]])
        with self.assertRaisesRegex(ValueError, "without reviewed provenance"):
            bridge.plan_adoption(self.root, directory, request)

    def test_cli_persists_and_verifies(self):
        directory, request = self.candidate(list(self.active().values()))
        path = self.base / "request.json"
        path.write_bytes(bridge.canonical(request))
        script = str(TOOL / "private_fixed_page_engine.py")
        result = subprocess.run([sys.executable, script, "persist", "--root", str(self.root),
                                 "--candidate", str(directory), "--request", str(path)],
                                capture_output=True, text=True, encoding="utf-8")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("editions.json", json.loads(result.stdout)["written"])
        result = subprocess.run([sys.executable, script, "verify-adopted", "--root", str(self.root)],
                                capture_output=True, text=True, encoding="utf-8")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["editions"], 2)


class ConvertedBundleAdoptionTest(unittest.TestCase):
    """A real convert_all bundle is imported, persisted and importable again from the Git tree."""

    def setUp(self):
        self.case = conversion.ReviewedConversionTest()
        self.case.setUp()
        self.addCleanup(self.case.doCleanups)
        self.fixture, self.baseline, self.convert = self.case.fixture, self.case.baseline, self.case.convert

    def test_converted_bundle_is_imported_persisted_and_reimportable(self):
        baseline = json.loads(self.baseline.read_text("utf-8"))
        baseline["books"]["Genesis"]["editionId"] = GENESIS
        mg.write_json(self.baseline, baseline)
        result = self.convert()
        bundle = Path(result["registryPath"]).parent
        spec = result["registry"]["editions"][0]
        manifest = result["manifest"]
        self.assertIn("fonts/Font.ttf", manifest["files"])
        engine = {"repo": bridge.PRIVATE_REPO, "ref": "engine-v1", "sha": "a" * 40}
        request = {"protocolVersion": 1, "mode": "rebuild", "engine": engine, "libraryCommit": "b" * 40,
                   "requester": {"repo": "Otzaria/SeforimLibrary", "runId": 1, "headSha": "b" * 40},
                   "source": {"file": "source.db.zst", "sha256": "c" * 64, "registrySha256": "d" * 64},
                   "editions": [GENESIS], "inputHashes": {GENESIS: manifest["editions"][0]["inputHash"]}}
        request["requestId"] = bridge.request_id(request)
        receipt = {"protocolVersion": 2, "requestId": request["requestId"], "engineCommit": "a" * 40,
                   "files": {p.relative_to(bundle).as_posix(): mg.file_sha256(p)
                             for p in bundle.rglob("*") if p.is_file()}}
        (bundle / "approved-receipt.json").write_bytes(bridge.canonical(receipt) + b"\n")
        root = self.fixture.base / "repo/fixed-pages"
        (root / "fonts").mkdir(parents=True)
        (root / "editions.json").write_bytes(bridge.canonical({"editions": [
            {k: v for k, v in spec.items() if k != "artifact"}]}) + b"\n")
        (root / "private-engine.json").write_bytes(bridge.canonical(engine) + b"\n")
        report = self.fixture.base / "report.json"
        bridge.import_reviewed(self.fixture.path, root / "editions.json", bundle, request, report)
        self.assertFalse(json.loads(report.read_text("utf-8"))[0]["needsBuild"])
        # The database import alone does not touch the tree; persistence is its own step.
        self.assertFalse((root / "mikraot-gedolot").exists())
        bridge.persist(root, bundle, request)
        self.assertEqual(bridge.verify_adopted(root)["editions"], 1)
        self.assertEqual((root / "fonts/Font.ttf").read_bytes(), b"font")
        self.fixture.db.execute("DELETE FROM fixed_page_page")
        self.fixture.db.execute("DELETE FROM fixed_page_dependency")
        self.fixture.db.execute("DELETE FROM fixed_page_font")
        self.fixture.db.execute("DELETE FROM fixed_page_edition")
        self.fixture.db.execute("DELETE FROM fixed_page_font_data")
        self.fixture.db.commit()
        rows = fp.sync(self.fixture.db, root / "editions.json", root)
        self.assertFalse(rows[0]["needsBuild"])
        stored = self.fixture.db.execute("SELECT sha256 FROM fixed_page_font_data").fetchall()
        self.assertEqual(stored, [(hashlib.sha256(b"font").hexdigest(),)])



if __name__ == "__main__":
    unittest.main()
