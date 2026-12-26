"""Reviewed private-engine bundles are adopted into fixed-pages/ completely and verifiably."""
import contextlib
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile

import zstandard

import fixed_page_release_assets as assets
import fixed_pages as fp
import mikraot_gedolot as mg
import private_fixed_page_engine as bridge
import test_fixed_pages_mikraot as conversion

GENESIS, EXODUS = "mikra-genesis-complete", "mikra-exodus-complete"
TOOL = Path(__file__).resolve().parent


def sha(data):
    return hashlib.sha256(data).hexdigest()


def zst(data):
    return zstandard.ZstdCompressor().compress(data)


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
        specs = [{k: v for k, v in spec.items() if k != "releaseAsset"} for spec in specs]
        for spec in specs:
            spec = {**spec, "artifact": spec["id"] + ".json.zst"}
            data = zst((artifacts or {}).get(spec["id"], f"{spec['id']} build {self.counter}".encode()))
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
        data = zst(b"mikra-genesis-complete build 1")
        self.assertEqual(self.active()[GENESIS]["releaseAsset"], {
            "repo": "Otzaria/tzurat-hadaf-editions", "tag": f"mikraot-gedolot-{rid}",
            "name": "mikra-genesis-complete.json.zst", "sha256": sha(data), "bytes": len(data),
            "decodedSha256": sha(b"mikra-genesis-complete build 1"), "inputHash": f"{1:064x}"})
        self.assertNotIn("artifact", self.active()[GENESIS])
        registry = json.loads((family / "registry.json").read_text("utf-8"))
        self.assertEqual([s["releaseAsset"]["name"] for s in registry["editions"]],
                         ["mikra-exodus-complete.json.zst", "mikra-genesis-complete.json.zst"])
        # Artifacts are release assets, never files in the tree.
        self.assertEqual(list(family.rglob("*.json.zst")), [])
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

    def test_small_change_replaces_only_the_edition_it_was_compared_with(self):
        self.persist(list(self.active().values()))
        published = self.active()[GENESIS]["releaseAsset"]["sha256"]

        def compared_with(previous):
            directory, request = self.candidate([self.active()[GENESIS]])
            path = directory / "approved-receipt.json"
            receipt = json.loads(path.read_text("utf-8")) | {"approval": {"kind": "small-change", "editions": {
                GENESIS: {"previousSha256": previous, "changedPages": [1]}}}}
            path.write_bytes(bridge.canonical(receipt) + b"\n")
            return directory, request
        before = self.snapshot()
        with self.assertRaisesRegex(ValueError, "another edition than the published one"):
            bridge.persist(self.root, *compared_with("f" * 64))
        self.assertEqual(before, self.snapshot())
        directory, request = compared_with(published)
        bridge.persist(self.root, directory, request)
        self.assertNotEqual(self.active()[GENESIS]["releaseAsset"]["sha256"], published)
        # A retry after the adoption was pushed changes nothing.
        self.assertEqual(bridge.plan_adoption(self.root, directory, request), {"write": {}, "delete": []})

    def manual_import(self, login=None, tag_sha=None, digest=None, repo=None, run=None, uploaded=None, **result):
        """Approve a candidate that ran in the approver's copy, against a faked GitHub."""
        copy = f"{bridge.APPROVER}/engine-copy"
        directory, request = self.candidate([self.active()[GENESIS]])
        built = bridge.canonical({"status": "candidate-ready", "requestId": request["requestId"], "requiresApproval": True,
                                  "books": [{"qaStatus": bridge.CHECKED_LAYOUT}]} | result)
        files = {p.relative_to(directory).as_posix(): p.read_bytes() for p in directory.rglob("*")
                 if p.is_file() and p.name != "approved-receipt.json"}
        receipt = {"protocolVersion": 1, "requestId": request["requestId"], "engineCommit": request["engine"]["sha"],
                   "libraryCommit": request["libraryCommit"], "inputHashes": request["inputHashes"],
                   "privateBuildRunId": 7, "privateBuildRunAttempt": 1, "buildResultSha256": sha(built),
                   "files": {name: sha(data) for name, data in files.items()}}
        artifact = self.base / f"artifact-{self.counter}.zip"
        with zipfile.ZipFile(artifact, "w") as archive:
            for name, data in files.items():
                archive.writestr("candidate/" + name, data)
            archive.writestr("request.json", bridge.canonical(request))
            archive.writestr("build-result.json", built)
            archive.writestr("candidate-receipt.json", bridge.canonical(receipt))
        answers = {
            "user": {"login": login or bridge.APPROVER},
            f"repos/{bridge.PRIVATE_REPO}/commits/engine-v1": {"sha": tag_sha or "a" * 40},
            f"repos/{copy}/actions/runs/7/attempts/1": {
                "path": f".github/workflows/{bridge.WORKFLOW}", "event": "workflow_dispatch", "status": "completed",
                "conclusion": "success", "head_sha": "a" * 40, "head_branch": "engine-v1",
                "head_repository": {"full_name": copy}} | (run or {}),
            f"repos/{copy}/actions/runs/7/artifacts?per_page=100": {"artifacts": [
                {"name": "candidate-fixed-pages-x-1", "digest": "sha256:" + (uploaded or bridge.file_hash(artifact))}]}}
        output = self.base / f"import-{self.counter}"
        with patch.object(bridge, "api", side_effect=answers.__getitem__):
            bridge.approve_import(artifact, repo or copy, digest or sha(bridge.canonical(receipt)), self.root, output)
        return output, request

    def test_layout_approved_from_the_approvers_copy_is_adopted_like_any_other(self):
        self.persist(list(self.active().values()))
        output, request = self.manual_import()
        self.assertEqual(json.loads((output / "request.json").read_text("utf-8")), request)
        bridge.stage_release(self.root, output / "candidate", request, self.base / "release")
        bridge.persist(self.root, output / "candidate", request)
        self.assertEqual(self.active()[GENESIS]["releaseAsset"]["tag"], bridge.release_tag(request))
        approval = json.loads((self.root / f"mikraot-gedolot/reviews/{request['requestId']}/approved-receipt.json")
                              .read_text("utf-8"))["approval"]
        self.assertEqual(approval, {"kind": "manual-import", "actor": bridge.APPROVER, "buildRunId": 7,
                                    "buildRunAttempt": 1, "buildRepo": f"{bridge.APPROVER}/engine-copy"})

    def test_manual_import_needs_the_approver_the_pinned_engine_and_the_uploaded_bytes(self):
        before = self.snapshot()
        for reason, change in {
                "Only palmoni5": {"login": "someone"}, "tag moved": {"tag_sha": "f" * 40},
                "approver's own copy": {"repo": "someone/engine-copy"}, "digest is not": {"digest": "0" * 64},
                "successful pinned engine": {"run": {"head_sha": "f" * 40}},
                "one that this build uploaded": {"uploaded": "0" * 64},
                "automatic checks": {"books": [{"qaStatus": "failed"}]}}.items():
            with self.subTest(reason=reason), self.assertRaisesRegex(ValueError, reason):
                self.manual_import(**change)
            self.assertFalse((self.base / f"import-{self.counter}").exists())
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
        # Only the rebuilt edition moves to the new release; the other keeps its asset.
        self.assertEqual(self.active()[EXODUS]["releaseAsset"]["tag"], f"mikraot-gedolot-{second}")
        self.assertEqual(self.active()[EXODUS]["releaseAsset"]["sha256"], sha(zst(b"mikra-exodus-complete build 2")))
        self.assertEqual(self.active()[GENESIS]["releaseAsset"]["tag"], f"mikraot-gedolot-{first}")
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

    def test_presentation_stays_in_editions_json_across_adoptions(self):
        shown = {"group": {"id": "set", "title": "Set", "order": 1}, "primaryBooks": [101]}
        self.write_active([{**spec_for(GENESIS, "a" * 40), "presentation": shown}, spec_for(EXODUS, "a" * 40)])
        self.persist(list(self.active().values()))
        registry = json.loads((self.root / "mikraot-gedolot/registry.json").read_text("utf-8"))
        self.assertNotIn("presentation", registry["editions"][1])
        self.assertEqual(self.active()[GENESIS]["presentation"], shown)
        self.assertEqual(bridge.verify_adopted(self.root)["editions"], 2)
        # Declaring it later is not a disagreement, and asks for no new build.
        moved = {**shown, "firstSide": "right"}
        self.write_active([{**self.active()[GENESIS], "presentation": moved}, self.active()[EXODUS]])
        self.assertEqual(bridge.verify_adopted(self.root)["editions"], 2)
        self.assertEqual(fp.validate_recipe(self.active()[GENESIS]),
                         fp.validate_recipe(bridge.reviewed_part(self.active()[GENESIS])))
        # A new build of both editions keeps the declaration of editions.json, not the candidate's.
        updated = [{**spec_for(e, "a" * 40, rules=2), "presentation": shown} for e in (GENESIS, EXODUS)]
        self.write_active([{**updated[0], "presentation": moved}, spec_for(EXODUS, "a" * 40, rules=2)])
        directory, request = self.candidate(updated)
        bridge.persist(self.root, directory, request)
        self.assertEqual(self.active()[GENESIS]["presentation"], moved)
        self.assertNotIn("presentation", self.active()[EXODUS])
        self.assertEqual(self.active()[GENESIS]["recipe"]["rules"], {"rev": 2})
        self.assertEqual(bridge.verify_adopted(self.root)["editions"], 2)
        self.assertEqual(bridge.plan_adoption(self.root, directory, request), {"write": {}, "delete": []})

    def test_retired_edition_is_removed_with_its_files(self):
        self.persist(list(self.active().values()))
        active = self.active()
        self.write_active([active[GENESIS]])
        with self.assertRaisesRegex(ValueError, "disagree"):
            bridge.verify_adopted(self.root)
        self.persist([active[GENESIS]])
        registry = json.loads((self.root / "mikraot-gedolot/registry.json").read_text("utf-8"))
        self.assertEqual([s["id"] for s in registry["editions"]], [GENESIS])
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

    def test_stale_candidate_preserves_current_presentation_and_its_removal(self):
        stale = self.active()[GENESIS]
        stale["presentation"] = {"group": {"id": "old", "title": "ישן", "order": 1}, "primaryBooks": [101]}
        directory, request = self.candidate([stale])
        latest = {"group": {"id": "current", "title": "עדכני", "order": 1}, "firstSide": "right"}
        active = self.active()
        active[GENESIS]["presentation"] = latest
        self.write_active(list(active.values()))
        bridge.persist(self.root, directory, request)
        self.assertEqual(self.active()[GENESIS]["presentation"], latest)
        family = fp.registry_editions(self.root / "mikraot-gedolot/registry.json")
        self.assertNotIn("presentation", family[GENESIS])
        bridge.verify_adopted(self.root)
        active = self.active()
        del active[GENESIS]["presentation"]
        self.write_active(list(active.values()))
        bridge.persist(self.root, directory, request)
        self.assertNotIn("presentation", self.active()[GENESIS])
        self.assertEqual(bridge.plan_adoption(self.root, directory, request), {"write": {}, "delete": []})

    def test_partial_rebuild_keeps_metadata_changes_on_untouched_editions(self):
        self.persist(list(self.active().values()))
        active = self.active()
        latest = {"group": {"id": "set", "title": "סדרה", "order": 2}, "primaryBooks": [101]}
        active[EXODUS]["presentation"] = latest
        self.write_active(list(active.values()))
        directory, request = self.candidate([active[GENESIS]])
        bridge.persist(self.root, directory, request)
        self.assertEqual(self.active()[EXODUS]["presentation"], latest)
        family = fp.registry_editions(self.root / "mikraot-gedolot/registry.json")
        self.assertNotIn("presentation", family[EXODUS])
        bridge.verify_adopted(self.root)

    def test_presentation_flexibility_keeps_validation_and_provenance_checks(self):
        self.persist(list(self.active().values()))
        original = self.active()
        invalid = [{"primaryBooks": [999]}, {"unknown": True},
                   {"group": {"id": "set", "title": "סדרה", "order": True}}]
        for value in invalid:
            with self.subTest(presentation=value):
                active = json.loads(json.dumps(original))
                active[GENESIS]["presentation"] = value
                self.write_active(list(active.values()))
                with self.assertRaises(ValueError):
                    bridge.verify_adopted(self.root)
        active = json.loads(json.dumps(original))
        for spec in active.values():
            spec["presentation"] = {"group": {"id": "set", "title": "סדרה", "order": 1}}
        self.write_active(list(active.values()))
        with self.assertRaises(ValueError):
            bridge.verify_adopted(self.root)
        for key, value in (("books", [102]), ("recipe", {"changed": True}),
                           ("releaseAsset", {**original[GENESIS]["releaseAsset"], "sha256": "0" * 64})):
            with self.subTest(identity=key):
                active = json.loads(json.dumps(original))
                active[GENESIS][key] = value
                self.write_active(list(active.values()))
                with self.assertRaises(ValueError):
                    bridge.verify_adopted(self.root)
        self.write_active(list(original.values()))
        path = self.root / "mikraot-gedolot/registry.json"
        family = json.loads(path.read_text("utf-8"))
        family["editions"][0]["presentation"] = {"firstSide": "right"}
        path.write_bytes(bridge.canonical(family) + b"\n")
        manifest_path = path.parent / "bundle-manifest.json"
        manifest = json.loads(manifest_path.read_text("utf-8"))
        manifest["files"]["registry.json"] = {"sha256": sha(path.read_bytes()), "size": path.stat().st_size}
        manifest_path.write_bytes(bridge.canonical(manifest) + b"\n")
        with self.assertRaisesRegex(ValueError, "differs from its reviewed registry entry"):
            bridge.verify_adopted(self.root)

    def test_new_edition_keeps_candidate_presentation_and_rejects_group_conflicts(self):
        spec = spec_for("mikra-leviticus-complete", self.engine["sha"])
        presentation = {"group": {"id": "set", "title": "סדרה", "order": 3}, "primaryBooks": [101]}
        spec["presentation"] = presentation
        directory, request = self.candidate([spec])
        bridge.persist(self.root, directory, request)
        self.assertEqual(self.active()[spec["id"]]["presentation"], presentation)
        other = {**spec, "id": "mikra-numbers-complete"}
        directory, request = self.candidate([other])
        before = self.snapshot()
        with self.assertRaisesRegex(ValueError, "declare the order 3"):
            bridge.persist(self.root, directory, request)
        self.assertEqual(self.snapshot(), before)


class EditionsReleaseTest(unittest.TestCase):
    """An editions release is published once, as a draft completed and then made final, and never changed."""

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.tag = "mikraot-gedolot-" + "1" * 64
        data = zst(b"pages")
        pin = {"repo": bridge.EDITIONS_REPO, "tag": self.tag, "name": f"{GENESIS}.json.zst", "sha256": sha(data),
               "bytes": len(data), "decodedSha256": sha(b"pages"), "inputHash": "2" * 64}
        manifest = bridge.release_manifest(self.tag, {"kind": "test"}, {GENESIS: pin}, {GENESIS: 1},
                                           {"LICENSE": b"terms\n"})
        self.staging = bridge.write_release(Path(temporary.name) / "release",
                                            {pin["name"]: data, "LICENSE": b"terms\n"}, manifest)
        self.digests = {p.name: "sha256:" + bridge.file_hash(p) for p in self.staging.iterdir()}

    def release(self, assets, draft=False, prerelease=False):
        return {"tag_name": self.tag, "draft": draft, "prerelease": prerelease,
                "assets": [{"name": n, "digest": d} for n, d in assets.items()]}

    def publish(self, replies):
        with patch.object(bridge, "api", side_effect=replies), patch.object(bridge.subprocess, "run") as run:
            bridge.publish_release(self.staging, bridge.EDITIONS_REPO, self.tag)
        return [call.args[0] for call in run.call_args_list]

    def test_new_release_is_a_completed_draft_made_final(self):
        missing = RuntimeError("HTTP 404: Not Found")
        calls = self.publish([missing, [], missing, [self.release({}, draft=True)], self.release(self.digests)])
        create, upload, edit = calls
        self.assertEqual(create[:6], ["gh", "release", "create", self.tag, "--repo", bridge.EDITIONS_REPO])
        self.assertIn("--draft", create)
        self.assertNotIn("--prerelease", create)
        self.assertEqual(sorted(Path(a).name for a in upload[6:]), sorted(self.digests))
        self.assertEqual(edit, ["gh", "release", "edit", self.tag, "--repo", bridge.EDITIONS_REPO, "--draft=false"])

    def test_a_fresh_draft_missing_from_the_list_is_looked_up_again(self):
        missing = RuntimeError("HTTP 404: Not Found")
        with patch.object(bridge.time, "sleep") as sleep:
            calls = self.publish([missing, [], missing, [], missing, [self.release({}, draft=True)],
                                  self.release(self.digests)])
        self.assertEqual(len(calls), 3)
        self.assertEqual([c.args[0] for c in sleep.call_args_list], [0, 2])

    def test_rerun_reuses_an_exact_release_and_completes_a_draft(self):
        self.assertEqual(self.publish([self.release(self.digests), self.release(self.digests)]), [])
        partial = {k: v for k, v in self.digests.items() if k != "LICENSE"}
        missing = RuntimeError("HTTP 404: Not Found")
        calls = self.publish([missing, [self.release(partial, draft=True)], self.release(self.digests)])
        self.assertEqual([Path(a).name for a in calls[0][6:]], ["LICENSE"])

    def test_a_different_or_incomplete_release_is_never_rewritten(self):
        cases = {"digest": self.release({**self.digests, "LICENSE": "sha256:" + "0" * 64}),
                 "extra asset": self.release({**self.digests, "other.bin": "sha256:" + "0" * 64}),
                 "prerelease": self.release(self.digests, prerelease=True),
                 "published incomplete": self.release({k: v for k, v in self.digests.items() if k != "LICENSE"})}
        for name, release in cases.items():
            with self.subTest(name), patch.object(bridge, "api", return_value=release), \
                    patch.object(bridge.subprocess, "run") as run, self.assertRaises(ValueError):
                bridge.publish_release(self.staging, bridge.EDITIONS_REPO, self.tag)
            run.assert_not_called()
        with self.assertRaisesRegex(ValueError, "different repository or tag"):
            bridge.publish_release(self.staging, bridge.EDITIONS_REPO, "mikraot-gedolot-other")


class FrozenSeedTest(unittest.TestCase):
    """The first release adopts the converted R031 bundle, accepted only for the approved R031 sequences."""

    font_bytes = {"Font.ttf": b"font"}
    tag = "mikraot-gedolot-r031-1"

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.base = Path(temporary.name)
        self.root = self.base / "fixed-pages"
        self.family = self.root / "mikraot-gedolot"
        self.family.mkdir(parents=True)
        (self.root / "fonts").mkdir()
        (self.root / "fonts/Font.ttf").write_bytes(b"font")
        (self.family / "LICENSE").write_bytes(b"layout license\n")
        self.counter = 100
        self.engine = bridge.SEED_ENGINE
        (self.root / "private-engine.json").write_bytes(bridge.canonical(self.engine) + b"\n")
        specs = []
        for edition in (GENESIS, EXODUS):
            spec = spec_for(edition, self.engine["sha"])
            spec["recipe"]["rules"] = {"approvedTypographySha256": "7" * 64}
            specs.append(spec)
        (self.root / "editions.json").write_bytes(bridge.canonical({"editions": specs}) + b"\n")
        self.bundle = self.base / "bundle"
        self.bundle.mkdir()
        files = {"LICENSE": b"layout license\n", "fonts/Font.ttf": b"font", "font-licenses/OFL.txt": b"OFL text\n"}
        entries, approved, registry = [], {}, []
        for spec in specs:
            edition = spec["id"]
            pages = [{"payload": {"tract": edition, "page": "1", "v": 1}, "coverage": []}]
            decoded = json.dumps({"editionId": edition, "formatVersion": 1, "inputHash": "4" * 64,
                                  "pages": pages}).encode()
            sequence = sha(fp.canonical([edition, "1", 0, fp.digest(fp.canonical(pages[0]["payload"]))]).encode()
                           + b"\n")
            files[f"{edition}.json.zst"] = data = zst(decoded)
            record = {"pagesSha256": sha(edition.encode()), "payloadSequenceSha256": sha(b"seq" + edition.encode()),
                      "pageCount": 1, "inputSha256": "5" * 64}
            entries.append({"editionId": edition, "artifact": f"{edition}.json.zst", "sha256": sha(data),
                            "size": len(data), "decodedSha256": sha(decoded), "decodedSize": len(decoded),
                            "inputHash": "4" * 64, "historicalR031": True,
                            "artifactPayloadSequenceSha256": sequence, **record})
            approved[edition] = {"editionId": edition, "books": [101], "fontPins": spec["recipe"]["fonts"],
                                 "approvedTypographySha256": "7" * 64, **record}
            registry.append({**spec, "artifact": f"{edition}.json.zst", "productionReceipt": {"historicalR031": True}})
        files["registry.json"] = bridge.canonical({"editions": registry}) + b"\n"
        for name, data in files.items():
            (self.bundle / name).parent.mkdir(parents=True, exist_ok=True)
            (self.bundle / name).write_bytes(data)
        manifest = {"version": 1, "engineCommit": self.engine["sha"], "editions": entries,
                    "files": {n: {"sha256": sha(d), "size": len(d)} for n, d in sorted(files.items())}}
        (self.bundle / "bundle-manifest.json").write_bytes(bridge.canonical(manifest) + b"\n")
        self.approved = approved
        self.write_approved()

    def write_approved(self):
        (self.family / "approved-r031.json").write_bytes(bridge.canonical({"books": {
            "Genesis": self.approved[GENESIS], "Exodus": self.approved[EXODUS]}}) + b"\n")

    def active(self):
        return fp.registry_editions(json.loads((self.root / "editions.json").read_text("utf-8")))

    def seed(self):
        return bridge.seed_frozen(self.root, self.bundle, self.tag, self.base / "release")

    def test_seed_pins_the_bundle_as_the_first_release(self):
        self.seed()
        pin = self.active()[GENESIS]["releaseAsset"]
        data = (self.bundle / f"{GENESIS}.json.zst").read_bytes()
        self.assertEqual({k: pin[k] for k in ("repo", "tag", "sha256", "bytes", "inputHash")},
                         {"repo": "Otzaria/tzurat-hadaf-editions", "tag": self.tag, "sha256": sha(data),
                          "bytes": len(data), "inputHash": "4" * 64})
        self.assertEqual(sorted(p.name for p in (self.base / "release").iterdir()),
                         ["LICENSE", "manifest.json", f"{EXODUS}.json.zst", f"{GENESIS}.json.zst"])
        release = json.loads((self.base / "release/manifest.json").read_text("utf-8"))
        self.assertEqual(release["origin"]["kind"], "frozen-r031-seed")
        origin = json.loads((self.family / "reviews/frozen-r031-seed/origin.json").read_text("utf-8"))
        self.assertEqual(origin["engine"]["sha"], "d11026be8a46417d1a96e1cc001aa3e02a6d7c55")
        self.assertEqual(origin["evidence"]["reproduction"], "mikraot-gedolot/docs/r031-reproduction.json")
        self.assertNotIn("runId", json.dumps(origin))
        self.assertEqual(list(self.family.rglob("*.json.zst")), [])
        self.assertEqual(bridge.verify_adopted(self.root)["editions"], 2)
        self.assertEqual(bridge.verify_release(self.root, self.base / "release"), {"editions": 2})
        with self.assertRaisesRegex(ValueError, "already pinned to"):
            bridge.seed_frozen(self.root, self.bundle, self.tag, self.base / "again")

    def test_a_frozen_seed_can_be_seeded_again_into_a_new_release(self):
        self.seed()
        first = self.active()[GENESIS]
        bridge.seed_frozen(self.root, self.bundle, self.tag + "-next", self.base / "next")
        second = self.active()[GENESIS]
        self.assertEqual(second["releaseAsset"]["tag"], self.tag + "-next")
        self.assertEqual({k: v for k, v in first.items() if k != "releaseAsset"},
                         {k: v for k, v in second.items() if k != "releaseAsset"})
        self.assertEqual(bridge.verify_adopted(self.root)["editions"], 2)
        self.assertEqual(bridge.verify_release(self.root, self.base / "next"), {"editions": 2})
        manifest = json.loads((self.family / "bundle-manifest.json").read_text("utf-8"))
        manifest["reviews"][GENESIS] = "a-reviewed-request"
        (self.family / "bundle-manifest.json").write_bytes(bridge.canonical(manifest) + b"\n")
        with self.assertRaisesRegex(ValueError, "still the frozen R031 seed"):
            bridge.seed_frozen(self.root, self.bundle, self.tag + "-third", self.base / "third")

    def test_seed_and_reseed_preserve_active_presentation_without_rewriting_review(self):
        active = self.active()
        original = {"group": {"id": "set", "title": "סדרה", "order": 1}, "primaryBooks": [101]}
        active[GENESIS]["presentation"] = original
        (self.root / "editions.json").write_bytes(bridge.canonical({"editions": list(active.values())}) + b"\n")
        self.seed()
        self.assertEqual(self.active()[GENESIS]["presentation"], original)
        reviewed_path = self.family / "reviews/frozen-r031-seed/registry.json"
        self.assertEqual(reviewed_path.read_bytes(), (self.bundle / "registry.json").read_bytes())
        active = self.active()
        latest = {"firstSide": "right", "primaryBooks": [101]}
        active[GENESIS]["presentation"] = latest
        (self.root / "editions.json").write_bytes(bridge.canonical({"editions": list(active.values())}) + b"\n")
        bridge.seed_frozen(self.root, self.bundle, self.tag + "-next", self.base / "next")
        self.assertEqual(self.active()[GENESIS]["presentation"], latest)
        self.assertEqual(reviewed_path.read_bytes(), (self.bundle / "registry.json").read_bytes())
        bridge.verify_adopted(self.root)

    def test_seed_needs_the_approved_sequence_and_recipe(self):
        before = (self.root / "editions.json").read_bytes()
        for key, value in (("payloadSequenceSha256", "0" * 64), ("pagesSha256", "0" * 64), ("pageCount", 2),
                           ("approvedTypographySha256", "8" * 64)):
            with self.subTest(key):
                original = self.approved[GENESIS][key]
                self.approved[GENESIS][key] = value
                self.write_approved()
                with self.assertRaisesRegex(ValueError, "approved"):
                    self.seed()
                self.approved[GENESIS][key] = original
                self.write_approved()
                self.assertEqual(before, (self.root / "editions.json").read_bytes())
                self.assertFalse((self.base / "release").exists())

    def test_seed_record_and_reference_are_checked_on_every_verification(self):
        self.seed()
        origin = self.family / "reviews/frozen-r031-seed/origin.json"
        good = origin.read_bytes()
        origin.write_bytes(good.replace(b"engine-r031-v2", b"engine-r031-v3"))
        with self.assertRaises(ValueError):
            bridge.verify_adopted(self.root)
        origin.write_bytes(good)
        self.approved[EXODUS]["payloadSequenceSha256"] = "0" * 64
        self.write_approved()
        with self.assertRaisesRegex(ValueError, "does not reproduce approved-r031.json"):
            bridge.verify_adopted(self.root)

    def test_rebuild_replaces_seeded_editions_one_by_one(self):
        self.seed()
        directory, request = AdoptionTest.candidate(self, [self.active()[GENESIS]])
        bridge.persist(self.root, directory, request)
        active = self.active()
        self.assertEqual(active[GENESIS]["releaseAsset"]["tag"], f"mikraot-gedolot-{request['requestId']}")
        self.assertEqual(active[EXODUS]["releaseAsset"]["tag"], self.tag)
        reviews = {p.name for p in (self.family / "reviews").iterdir()}
        self.assertEqual(reviews, {"frozen-r031-seed", request["requestId"]})
        bridge.verify_adopted(self.root)
        directory, request = AdoptionTest.candidate(self, [self.active()[EXODUS]])
        bridge.persist(self.root, directory, request)
        self.assertEqual(len(list((self.family / "reviews").iterdir())), 2)
        self.assertFalse((self.family / "reviews/frozen-r031-seed").exists())
        bridge.verify_adopted(self.root)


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
        # The review names an earlier UI choice. Changing it while the review is pending
        # must affect import and persistence without changing the approved page bytes.
        spec["presentation"] = {"group": {"id": "old", "title": "ישן", "order": 1}, "primaryBooks": [101]}
        mg.write_json(bundle / "registry.json", result["registry"])
        manifest["files"]["registry.json"] = {"sha256": mg.file_sha256(bundle / "registry.json"),
                                                 "size": (bundle / "registry.json").stat().st_size}
        mg.write_json(bundle / "bundle-manifest.json", manifest)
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
        # Rebuilt from an edition pinned to an earlier release whose inputs no longer match.
        old_pin = {"repo": bridge.EDITIONS_REPO, "tag": "mikraot-gedolot-old", "name": f"{GENESIS}.json.zst",
                   "sha256": "1" * 64, "bytes": 1, "decodedSha256": "2" * 64, "inputHash": "3" * 64}
        latest = {"group": {"id": "current", "title": "עדכני", "order": 1}, "primaryBooks": [101],
                  "firstSide": "right"}
        (root / "editions.json").write_bytes(bridge.canonical({"editions": [
            {**{k: v for k, v in spec.items() if k != "artifact"}, "releaseAsset": old_pin,
             "presentation": latest}]}) + b"\n")
        (root / "private-engine.json").write_bytes(bridge.canonical(engine) + b"\n")
        report_path = self.fixture.base / "report.json"
        bridge.import_reviewed(self.fixture.path, root / "editions.json", bundle, request, report_path)
        self.assertFalse(json.loads(report_path.read_text("utf-8"))[0]["needsBuild"])
        self.assertEqual(self.stored_presentation(), latest)
        # The database import alone does not touch the tree; persistence is its own step.
        self.assertFalse((root / "mikraot-gedolot").exists())
        # The editions release is staged and published before the PR pins its assets.
        staging = self.fixture.base / "release"
        tag = bridge.stage_release(root, bundle, request, staging)
        self.assertEqual(tag, f"mikraot-gedolot-{request['requestId']}")
        self.assertEqual(sorted(p.name for p in staging.iterdir()),
                         ["manifest.json", "mikra-genesis-complete.json.zst"])
        release = json.loads((staging / "manifest.json").read_text("utf-8"))
        self.assertEqual(release["origin"]["requestId"], request["requestId"])
        bridge.persist(root, bundle, request)
        self.assertEqual(bridge.verify_adopted(root)["editions"], 1)
        self.assertEqual(fp.registry_editions(root / "editions.json")[GENESIS]["presentation"], latest)
        self.assertEqual((root / "fonts/Font.ttf").read_bytes(), b"font")
        pin = json.loads((root / "editions.json").read_text("utf-8"))["editions"][0]["releaseAsset"]
        self.assertEqual(release["editions"][0]["sha256"], pin["sha256"])
        self.assertEqual(release["editions"][0]["decodedSha256"], pin["decodedSha256"])
        self.assertEqual(bridge.verify_release(root, staging), {"editions": 1})
        self.clear_pages()
        # A weekly run fetches the pinned asset from the published release and imports it.
        hosted = self.fixture.base / "hosted" / pin["repo"] / "releases/download" / pin["tag"]
        hosted.mkdir(parents=True)
        (hosted / pin["name"]).write_bytes((staging / pin["name"]).read_bytes())
        base_url = (self.fixture.base / "hosted").as_uri()
        fetched = self.fixture.base / "fetched"
        report = assets.fetch(json.loads((root / "editions.json").read_text("utf-8")), fetched,
                              self.fixture.path, base_url=base_url)
        self.assertEqual([r["status"] for r in report], ["fetched"])
        rows = fp.sync(self.fixture.db, root / "editions.json", root, release_dir=fetched)
        self.assertFalse(rows[0]["needsBuild"])
        self.assertEqual(self.stored_presentation(), latest)
        stored = self.fixture.db.execute("SELECT sha256 FROM fixed_page_font_data").fetchall()
        self.assertEqual(stored, [(hashlib.sha256(b"font").hexdigest(),)])
        self.assertEqual(self.fixture.db.execute("SELECT count(*) FROM fixed_page_page").fetchone()[0],
                         manifest["editions"][0]["pageCount"])
        self.fixture.db.commit()
        # Removing the override is just as intentional as editing it; a stale approved
        # candidate must not resurrect it on a repeated database import or adoption.
        registry = json.loads((root / "editions.json").read_text("utf-8"))
        del registry["editions"][0]["presentation"]
        mg.write_json(root / "editions.json", registry)
        pages = self.fixture.db.execute("SELECT * FROM fixed_page_page").fetchall()
        bridge.import_reviewed(self.fixture.path, root / "editions.json", bundle, request, report_path)
        self.assertIsNone(self.stored_presentation())
        self.assertEqual(self.fixture.db.execute("SELECT * FROM fixed_page_page").fetchall(), pages)
        bridge.persist(root, bundle, request)
        self.assertNotIn("presentation", fp.registry_editions(root / "editions.json")[GENESIS])
        self.check_failures(root, pin, hosted, base_url)
        self.check_changed_source(root, hosted, base_url)

    def stored_presentation(self):
        recipe = self.fixture.db.execute("SELECT recipeJson FROM fixed_page_edition WHERE id=?", (GENESIS,)).fetchone()
        return json.loads(recipe[0]).get("presentation")

    def clear_pages(self):
        for table in ("fixed_page_page", "fixed_page_dependency", "fixed_page_font", "fixed_page_edition",
                      "fixed_page_font_data"):
            self.fixture.db.execute(f"DELETE FROM {table}")
        self.fixture.db.commit()

    def check_failures(self, root, pin, hosted, base_url):
        registry = json.loads((root / "editions.json").read_text("utf-8"))
        good = (hosted / pin["name"]).read_bytes()
        cases = {"missing": None, "altered": good[:-1] + bytes([good[-1] ^ 1]), "truncated": good[:-1]}
        for name, data in cases.items():
            with self.subTest(name):
                if data is None:
                    (hosted / pin["name"]).unlink()
                else:
                    (hosted / pin["name"]).write_bytes(data)
                target = self.fixture.base / f"fetch-{name}"
                with self.assertRaisesRegex(ValueError, "missing" if data is None else "pinned"):
                    assets.fetch(registry, target, self.fixture.path, base_url=base_url)
                self.assertEqual(list(target.iterdir()), [])
                (hosted / pin["name"]).write_bytes(good)
        # An altered copy that reaches the importer is refused there too.
        planted = self.fixture.base / "planted"
        planted.mkdir()
        (planted / pin["name"]).write_bytes(good[:-1] + bytes([good[-1] ^ 1]))
        with self.assertRaisesRegex(ValueError, "pinned size or SHA-256"):
            fp.sync(self.fixture.db, root / "editions.json", root, release_dir=planted)
        (planted / pin["name"]).unlink()
        with self.assertRaisesRegex(ValueError, "was not fetched"):
            fp.sync(self.fixture.db, root / "editions.json", root, release_dir=planted)
        # A pinned release asset is never also a path in the tree.
        both = {"editions": [{**registry["editions"][0], "artifact": "x.json.zst"}]}
        with self.assertRaisesRegex(ValueError, "both an artifact path and a release asset"):
            assets.fetch(both, self.fixture.base / "fetch-both", base_url=base_url)

    def check_changed_source(self, root, hosted, base_url):
        # A changed source book makes the pinned asset stale: it is not fetched, and the edition needs a build.
        self.clear_pages()
        self.fixture.db.execute("UPDATE line SET content=content||' ' WHERE id=(SELECT min(id) FROM line)")
        self.fixture.db.commit()
        registry = json.loads((root / "editions.json").read_text("utf-8"))
        target = self.fixture.base / "fetch-stale"
        report = assets.fetch(registry, target, self.fixture.path, base_url=base_url)
        self.assertEqual([r["status"] for r in report], ["stale"])
        self.assertEqual(list(target.iterdir()), [])
        rows = fp.sync(self.fixture.db, root / "editions.json", root, release_dir=target)
        self.assertTrue(rows[0]["needsBuild"])
        self.assertEqual(self.fixture.db.execute("SELECT count(*) FROM fixed_page_page").fetchone()[0], 0)
        # Even a stale copy placed in the release directory does not fail the import.
        for path in hosted.iterdir():
            (target / path.name).write_bytes(path.read_bytes())
        rows = fp.sync(self.fixture.db, root / "editions.json", root, release_dir=target)
        self.assertTrue(rows[0]["needsBuild"])



if __name__ == "__main__":
    unittest.main()
