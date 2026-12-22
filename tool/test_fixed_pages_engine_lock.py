"""Moving private-engine.json builds only editions that need a build; each artifact keeps the engine that made it."""
import contextlib
import io
import json
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest import mock

import fixed_pages as fp
import mikraot_gedolot as mg
import private_fixed_page_engine as bridge
import test_fixed_pages_adoption as adoption
import test_fixed_pages_mikraot as conversion

GENESIS, EXODUS = adoption.GENESIS, adoption.EXODUS
OLD, NEW = "a" * 40, "c" * 40
NEW_ENGINE = {"repo": bridge.PRIVATE_REPO, "ref": "engine-v2", "sha": NEW}


class BuildRecipeTest(unittest.TestCase):
    def test_only_the_producing_engine_changes(self):
        recipe = adoption.spec_for(GENESIS, OLD)["recipe"]
        rebased = bridge.build_recipe(recipe, NEW)
        self.assertEqual((rebased["generator"], rebased["renderer"]), (NEW, "0.2.0+" + NEW))
        others = lambda value: {k: v for k, v in value.items() if k not in ("generator", "renderer")}
        self.assertEqual(others(recipe), others(rebased))
        self.assertEqual(recipe["generator"], OLD)
        self.assertEqual(bridge.build_recipe(rebased, NEW), rebased)
        self.assertEqual(bridge.build_recipe({**recipe, "renderer": "0.9.1"}, NEW)["renderer"], "0.9.1+" + NEW)


class LockTest(unittest.TestCase):
    def read(self, value):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "private-engine.json"
            path.write_bytes(bridge.canonical(value))
            return bridge.read_lock(path)

    def test_lock_names_one_engine_and_an_optional_rebuild_list(self):
        self.assertEqual(self.read(NEW_ENGINE), (NEW_ENGINE, []))
        self.assertEqual(self.read({**NEW_ENGINE, "rebuild": [GENESIS]}), (NEW_ENGINE, [GENESIS]))
        bad = {"extra key": {**NEW_ENGINE, "renderer": "0.8.0"}, "missing sha": {"repo": "x", "ref": "engine-v2"},
               "empty rebuild": {**NEW_ENGINE, "rebuild": []}, "repeated": {**NEW_ENGINE, "rebuild": [GENESIS] * 2},
               "not a list": {**NEW_ENGINE, "rebuild": GENESIS}, "not a name": {**NEW_ENGINE, "rebuild": [1]}}
        for name, value in bad.items():
            with self.subTest(name), self.assertRaises(ValueError):
                self.read(value)

    def test_repository_lock_is_valid(self):
        engine, rebuild = bridge.read_lock(fp.ROOT / "fixed-pages/private-engine.json")
        self.assertRegex(engine["sha"], "^[0-9a-f]{40}$")
        self.assertRegex(engine["ref"], "^engine-")
        registered = {k for k in fp.registry_editions(fp.ROOT / "fixed-pages/editions.json") if k.startswith("mikra-")}
        self.assertLessEqual(set(rebuild), registered)


class BuildEditionsTest(unittest.TestCase):
    registry = {"editions": [adoption.spec_for(GENESIS, OLD), adoption.spec_for(EXODUS, OLD),
                             adoption.spec_for("rambam-teshuva", OLD)]}

    def plan(self, *needed):
        return [{"editionId": spec["id"], "inputHash": "0" * 64, "needsBuild": spec["id"] in needed}
                for spec in self.registry["editions"]]

    def build(self, plan, rebuild=()):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            builds = bridge.build_editions(self.registry, plan, NEW_ENGINE, list(rebuild))
        return builds, output.getvalue()

    def test_a_moved_lock_alone_builds_nothing(self):
        self.assertEqual(self.build(self.plan()), ({}, ""))

    def test_only_editions_that_need_a_build_are_rebased_onto_the_locked_engine(self):
        builds, _ = self.build(self.plan(GENESIS, "rambam-teshuva"))
        self.assertEqual(list(builds), [GENESIS])
        self.assertEqual(builds[GENESIS], bridge.build_spec(adoption.spec_for(GENESIS, OLD), NEW))

    def test_rebuild_lays_out_an_unchanged_edition_with_the_locked_engine(self):
        builds, _ = self.build(self.plan(GENESIS), [EXODUS])
        self.assertEqual(list(builds), [EXODUS, GENESIS])
        self.assertEqual(builds[EXODUS]["recipe"]["generator"], NEW)

    def test_rebuild_of_an_edition_the_locked_engine_made_has_no_effect(self):
        registry = {"editions": [adoption.spec_for(GENESIS, NEW), adoption.spec_for(EXODUS, OLD)]}
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            builds = bridge.build_editions(registry, [], NEW_ENGINE, [GENESIS])
        self.assertEqual(builds, {})
        self.assertIn(f"{GENESIS} was already built by engine-v2", output.getvalue())

    def test_rebuild_must_name_a_registered_family_edition(self):
        for name in ("mikra-unknown-complete", "rambam-teshuva"):
            with self.subTest(name), self.assertRaisesRegex(ValueError, "outside the registered family"):
                self.build(self.plan(), [name])


class MixedEngineAdoptionTest(unittest.TestCase):
    """Two editions adopted from engine a; the lock moves to engine c and only one is rebuilt."""
    setUp = adoption.AdoptionTest.setUp
    write_lock = adoption.AdoptionTest.write_lock
    write_active = adoption.AdoptionTest.write_active
    active = adoption.AdoptionTest.active
    candidate = adoption.AdoptionTest.candidate
    persist = adoption.AdoptionTest.persist
    font_bytes = adoption.AdoptionTest.font_bytes

    def test_moved_lock_rebuilds_one_edition_and_the_other_keeps_its_engine(self):
        first = self.persist(list(self.active().values()))
        # No edit to editions.json: the candidate is the registered entry rebuilt by the locked engine.
        self.write_lock(NEW_ENGINE)
        second = self.persist([bridge.build_spec(self.active()[GENESIS], NEW)], engine=NEW_ENGINE)
        active = self.active()
        self.assertEqual((active[GENESIS]["recipe"]["generator"], active[GENESIS]["recipe"]["renderer"]),
                         (NEW, "0.2.0+" + NEW))
        self.assertEqual(active[GENESIS]["releaseAsset"]["tag"], f"mikraot-gedolot-{second}")
        self.assertEqual(active[EXODUS]["recipe"], adoption.spec_for(EXODUS, OLD)["recipe"])
        self.assertEqual(active[EXODUS]["releaseAsset"]["tag"], f"mikraot-gedolot-{first}")
        manifest = json.loads((self.root / "mikraot-gedolot/bundle-manifest.json").read_text("utf-8"))
        self.assertEqual(manifest["reviews"], {GENESIS: second, EXODUS: first})
        self.assertEqual(manifest["privateEngine"], NEW_ENGINE)
        self.assertEqual(bridge.verify_adopted(self.root)["editions"], 2)
        # An adopted edition stays bound to the engine of its own approval: relabelling it as the lock's is refused.
        good = (self.root / "editions.json").read_bytes()
        (self.root / "editions.json").write_bytes(good.replace(f'"generator":"{OLD}"'.encode(),
                                                               f'"generator":"{NEW}"'.encode()))
        with self.assertRaisesRegex(ValueError, "disagree"):
            bridge.verify_adopted(self.root)
        (self.root / "editions.json").write_bytes(good)
        # The other edition can follow later, in its own request.
        self.persist([bridge.build_spec(self.active()[EXODUS], NEW)], engine=NEW_ENGINE)
        self.assertEqual({spec["recipe"]["generator"] for spec in self.active().values()}, {NEW})
        self.assertEqual(bridge.verify_adopted(self.root)["editions"], 2)

    def test_candidate_must_be_the_registered_entry_rebuilt_by_the_request_engine(self):
        self.persist(list(self.active().values()))
        self.write_lock(NEW_ENGINE)
        rebased = bridge.build_spec(self.active()[GENESIS], NEW)
        before = (self.root / "editions.json").read_bytes()
        cases = {
            "rules": ({**rebased, "recipe": {**rebased["recipe"], "rules": {"rev": 2}}}, "changed after"),
            "renderer release": ({**rebased, "recipe": {**rebased["recipe"], "renderer": "0.3.0+" + NEW}},
                                 "changed after"),
            "books": ({**rebased, "books": [101, 102]}, "changed after"),
            "engine": (self.active()[GENESIS], "different engine commit"),
        }
        for name, (spec, message) in cases.items():
            with self.subTest(name):
                directory, request = self.candidate([spec], engine=NEW_ENGINE)
                with self.assertRaisesRegex(ValueError, message):
                    bridge.persist(self.root, directory, request)
                self.assertEqual(before, (self.root / "editions.json").read_bytes())


class MixedSeedTest(unittest.TestCase):
    """The frozen R031 seed stays bound to its engine beside an edition rebuilt by a moved lock."""
    setUp = adoption.FrozenSeedTest.setUp
    write_approved = adoption.FrozenSeedTest.write_approved
    active = adoption.FrozenSeedTest.active
    seed = adoption.FrozenSeedTest.seed
    font_bytes = adoption.FrozenSeedTest.font_bytes
    tag = adoption.FrozenSeedTest.tag

    def move_lock(self):
        (self.root / "private-engine.json").write_bytes(bridge.canonical(NEW_ENGINE) + b"\n")

    def test_seeded_edition_keeps_its_engine_and_r031_checks_beside_a_rebuild(self):
        self.seed()
        self.move_lock()
        directory, request = adoption.AdoptionTest.candidate(
            self, [bridge.build_spec(self.active()[GENESIS], NEW)], engine=NEW_ENGINE)
        bridge.persist(self.root, directory, request)
        active = self.active()
        self.assertEqual(active[GENESIS]["recipe"]["generator"], NEW)
        self.assertEqual(active[EXODUS]["recipe"]["generator"], bridge.SEED_ENGINE["sha"])
        self.assertEqual(active[EXODUS]["releaseAsset"]["tag"], self.tag)
        self.assertEqual(bridge.verify_adopted(self.root)["editions"], 2)
        self.approved[EXODUS]["pagesSha256"] = "0" * 64
        self.write_approved()
        with self.assertRaisesRegex(ValueError, "does not reproduce approved-r031.json"):
            bridge.verify_adopted(self.root)

    def test_frozen_seed_can_be_reseeded_after_the_lock_moved(self):
        self.seed()
        self.move_lock()
        bridge.seed_frozen(self.root, self.bundle, self.tag + "-next", self.base / "next")
        self.assertEqual(self.active()[GENESIS]["releaseAsset"]["tag"], self.tag + "-next")
        self.assertEqual(self.active()[GENESIS]["recipe"]["generator"], bridge.SEED_ENGINE["sha"])
        self.assertEqual(bridge.verify_adopted(self.root)["editions"], 2)


class RepositoryDeclarationsTest(unittest.TestCase):
    candidate = adoption.AdoptionTest.candidate

    def test_declaration_checks_accept_a_reviewed_rebuild_beside_the_seed(self):
        with tempfile.TemporaryDirectory() as directory:
            self.base = Path(directory)
            self.root = self.base / "fixed-pages"
            shutil.copytree(fp.ROOT / "fixed-pages", self.root)
            self.engine, self.counter = NEW_ENGINE, 0
            self.font_bytes = {path.name: path.read_bytes() for path in (self.root / "fonts").iterdir()
                               if path.is_file()}
            (self.root / "private-engine.json").write_bytes(bridge.canonical(NEW_ENGINE))
            active = fp.registry_editions(self.root / "editions.json")
            rebuilt = bridge.build_spec(active[GENESIS], NEW)
            def licenses(manifest, files, request):
                files["LICENSE"] = (self.root / bridge.FAMILY / "LICENSE").read_bytes()
                manifest["files"] = {name: {"sha256": adoption.sha(data), "size": len(data)}
                                     for name, data in files.items()}
            candidate, request = self.candidate([rebuilt], change=licenses)
            bridge.persist(self.root, candidate, request)
            suite = unittest.defaultTestLoader.loadTestsFromTestCase(conversion.DeclaredEditionsTest)
            with mock.patch.object(mg, "ROOT", self.base), mock.patch.object(mg, "DATA", self.root / bridge.FAMILY):
                result = unittest.TestResult()
                suite.run(result)
            self.assertTrue(result.wasSuccessful(), result.errors + result.failures)


class MovedLockBuildTest(unittest.TestCase):
    """prepare, the private conversion, import and adoption agree on the rebased recipe and its input hash."""

    def setUp(self):
        self.case = conversion.ReviewedConversionTest()
        self.case.setUp()
        self.addCleanup(self.case.doCleanups)
        self.fixture = self.case.fixture
        baseline = json.loads(self.case.baseline.read_text("utf-8"))
        baseline["books"]["Genesis"]["editionId"] = GENESIS
        mg.write_json(self.case.baseline, baseline)

    def convert(self, output, engine, registry=None):
        with mock.patch.object(mg, "DATA", self.fixture.base / "empty-licenses"):
            return mg.convert_all(self.fixture.db, self.case.root, output, engine, font_directory=self.case.fonts,
                                  book_keys=["Genesis"], registry=registry, baseline_path=self.case.baseline,
                                  font_manifest_path=self.case.font_manifest)

    def test_changed_source_is_built_by_the_locked_engine_and_adopted_with_its_recipe(self):
        # Genesis is pinned to an artifact engine a made; the lock has since moved to engine c.
        first = self.convert(self.fixture.base / "first", OLD)
        spec = {k: v for k, v in first["registry"]["editions"][0].items() if k != "artifact"}
        entry = first["manifest"]["editions"][0]
        spec["releaseAsset"] = {"repo": bridge.EDITIONS_REPO, "tag": "mikraot-gedolot-old", "name": GENESIS + ".json.zst",
                                "sha256": entry["sha256"], "bytes": entry["size"],
                                "decodedSha256": entry["decodedSha256"], "inputHash": entry["inputHash"]}
        root = self.fixture.base / "repo/fixed-pages"
        (root / "fonts").mkdir(parents=True)
        (root / "fonts/Font.ttf").write_bytes(b"font")
        mg.write_json(root / "editions.json", {"editions": [spec]})
        mg.write_json(root / "private-engine.json", NEW_ENGINE)
        self.assertEqual(entry["inputHash"], fp.input_state(self.fixture.db, spec, {})[0])

        # A source edit makes the pinned artifact stale; the plan still signs the pinned recipe.
        self.fixture.db.execute("UPDATE line SET content='new next paragraph' WHERE id=1002")
        self.fixture.db.commit()
        plan = fp.sync(self.fixture.db, root / "editions.json", root)
        self.fixture.db.commit()
        self.assertTrue(plan[0]["needsBuild"])
        self.assertEqual(plan[0]["inputHash"], fp.input_state(self.fixture.db, spec, {})[0])
        plan_path = self.fixture.base / "plan.json"
        plan_path.write_text(json.dumps(plan), encoding="utf-8")
        handoff = self.fixture.base / "handoff"
        request = bridge.prepare(self.fixture.path, root / "editions.json", plan_path, root / "private-engine.json",
                                 handoff, "Otzaria/SeforimLibrary", 7, "b" * 40, "b" * 40)
        self.assertEqual(request["engine"], NEW_ENGINE)
        handed = fp.registry_editions(json.loads((handoff / "registry.json").read_text("utf-8")))[GENESIS]
        self.assertEqual(handed, bridge.build_spec(spec, NEW))
        self.assertEqual(request["inputHashes"], {GENESIS: fp.input_state(self.fixture.db, handed, {})[0]})
        self.assertNotEqual(request["inputHashes"][GENESIS], plan[0]["inputHash"])
        self.assertEqual(sorted(p.name for p in handoff.iterdir()), list(bridge.INPUT_FILES))
        bridge.input_digests(handoff, request)

        # The private build converts with the handed registry and its own engine commit.
        prepared = json.loads((self.case.book / "source-input.json").read_text("utf-8"))
        prepared["producerSourceRevision"] = "new-source"
        mg.write_json(self.case.book / "source-input.json", prepared)
        mg.write_json(self.case.book / "manifest.json", {
            "engineCommit": NEW, "pageCount": 1, "requiredRenderer": "0.2.0",
            "sourceFingerprints": mg.source_fingerprints(self.fixture.db, spec["books"]),
            "pagesSha256": mg.file_sha256(self.case.book / "pages.ndjson"),
            "inputSha256": mg.file_sha256(self.case.book / "source-input.json"),
            "payloadSequenceSha256": self.case.sequence})
        bundle = self.fixture.base / "bundle"
        result = self.convert(bundle, NEW, json.loads((handoff / "registry.json").read_text("utf-8")))
        self.assertEqual(result["registry"]["editions"][0]["recipe"], handed["recipe"])
        self.assertEqual(result["manifest"]["editions"][0]["inputHash"], request["inputHashes"][GENESIS])
        receipt = {"protocolVersion": 2, "requestId": request["requestId"], "engineCommit": NEW,
                   "files": {p.relative_to(bundle).as_posix(): mg.file_sha256(p)
                             for p in bundle.rglob("*") if p.is_file()}}
        (bundle / "approved-receipt.json").write_bytes(bridge.canonical(receipt) + b"\n")

        report = bridge.import_reviewed(self.fixture.path, root / "editions.json", bundle, request,
                                        self.fixture.base / "report.json")
        self.assertFalse(report[0]["needsBuild"])
        bridge.persist(root, bundle, request)
        adopted = fp.registry_editions(root / "editions.json")[GENESIS]
        self.assertEqual(adopted["recipe"], handed["recipe"])
        self.assertEqual(adopted["releaseAsset"]["inputHash"], request["inputHashes"][GENESIS])
        self.assertEqual(bridge.verify_adopted(root)["editions"], 1)
        # The adopted pin matches the next plan, so nothing is built again.
        again = fp.sync(self.fixture.db, root / "editions.json", root)
        self.fixture.db.commit()
        self.assertEqual(again[0]["inputHash"], adopted["releaseAsset"]["inputHash"])
        self.assertFalse(again[0]["needsBuild"])
        self.assertEqual({}, bridge.build_editions(json.loads((root / "editions.json").read_text("utf-8")), again,
                                                   NEW_ENGINE, [GENESIS]))

    def early_repo(self):
        """A registry whose Genesis pin went stale, as the freshly generated database shows it."""
        first = self.convert(self.fixture.base / "first", OLD)
        spec = {k: v for k, v in first["registry"]["editions"][0].items() if k != "artifact"}
        entry = first["manifest"]["editions"][0]
        spec["releaseAsset"] = {"repo": bridge.EDITIONS_REPO, "tag": "mikraot-gedolot-old", "name": GENESIS + ".json.zst",
                                "sha256": entry["sha256"], "bytes": entry["size"],
                                "decodedSha256": entry["decodedSha256"], "inputHash": entry["inputHash"]}
        root = self.fixture.base / "repo/fixed-pages"
        (root / "fonts").mkdir(parents=True)
        (root / "fonts/Font.ttf").write_bytes(b"font")
        mg.write_json(root / "editions.json", {"editions": [spec]})
        mg.write_json(root / "private-engine.json", NEW_ENGINE)
        return root

    def write_phase2(self):
        """What the release writes between generation and the release step, on the edition's own lines."""
        db = self.fixture.db
        line, book = db.execute("SELECT id,bookId FROM line WHERE id=1002").fetchone()
        db.execute("CREATE TABLE IF NOT EXISTS connection_type(id INTEGER PRIMARY KEY,name TEXT NOT NULL UNIQUE)")
        db.execute("CREATE TABLE IF NOT EXISTS link(id INTEGER PRIMARY KEY,sourceBookId INTEGER,targetBookId INTEGER,"
                   "sourceLineId INTEGER,targetLineId INTEGER,connectionTypeId INTEGER)")
        db.execute("INSERT OR IGNORE INTO connection_type(id,name) VALUES (99,'LINKER')")
        columns = [row[1] for row in db.execute("PRAGMA table_info(link)")]
        values = {"id": 990001, "sourceBookId": book, "targetBookId": book, "sourceLineId": line, "targetLineId": line,
                  "connectionTypeId": 99, "targetLineIndex": 0}
        used = [c for c in columns if c in values]
        db.execute(f"INSERT INTO link({','.join(used)}) VALUES ({','.join('?' * len(used))})", [values[c] for c in used])
        db.execute("INSERT INTO schema_meta VALUES ('otzaria.generation_ids.v1','{}')")
        db.commit()

    def test_early_request_is_kept_only_for_the_same_signed_inputs(self):
        root = self.early_repo()
        db = self.fixture.db
        registry = json.loads((root / "editions.json").read_text("utf-8"))
        self.assertEqual([r["needsBuild"] for r in bridge.early_plan(self.fixture.path, registry)], [False])
        db.execute("UPDATE line SET content='new next paragraph' WHERE id=1002")
        db.commit()
        before = self.fixture.path.read_bytes()
        plan = self.fixture.base / "plan.json"
        plan.write_text(json.dumps(bridge.early_plan(self.fixture.path, registry)), "utf-8")
        run = lambda out, reuse=None: bridge.prepare(self.fixture.path, root / "editions.json", plan, root / "private-engine.json",
            self.fixture.base / out, "Otzaria/SeforimLibrary", 7, "b" * 40, "b" * 40, reuse)
        early = run("early")
        self.assertEqual(self.fixture.path.read_bytes(), before)
        self.write_phase2()
        fresh = run("fresh")
        self.assertEqual(fresh["inputHashes"], early["inputHashes"])
        self.assertNotEqual(fresh["requestId"], early["requestId"])
        shutil.copytree(self.fixture.base / "early", self.fixture.base / "other")
        kept = run("late", self.fixture.base / "early")
        self.assertEqual(kept, early)
        self.assertFalse((self.fixture.base / "early").exists())
        bridge.input_digests(self.fixture.base / "late", kept)
        db.execute("UPDATE line SET content='later text' WHERE id=1002"); db.commit()
        plan.write_text(json.dumps(bridge.early_plan(self.fixture.path, registry)), "utf-8")
        again = run("late2", self.fixture.base / "other")
        self.assertNotEqual(again["inputHashes"], early["inputHashes"])
        self.assertTrue((self.fixture.base / "other").exists())

    def test_plan_from_other_inputs_is_refused(self):
        first = self.convert(self.fixture.base / "first", OLD)
        spec = {k: v for k, v in first["registry"]["editions"][0].items() if k != "artifact"}
        root = self.fixture.base / "repo/fixed-pages"
        root.mkdir(parents=True)
        mg.write_json(root / "editions.json", {"editions": [spec]})
        mg.write_json(root / "private-engine.json", NEW_ENGINE)
        plan_path = self.fixture.base / "plan.json"
        plan_path.write_text(json.dumps([{"editionId": GENESIS, "inputHash": "0" * 64, "needsBuild": True}]),
                             encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "belongs to other inputs"):
            bridge.prepare(self.fixture.path, root / "editions.json", plan_path, root / "private-engine.json",
                           self.fixture.base / "handoff", "Otzaria/SeforimLibrary", 7, "b" * 40, "b" * 40)
        self.assertFalse((self.fixture.base / "handoff").exists())


if __name__ == "__main__":
    unittest.main()
