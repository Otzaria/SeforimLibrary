import copy
import json
from pathlib import Path
import unittest
from unittest import mock

import zstandard

import book_engines as books
import fixed_pages as fp
import private_fixed_page_engine as bridge
import test_fixed_pages_v2 as v2

BOOK = "rambam-teshuva"
ENGINE = {"ref": "books-v1", "repo": bridge.PRIVATE_REPO, "sha": "c" * 40}
PIN = {"repo": bridge.EDITIONS_REPO, "tag": "old", "name": BOOK + ".json.zst", "sha256": "1" * 64, "bytes": 5,
       "decodedSha256": "2" * 64, "inputHash": "3" * 64}


class BookEnginesTest(unittest.TestCase):
    """prepare, import and adopt on a registry that also holds a family edition waiting for its own build."""

    def setUp(self):
        self.fixture = v2.FormatTwoTest()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.base, self.db = self.fixture.base, self.fixture.db
        self.work, self.root = self.base / "work", self.base / "fixed-pages"
        self.root.mkdir()
        self.spec = {key: value for key, value in self.fixture.spec.items() if key != "artifact"} | {"releaseAsset": PIN}
        family = copy.deepcopy(self.spec) | {"id": "mikra-genesis-complete", "title": "אחר",
                                             "releaseAsset": PIN | {"name": "mikra-genesis-complete.json.zst"}}
        self.registry = self.root / "editions.json"
        self.registry.write_bytes(bridge.canonical({"editions": [family, self.spec]}) + b"\n")
        (self.root / "book-engine.json").write_bytes(bridge.canonical(ENGINE))
        with self.db:
            plan = fp.sync(self.db, self.registry, self.root, release_dir=self.base)
        self.assertTrue(all(row["needsBuild"] for row in plan))
        self.plan = self.base / "plan.json"
        self.plan.write_text(json.dumps(plan), encoding="utf-8")
        self.hash = next(row["inputHash"] for row in plan if row["editionId"] == BOOK)

    def prepare(self, published=False, skip=()):
        with mock.patch.object(books, "published", side_effect=published if callable(published) else None,
                               return_value=False):
            return books.prepare(self.base / "seforim.db", self.registry, self.plan, self.root / "book-engine.json",
                                 self.work, "Otzaria/SeforimLibrary", 7, "b" * 40, "b" * 40, skip)

    def artifact(self, path, **more):
        value = {"editionId": BOOK, "inputHash": self.hash, "formatVersion": 2, "pages": [self.fixture.record()]} | more
        path.write_bytes(zstandard.ZstdCompressor().compress(json.dumps(value, ensure_ascii=False).encode()))

    def approve(self, request, approval=None, **more):
        candidate = self.work / "reviewed"
        candidate.mkdir()
        self.artifact(candidate / f"{BOOK}.json.zst", **more)
        (candidate / "LICENSE").write_text("license")
        entry = {key: value for key, value in self.spec.items() if key != "releaseAsset"} | {"artifact": BOOK + ".json.zst"}
        (candidate / "registry.json").write_bytes(bridge.canonical({"editions": [entry]}))
        receipt = {"requestId": request["requestId"], "approval": approval or {"kind": "manual-dispatch"},
                   "files": {path.name: bridge.file_hash(path) for path in candidate.iterdir()}}
        (candidate / "approved-receipt.json").write_bytes(bridge.canonical(receipt))

    def load(self):
        return books.import_books(self.base / "seforim.db", self.registry, self.work, self.base / "report.json")

    def stored(self):
        return self.db.execute("SELECT count(*) FROM fixed_page_page WHERE editionId=?", (BOOK,)).fetchone()[0]

    def test_a_changed_book_is_built_imported_and_pinned(self):
        request = self.prepare()
        self.assertEqual((request["mode"], request["engine"], request["editions"]), ("book", ENGINE, [BOOK]))
        self.assertEqual(request["inputHashes"], {BOOK: self.hash})
        bridge.input_digests(self.work / "input", request)
        handed = json.loads((self.work / "input/registry.json").read_text("utf-8"))["editions"]
        self.assertEqual(handed, [self.spec])
        self.approve(request)
        pins = self.load()
        self.assertEqual(self.stored(), 1)
        tag = f"{BOOK}-{self.hash}"
        self.assertEqual((pins[BOOK]["tag"], pins[BOOK]["inputHash"]), (tag, self.hash))
        report = {row["editionId"]: row["needsBuild"] for row in json.loads((self.base / "report.json").read_text())}
        self.assertEqual(report, {BOOK: False, "mikra-genesis-complete": True})
        staging = self.work / "releases" / tag
        manifest = json.loads((staging / "manifest.json").read_text("utf-8"))
        self.assertEqual((manifest["tag"], manifest["family"], manifest["editions"][0]["pageCount"]), (tag, BOOK, 1))
        self.assertEqual(sorted(path.name for path in staging.iterdir()), ["LICENSE", "manifest.json", BOOK + ".json.zst"])
        # The import of the family runs later with the registry of the checkout, and keeps these pages.
        with self.db:
            again = fp.sync(self.db, self.registry, self.root, artifact_dir=staging.parent)
        self.assertFalse(next(row["needsBuild"] for row in again if row["editionId"] == BOOK))
        self.assertEqual(self.stored(), 1)
        before = json.loads(self.registry.read_text("utf-8"))["editions"]
        books.adopt(self.root, pins)
        after = json.loads(self.registry.read_text("utf-8"))["editions"]
        self.assertEqual(after, [before[0], before[1] | {"releaseAsset": pins[BOOK]}])
        self.assertEqual(self.registry.read_bytes(), bridge.canonical({"editions": after}) + b"\n")

    def test_a_published_layout_of_the_same_text_is_only_imported(self):
        def published(edition, input_hash, directory):
            self.assertEqual((edition, input_hash), (BOOK, self.hash))
            self.artifact(directory / f"{BOOK}.json.zst")
            return True
        self.assertIsNone(self.prepare(published))
        self.assertFalse((self.work / "input").exists())
        self.assertEqual(self.load()[BOOK]["tag"], f"{BOOK}-{self.hash}")
        self.assertEqual(self.stored(), 1)
        self.assertFalse((self.work / "releases").exists())

    def test_nothing_is_asked_for_what_is_ready_or_may_be_lost(self):
        self.assertIsNone(self.prepare(skip={BOOK}))
        self.assertFalse(self.work.exists())
        plan = json.loads(self.plan.read_text("utf-8"))
        self.plan.write_text(json.dumps([row | {"needsBuild": row["editionId"] != BOOK} for row in plan]))
        self.assertIsNone(self.prepare())
        self.assertFalse(self.work.exists())

    def test_a_plan_of_another_text_is_refused(self):
        with self.db:
            self.db.execute("UPDATE line SET content='אחר' WHERE id=1002")
        with self.assertRaisesRegex(ValueError, "other inputs"):
            self.prepare()

    def test_nothing_is_stored_unless_the_bundle_fits(self):
        def text():
            with self.db:
                self.db.execute("UPDATE line SET content='אחר' WHERE id=1002")

        def file():
            (self.work / "reviewed/LICENSE").write_text("other")

        def entry():
            value = json.loads(self.registry.read_text("utf-8"))
            value["editions"][1]["recipe"]["rules"] = {"rev": 2}
            self.registry.write_bytes(bridge.canonical(value))
        request = self.prepare()
        small = {"kind": "small-change", "editions": {BOOK: {"previousSha256": "9" * 64, "changedPages": [1]}}}
        original = self.registry.read_bytes()
        for change, message, options in ((None, "another edition", {"editionId": "x"}),
                                         (None, "another edition than the published", {"approval": small}),
                                         (file, "changed before its import", {}), (entry, "registry entry", {}),
                                         (text, "other inputs", {})):
            with self.subTest(message=message):
                self.approve(request, **options)
                if change:
                    change()
                with self.assertRaisesRegex(ValueError, message):
                    self.load()
                self.assertEqual(self.stored(), 0)
                self.assertFalse((self.work / "pins.json").exists())
                self.registry.write_bytes(original)
                books.shutil.rmtree(self.work / "reviewed")
                books.shutil.rmtree(self.work / "artifacts", ignore_errors=True)

    def test_a_release_is_reused_only_if_it_holds_exactly_this_build(self):
        directory, source = self.base / "reused", self.base / "source"
        directory.mkdir()
        source.mkdir()
        self.artifact(source / f"{BOOK}.json.zst")
        pin, count = books.describe(source / f"{BOOK}.json.zst", BOOK, self.hash, books.release_tag(BOOK, self.hash))
        manifest = bridge.release_manifest(pin["tag"], {}, {BOOK: pin}, {BOOK: count}, {})

        def release(value, **more):
            (source / "manifest.json").write_bytes(bridge.canonical(value))
            return {"assets": [{"name": path.name, "size": path.stat().st_size, "digest": "sha256:" + bridge.file_hash(path)}
                               for path in source.iterdir()]} | more

        def attempt(found):
            import fixed_page_release_assets as assets
            with mock.patch.object(bridge, "_editions_release", return_value=found), \
                    mock.patch.object(assets, "download", side_effect=lambda url, to, pin: books.shutil.copyfile(
                        source / pin["name"], to)):
                return books.published(BOOK, self.hash, directory)
        self.assertFalse(attempt(None))
        self.assertFalse(attempt(release(manifest, draft=True)))
        self.assertTrue(attempt(release(manifest)))
        other = copy.deepcopy(manifest)
        other["editions"][0]["inputHash"] = "0" * 64
        with self.assertRaisesRegex(ValueError, "describes another edition"):
            attempt(release(other))


class BookRequestTest(unittest.TestCase):
    def request(self, mode, ref, edition):
        value = {"protocolVersion": 1, "mode": mode, "libraryCommit": "b" * 40, "engine": ENGINE | {"ref": ref},
                 "requester": {"repo": "Otzaria/SeforimLibrary", "runId": 10, "headSha": "b" * 40},
                 "source": {"file": "source.db.zst", "sha256": "c" * 64, "registrySha256": "d" * 64},
                 "editions": [edition], "inputHashes": {edition: "e" * 64}}
        return value | {"requestId": bridge.request_id(value)}

    def test_each_mode_has_its_own_engines_editions_and_workflow(self):
        self.assertEqual(set(bridge.MODES), set(bridge.RUNNER_WORKFLOWS))
        family, book = ("engine-r031-v1", "mikra-genesis-complete"), ("books-v1", BOOK)
        bridge.validate_request(self.request("rebuild", *family))
        bridge.validate_request(self.request("book", *book))
        for mode, ref, edition in (("rebuild", *book), ("book", *family), ("book", book[0], family[1]),
                                   ("book", family[0], book[1]), ("other", *book), ("book", book[0], "../x")):
            with self.subTest(mode=mode, ref=ref, edition=edition), self.assertRaises(ValueError):
                bridge.validate_request(self.request(mode, ref, edition))

    def test_a_book_is_requested_from_its_own_workflow(self):
        request, calls = self.request("book", "books-v1", BOOK), []

        def runner(endpoint, payload=None, raw=False):
            calls.append((endpoint, payload))
            return {"workflow_runs": []}
        with mock.patch.object(bridge, "api", return_value={"sha": ENGINE["sha"]}), \
                mock.patch.object(bridge, "runner_api", side_effect=runner):
            self.assertFalse(bridge.ensure(request, bridge.input_tag(request), Path("unused")))
        sent = [endpoint for endpoint, payload in calls if payload]
        self.assertEqual(sent, ["actions/workflows/book.yml/dispatches"])

    def test_the_lock_of_this_repository(self):
        engine, rebuild = bridge.read_lock(fp.ROOT / "fixed-pages/book-engine.json")
        self.assertRegex(engine["ref"], bridge.MODES["book"][0])
        self.assertRegex(engine["sha"], bridge.SHA)
        self.assertEqual((engine["repo"], rebuild), (bridge.PRIVATE_REPO, []))


if __name__ == "__main__":
    unittest.main()
