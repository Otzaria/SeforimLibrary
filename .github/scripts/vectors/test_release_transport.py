"""Release publication reconciliation and completed-release inspection, without GitHub."""
import contextlib
import copy
import hashlib
import io
import json
import re
from pathlib import Path
import subprocess
import sys
import tempfile
import types
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import ledger_backup as lb
import release_transport as rt
from urllib.parse import unquote


class FakeGitHub(rt.GitHub):
    def __init__(self):
        super().__init__("Otzaria/SeforimLibrary", attempts=3, timeout=1)
        self.releases, self.data, self.actions, self.failures = {}, {}, [], {}
        self.downloads, self.asset_ids = [], 0

    def release(self, tag):
        return copy.deepcopy(self.releases.get(tag))

    def put(self, tag, name, data):
        self.data[tag, name] = data
        info = self.releases[tag]
        info["assets"] = [asset for asset in info["assets"] if asset["name"] != name]
        self.asset_ids += 1
        info["assets"].append({"id": self.asset_ids, "name": name, "size": len(data),
                               "digest": "sha256:" + hashlib.sha256(data).hexdigest(),
                               "state": "uploaded"})

    def put_incomplete(self, tag, name):
        """What GitHub keeps of an upload that was cut off: the name, held by no bytes."""
        self.put(tag, name, b"")
        self.releases[tag]["assets"][-1].update(state="starter", digest=None)

    def seed(self, tag, files=None, draft=False, target="a" * 40):
        self.releases[tag] = {"id": len(self.releases) + 1, "draft": draft,
                              "prerelease": True, "target_commitish": target,
                              "body": "", "assets": [], "_assets_complete": True}
        for name, data in (files or {}).items():
            self.put(tag, name, data)

    def call(self, args, retry=True, timeout=None):
        self.actions.append(list(args))
        if args[:3] == ["api", "--method", "DELETE"]:
            number = int(args[3].removeprefix(f"repos/{self.repo}/releases/assets/"))
            tag, asset = next((tag, asset) for tag, info in self.releases.items()
                              for asset in info["assets"] if asset["id"] == number)
            self.releases[tag]["assets"].remove(asset)
            del self.data[tag, asset["name"]]
            return ""
        action, tag = args[1:3]
        name = Path(args[3]).name if action == "upload" else action
        failures = self.failures.get((action, name), [])
        failure = failures.pop(0) if failures else None
        if failure in ("timeout_before", "forbidden"):
            raise RuntimeError("HTTP 403 forbidden" if failure == "forbidden" else "transfer timed out")
        if action == "create":
            if tag in self.releases:
                raise RuntimeError("release already exists")
            self.seed(tag, draft="--draft" in args, target=args[args.index("--target") + 1])
            self.releases[tag]["prerelease"] = "--prerelease=true" in args
            self.releases[tag]["body"] = Path(args[args.index("--notes-file") + 1]).read_text()
        elif action == "upload":
            if (tag, name) in self.data:
                raise RuntimeError("asset already exists")
            if failure in ("cut_off", "cut_off_forbidden"):
                self.put_incomplete(tag, name)
                raise RuntimeError("HTTP 403 forbidden" if failure == "cut_off_forbidden"
                                   else "read: connection reset by peer")
            data = Path(args[3]).read_bytes()
            self.put(tag, name, b"corrupt" if failure == "mismatch_after" else data)
        elif action == "edit":
            if "--notes-file" in args:
                self.releases[tag]["body"] = Path(args[args.index("--notes-file") + 1]).read_text()
            else:
                self.releases[tag]["draft"] = False
        elif action == "download":
            name = args[args.index("--pattern") + 1]
            output = Path(args[args.index("--output") + 1])
            self.downloads.append((tag, name, output))
            data = self.data[tag, name]
            output.write_bytes(data[:max(1, len(data) // 2)] if failure == "partial_timeout" else data)
        else:
            raise AssertionError(args)
        if failure in ("timeout_after", "mismatch_after", "partial_timeout"):
            raise RuntimeError("transfer timed out")
        return ""


class ApiGitHub(FakeGitHub):
    """FakeGitHub read through the real GitHub.release, over a REST API that hides drafts
    from releases/tags/<tag> as GitHub does."""

    release = rt.GitHub.release
    draft = rt.GitHub.draft

    def call(self, args, retry=True, timeout=None):
        if args[0] != "api" or "--method" in args:
            return super().call(args, retry, timeout)
        self.actions.append(list(args))
        path = args[1].split("?")[0]
        prefix = f"repos/{self.repo}/releases"
        if path.startswith(prefix + "/tags/"):
            info = self.releases.get(unquote(path[len(prefix + "/tags/"):]))
            if info is None or info["draft"]:
                raise RuntimeError("HTTP 404: Not Found")
            return json.dumps({k: v for k, v in info.items() if k != "_assets_complete"})
        if path == prefix:
            page = int(re.search(r"[?&]page=(\d+)", args[1]).group(1))
            listed = [{"tag_name": tag, **{k: v for k, v in info.items() if k != "_assets_complete"}}
                      for tag, info in self.releases.items()] + self.extra
            return json.dumps(listed[(page - 1) * 100:page * 100])
        if path.startswith(prefix + "/") and path.endswith("/assets"):
            number = int(path.split("/")[-2])
            info = next(i for i in self.releases.values() if i["id"] == number)
            page = int(re.search(r"[?&]page=(\d+)", args[1]).group(1))
            return json.dumps(info["assets"][(page - 1) * 100:page * 100])
        raise AssertionError(args)


class TransportFixture(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.client = FakeGitHub()
        self.notes = self.root / "notes.md"
        self.notes.write_text("A verified test release.\n")
        self.receipt = self.root / "receipt.json"
        self.paths = []
        for name in ("segment.oxv.zst", "gates.json", "vectors.manifest.json"):
            path = self.root / name
            path.write_bytes(name.encode())
            self.paths.append(path)
        self.sleep = mock.patch.object(rt.time, "sleep")
        self.sleep.start()
        self.addCleanup(self.sleep.stop)

    def publish(self, **kwargs):
        return rt.publish(self.client, "vectors-v41", "Vectors", "a" * 40, self.notes,
                          True, self.paths, self.receipt, **kwargs)

    def mutations(self):
        return [args for args in self.client.actions if args[1] in ("create", "upload", "edit")]

    def deletions(self):
        return [args[-1] for args in self.client.actions if "DELETE" in args]


class Transport(TransportFixture):
    def test_missing_api_digest_is_reused_only_for_same_immutable_asset_version(self):
        self.client.seed("v", {"object.bin": b"first"})
        asset = self.client.release("v")["assets"][0]
        asset.pop("digest")
        asset["updated_at"] = "2026-11-30T00:00:00Z"
        first = hashlib.sha256(b"first").hexdigest()
        self.assertEqual(self.client.digest("v", asset), first)
        self.assertEqual(self.client.digest("v", dict(asset)), first)
        self.assertEqual(len(self.client.downloads), 1)
        # Clobbering a same-name/same-size object gives another immutable ID or
        # metadata revision. Neither may reuse the earlier authenticated bytes.
        for field, value in (("id", asset["id"] + 99),
                             ("updated_at", "2026-11-30T00:00:01Z")):
            self.client.data["v", "object.bin"] = b"other"
            changed = dict(asset, **{field: value})
            self.assertEqual(self.client.digest("v", changed), hashlib.sha256(b"other").hexdigest())
        self.assertEqual(len(self.client.downloads), 3)
        # An incomplete/legacy asset cannot establish a reusable digest receipt.
        for override in ({"id": None}, {"updated_at": None}, {"state": "new"}):
            changed = dict(asset, **override)
            before = len(self.client.downloads)
            self.client.digest("v", changed)
            self.client.digest("v", changed)
            self.assertEqual(len(self.client.downloads), before + 2)
        # An API SHA remains authoritative and needs no fallback transfer.
        before = len(self.client.downloads)
        self.assertEqual(self.client.digest("v", dict(asset, digest="sha256:" + "f" * 64)), "f" * 64)
        self.assertEqual(len(self.client.downloads), before)

    def test_failed_digest_download_does_not_populate_the_process_cache(self):
        self.client.seed("v", {"object.bin": b"first"})
        asset = dict(self.client.release("v")["assets"][0], digest=None,
                     updated_at="2026-11-30T00:00:00Z")
        self.client.failures[("download", "download")] = ["forbidden"]
        with self.assertRaisesRegex(RuntimeError, "403"):
            self.client.digest("v", asset)
        self.assertEqual(self.client._digest_cache, {})
        self.assertEqual(self.client.digest("v", asset), hashlib.sha256(b"first").hexdigest())
        self.assertEqual(len(self.client.downloads), 1)

    def test_publish_uploads_in_order_finalizes_and_repeated_call_mutates_nothing(self):
        result = self.publish()
        self.assertTrue(result["published"])
        self.assertEqual([args[1] for args in self.mutations()], ["create", "upload", "upload", "upload", "edit"])
        self.assertEqual([Path(args[3]).name for args in self.mutations() if args[1] == "upload"],
                         [path.name for path in self.paths])
        count = len(self.mutations())
        self.assertEqual(self.publish(), result)
        self.assertEqual(len(self.mutations()), count)
        self.assertEqual(json.loads(self.receipt.read_text()), result)
        self.assertTrue(all("--clobber" not in args for args in self.client.actions))

    def test_stage_only_never_finalizes_and_requires_identical_intent_to_resume(self):
        result = self.publish(stage_only=True)
        self.assertTrue(result["staged"])
        self.assertFalse(result["published"])
        self.assertFalse(any(args[1] == "edit" for args in self.mutations()))
        self.paths[0].write_bytes(b"different intent")
        with self.assertRaisesRegex(ValueError, "another publication identity"):
            self.publish()
        self.paths[0].write_bytes(self.paths[0].name.encode())
        self.assertTrue(self.publish()["published"])
        self.assertEqual(sum(args[1] == "upload" for args in self.mutations()), 3)

    def test_empty_owned_draft_requires_explicit_recovery_then_publishes(self):
        self.client.seed("vectors-v41", draft=True)
        self.client.releases["vectors-v41"]["body"] = "<!-- otzaria-vector-intent:" + "f" * 64 + " -->"
        with self.assertRaisesRegex(ValueError, "another publication identity"):
            self.publish()
        result = self.publish(recover_empty=True)
        self.assertTrue(result["published"])
        self.assertFalse(any(args[1] in ("create", "delete") for args in self.mutations()))

    def test_lost_recovery_edit_response_is_reconciled_without_repeating_mutation(self):
        self.client.seed("vectors-v41", draft=True)
        self.client.releases["vectors-v41"]["body"] = "<!-- otzaria-vector-intent:" + "f" * 64 + " -->"
        self.client.failures[("edit", "edit")] = ["timeout_after"]
        self.assertTrue(self.publish(recover_empty=True)["published"])
        self.assertEqual(sum("--notes-file" in args for args in self.mutations()), 1)

    def test_empty_recovery_never_claims_foreign_target_policy_or_uploaded_data(self):
        for change in ({"body": "unrelated draft"}, {"target_commitish": "b" * 40},
                       {"prerelease": False}, {"asset": True}):
            with self.subTest(change=change):
                self.client.seed("vectors-v41", draft=True)
                self.client.releases["vectors-v41"]["body"] = "<!-- otzaria-vector-intent:" + "f" * 64 + " -->"
                if change == {"asset": True}:
                    self.client.put("vectors-v41", "partial.bin", b"preserve")
                else:
                    self.client.releases["vectors-v41"].update(change)
                self.client.actions.clear()
                before = self.client.release("vectors-v41")
                with self.assertRaisesRegex(ValueError, "empty draft changed|not owned"):
                    self.publish(recover_empty=True)
                self.assertEqual(self.client.release("vectors-v41"), before)
                self.assertEqual(self.mutations(), [])

    def test_recovery_rereads_and_refuses_an_interleaved_upload(self):
        self.client.seed("vectors-v41", draft=True)
        self.client.releases["vectors-v41"]["body"] = "<!-- otzaria-vector-intent:" + "f" * 64 + " -->"
        release = self.client.release
        calls = 0
        def changed(tag):
            nonlocal calls
            calls += 1
            if calls == 2:
                self.client.put(tag, "interleaved.bin", b"preserve")
            return release(tag)
        with mock.patch.object(self.client, "release", changed):
            with self.assertRaisesRegex(ValueError, "empty draft changed"):
                self.publish(recover_empty=True)
        self.assertEqual(self.mutations(), [])

    def test_ambiguous_create_upload_and_finalize_are_reconciled_once(self):
        self.client.failures = {("create", "create"): ["timeout_after"],
                                ("upload", self.paths[0].name): ["timeout_after"],
                                ("edit", "edit"): ["timeout_after"]}
        self.assertTrue(self.publish()["published"])
        self.assertEqual([args[1] for args in self.mutations()], ["create", "upload", "upload", "upload", "edit"])

    def test_transient_upload_retries_but_permission_failure_does_not(self):
        self.client.failures[("upload", self.paths[0].name)] = ["timeout_before"]
        self.assertTrue(self.publish()["published"])
        self.assertEqual(sum(args[1] == "upload" for args in self.mutations()), 4)
        self.client = FakeGitHub()
        self.receipt.unlink()
        self.client.failures[("upload", self.paths[0].name)] = ["forbidden"]
        with self.assertRaisesRegex(RuntimeError, "403"):
            self.publish()
        self.assertEqual(sum(args[1] == "upload" for args in self.mutations()), 1)
        self.assertFalse(self.receipt.exists())
        self.assertTrue(self.client.releases["vectors-v41"]["draft"])

    def test_mismatched_ambiguous_upload_leaves_draft_and_never_overwrites(self):
        self.client.failures[("upload", self.paths[0].name)] = ["mismatch_after"]
        with self.assertRaisesRegex(ValueError, "mismatched"):
            self.publish()
        self.assertFalse(self.receipt.exists())
        self.assertTrue(self.client.releases["vectors-v41"]["draft"])
        self.assertFalse(any(args[1] == "edit" for args in self.mutations()))
        self.assertEqual(self.client.data["vectors-v41", self.paths[0].name], b"corrupt")

    def test_a_cut_off_upload_is_removed_and_sent_again(self):
        # v42 to v44: a 1.9 GB upload that was cut off left its name in the draft, and every
        # later run stopped at it until someone deleted it by hand.
        for client in (FakeGitHub(), ApiGitHub()):
            with self.subTest(client=type(client).__name__):
                self.client = client
                client.extra = []
                client.failures[("upload", self.paths[0].name)] = ["cut_off"]
                self.assertTrue(self.publish(recover_empty=True)["published"])
                self.assertEqual(self.deletions(), [f"repos/{client.repo}/releases/assets/1"])
                self.assertEqual(client.data["vectors-v41", self.paths[0].name], self.paths[0].read_bytes())
                self.assertEqual(sum(args[1] == "upload" for args in self.mutations()), 4)

    def test_what_an_earlier_run_left_does_not_block_the_next(self):
        self.publish(stage_only=True)
        self.client.put_incomplete("vectors-v41", self.paths[0].name)
        left = self.client.release("vectors-v41")["assets"][-1]["id"]
        self.client.actions.clear()
        self.assertTrue(self.publish(recover_empty=True)["published"])
        self.assertEqual(self.deletions(), [f"repos/{self.client.repo}/releases/assets/{left}"])
        self.assertEqual([args[1] for args in self.mutations()], ["upload", "edit"])

    def test_a_cut_off_upload_that_cannot_be_retried_reports_its_own_error(self):
        self.client.failures[("upload", self.paths[0].name)] = ["cut_off_forbidden"]
        with self.assertRaisesRegex(RuntimeError, "403"):
            self.publish(recover_empty=True)
        self.assertEqual(self.client.releases["vectors-v41"]["assets"], [])
        self.assertTrue(self.client.releases["vectors-v41"]["draft"])

    def test_only_an_incomplete_asset_of_our_own_unpublished_draft_is_removed(self):
        name = self.paths[0].name
        def complete(info):
            self.client.put("vectors-v41", name, b"corrupt")
        def published(info):
            info["draft"] = False
        def unmarked(info):
            info["body"] = "someone's draft"
        def another(info):
            info["id"] += 100
        def target(info):
            info["target_commitish"] = "b" * 40
        def policy(info):
            info["prerelease"] = not info["prerelease"]
        for change in (complete, published, unmarked, another, target, policy):
            for when in ("before", "between"):
                with self.subTest(change=change.__name__, when=when):
                    self.client = FakeGitHub()
                    self.publish(stage_only=True)
                    self.client.put_incomplete("vectors-v41", name)
                    self.client.actions.clear()
                    info = self.client.releases["vectors-v41"]
                    if when == "before":
                        if change is another:
                            continue
                        change(info)
                        with self.assertRaises(ValueError):
                            self.publish(recover_empty=True)
                    else:
                        # The draft changes after it was read, before anything is deleted.
                        read, release = [], self.client.release
                        def changing(tag):
                            result = release(tag)
                            if not read:
                                change(info)
                            read.append(tag)
                            return result
                        with mock.patch.object(self.client, "release", changing):
                            with self.assertRaises(ValueError):
                                self.publish(recover_empty=True)
                    self.assertEqual(self.deletions(), [])
                    self.assertEqual(self.mutations(), [])
        self.client = FakeGitHub()
        self.publish(stage_only=True)
        self.client.put_incomplete("vectors-v41", name)
        with self.assertRaisesRegex(ValueError, "different digest"):
            self.publish()  # without the lease nothing is removed
        self.assertEqual(self.deletions(), [])

    def test_the_draft_is_checked_again_before_each_incomplete_asset_is_deleted(self):
        self.publish(stage_only=True)
        for path in self.paths[:2]:
            self.client.put_incomplete("vectors-v41", path.name)
        original = self.client.call

        def publish_after_first_delete(args, **kwargs):
            result = original(args, **kwargs)
            if "DELETE" in args:
                self.client.releases["vectors-v41"]["draft"] = False
            return result

        with mock.patch.object(self.client, "call", publish_after_first_delete):
            with self.assertRaises(ValueError):
                self.publish(recover_empty=True)
        self.assertEqual(len(self.deletions()), 1)
        self.assertEqual(self.client.release("vectors-v41")["assets"][-1]["state"], "starter")

    def test_interleaved_premature_publication_stops_all_later_appends(self):
        original = self.client.call
        def publish_between_files(args, retry=True, timeout=None):
            result = original(args, retry, timeout)
            if args[1] == "upload":
                self.client.releases[args[2]]["draft"] = False
            return result
        with mock.patch.object(self.client, "call", side_effect=publish_between_files):
            with self.assertRaisesRegex(ValueError, "published before"):
                self.publish()
        self.assertEqual(sum(args[1] == "upload" for args in self.mutations()), 1)
        self.assertFalse(self.receipt.exists())

    def test_published_missing_wrong_or_extra_assets_are_never_repaired_by_mutation(self):
        for fault in ("missing", "wrong", "extra", "target"):
            with self.subTest(fault=fault):
                self.client = FakeGitHub()
                self.publish()
                if fault == "missing":
                    self.client.releases["vectors-v41"]["assets"].pop(0)
                elif fault == "wrong":
                    self.client.put("vectors-v41", self.paths[0].name, b"bad digest")
                elif fault == "extra":
                    self.client.put("vectors-v41", "unexpected.json", b"extra")
                else:
                    self.client.releases["vectors-v41"]["target_commitish"] = "b" * 40
                count = len(self.mutations())
                with self.assertRaises(ValueError):
                    self.publish()
                self.assertEqual(len(self.mutations()), count)

    def test_shared_backup_preserves_other_families_and_uploads_manifest_last(self):
        tag = "vectors-ledger-v41"
        # Legacy tar backup from another family remains untouched.
        self.client.seed(tag, {"old-family.tar.zst": b"previous backup"})
        results = []
        for family in ("familyA-12345678", "familyB-87654321"):
            source = self.root / family
            source.mkdir()
            (source / "records.bin").write_bytes((family * 150).encode())
            result = lb.create(source, self.root / (family + "-backup"), self.client,
                               tag, name=family, codec="gzip", chunk_size=1024)
            files = [*result["new_assets"], result["manifest"]]
            receipt = self.root / (family + ".json")
            published = rt.backup(self.client, tag, "Ledger", "a" * 40, self.notes, files, receipt)
            self.assertEqual(set(published["assets"]), {Path(path).name for path in files})
            self.assertEqual(Path(self.mutations()[-1][3]).name, Path(result["manifest"]).name)
            self.assertFalse(self.client.releases[tag]["draft"])
            results.append((result, files, receipt))
        self.assertEqual(self.client.data[tag, "old-family.tar.zst"], b"previous backup")
        count = len(self.mutations())
        rt.backup(self.client, tag, "Ledger", "a" * 40, self.notes, results[0][1], results[0][2])
        self.assertEqual(len(self.mutations()), count)
        lb.restore(Path(results[0][0]["manifest"]), self.client, self.root / "restored-familyA")
        self.assertEqual((self.root / "restored-familyA" / "records.bin").read_bytes(),
                         (self.root / "familyA-12345678" / "records.bin").read_bytes())
        self.assertTrue(all("--clobber" not in args for args in self.client.actions))

    def test_backup_conflict_is_detected_before_sending_any_chunk(self):
        source = self.root / "ledger"
        source.mkdir()
        (source / "records.bin").write_bytes(b"data")
        tag = "vectors-ledger-v41"
        result = lb.create(source, self.root / "backup", self.client, tag, codec="gzip")
        self.client.seed(tag, {Path(result["manifest"]).name: b"another family backup"})
        with self.assertRaisesRegex(ValueError, "manifest has a different digest"):
            rt.backup(self.client, tag, "Ledger", "a" * 40, self.notes,
                      [*result["new_assets"], result["manifest"]], self.receipt)
        self.assertEqual(self.mutations(), [])

    def test_backup_new_shell_is_a_prerelease_and_missing_parent_object_blocks_next_manifest(self):
        source = self.root / "ledger"
        source.mkdir()
        (source / "records.bin").write_bytes(b"data" * 2000)
        tag = "vectors-ledger-v41"
        first = lb.create(source, self.root / "backup-1", self.client, tag, codec="gzip")
        rt.backup(self.client, tag, "Ledger", "a" * 40, self.notes,
                  [*first["new_assets"], first["manifest"]], self.receipt)
        self.assertFalse(self.client.releases[tag]["draft"])
        self.assertTrue(self.client.releases[tag]["prerelease"])
        second = lb.create(source, self.root / "backup-2", self.client, "vectors-ledger-v42",
                           previous_manifest=Path(first["manifest"]), codec="gzip")
        self.assertEqual(second["new_assets"], [])
        asset = Path(first["new_assets"][0]).name
        self.client.releases[tag]["assets"] = [row for row in self.client.releases[tag]["assets"]
                                                if row["name"] != asset]
        count = len(self.mutations())
        with self.assertRaisesRegex(ValueError, "absent"):
            rt.backup(self.client, "vectors-ledger-v42", "Ledger", "a" * 40, self.notes,
                      [second["manifest"]], self.root / "receipt-2.json")
        self.assertEqual(len(self.mutations()), count)
        self.assertNotIn("vectors-ledger-v42", self.client.releases)

    def test_download_reconciles_complete_timeout_and_retries_partial_into_fresh_path(self):
        for failure, attempts in (("timeout_after", 1), ("partial_timeout", 2)):
            with self.subTest(failure=failure):
                self.client = FakeGitHub()
                self.client.seed("v", {"data.zst": b"0123456789"})
                self.client.failures[("download", "download")] = [failure]
                asset = self.client.release("v")["assets"][0]
                target = self.root / "downloaded"
                self.client.download("v", asset, target)
                self.assertEqual(target.read_bytes(), b"0123456789")
                self.assertEqual(len(self.client.downloads), attempts)
                self.assertEqual(len({row[2] for row in self.client.downloads}), attempts)


class Inspection(TransportFixture):
    def fixture(self):
        self.identity = {"text": {"line_text_version": 1, "key_version": 1},
                         "model": {"family_id": "unit-test@revision", "max_tokens": 128},
                         "store": {"backend_id": "oxv", "store_format_version": 2,
                                   "vector_precision": "i8-sym-vec"}}
        self.digest = "b" * 64
        self.identity_file = self.root / "identity.json"
        self.identity_file.write_text(json.dumps({"identity": self.identity, "identityDigest": self.digest}))
        self.stem = f"otzaria-vectors-{self.digest[:8]}-v41-base"
        data = b"compressed segment bytes"
        self.manifest = {"format": "otzaria-vectors-release", "formatVersion": 1, "kind": "base",
                         "identity": copy.deepcopy(self.identity), "identityDigest": self.digest,
                         "fromLibraryVersion": 0, "toLibraryVersion": 41,
                         "libraryReleaseTag": "v41-library", "segmentId": "c" * 32,
                         "packageDigest": "d" * 64, "codecParamsSha256": "e" * 64,
                         "segment": {"size": 123456, "sha256": "f" * 64},
                         "counts": {"books": 3, "slots": 50, "extras": 0, "foreign": 0, "tombstones": 0},
                         "provenance": {"passage_package": {"checksum": "a" * 64, "quantization": "fp32"}},
                         "files": [{"file": self.stem + ".oxv.zst", "compression": "zstd",
                                    "size": len(data), "sha256": hashlib.sha256(data).hexdigest(),
                                    "uncompressedSize": 123456, "uncompressedSha256": "f" * 64}]}
        self.gates = {"segmentId": "c" * 32, "gates": [
            {"gate": name, "passed": True, "status": "notApplicable" if name == "G10" else "passed"}
            for name in ("G1", "G5", "G7", "G8", "G9", "G10")]}
        self.validation = {"tool": "validate_semantic_vectors", "reportVersion": 1,
                           "passed": True, "skipped": [],
                           "set": {"identityDigest": self.digest, "libraryVersion": 41,
                                   "libraryReleaseTag": "v41-library", "segments": 1,
                                   "slotsLive": 50, "slotsDead": 0},
                           "gates": [{"gate": name, "status": "passed", "metrics": {
                               "queries": 16, "recallAt10": 0.99, "recallAt50": 0.995,
                               "minRecallAt10": 0.98, "minRecallAt50": 0.98}} for name in ("G3", "G4", "G6")]}
        self.client.seed("vectors-v41", {self.stem + ".oxv.zst": data})
        self.sync_reports()

    def sync_reports(self):
        for name, value in ((self.stem + ".manifest.json", self.manifest),
                            ("gates.json", self.gates), ("validation.json", self.validation)):
            self.client.put("vectors-v41", name, json.dumps(value).encode())

    def inspect(self, **kwargs):
        return rt.inspect(self.client, "vectors-v41", "a" * 40, self.identity_file,
                          41, "v41-library", **kwargs)

    def test_complete_publication_checks_all_bytes_or_api_digests_without_inference(self):
        self.fixture()
        result = self.inspect(passage_package="a" * 64, codec_params_sha256="e" * 64)
        self.assertEqual(result["status"], "verified")
        self.assertTrue(result["verified"])
        self.assertFalse(result["inference_performed"])
        self.assertEqual({row[1] for row in self.client.downloads},
                         {"gates.json", "validation.json", self.stem + ".manifest.json"})
        self.assertEqual(self.mutations(), [])

    def keyed_fixture(self):
        self.fixture()
        data = b"compressed index bytes"
        self.client.releases.clear()
        self.manifest["ivf"] = {"index": {"size": 4321, "sha256": "9" * 64}, "nlist": 8}
        self.manifest["files"] = [{"file": self.stem + ".ivf.faiss.zst", "compression": "zstd",
                                   "size": len(data), "sha256": hashlib.sha256(data).hexdigest(),
                                   "uncompressedSize": 4321, "uncompressedSha256": "9" * 64}]
        self.client.seed("vectors-v41", {self.stem + ".ivf.faiss.zst": data, "keys.olk": b"keys", "keys.oka": b"extras"})
        self.sync_reports()

    def test_a_keyed_base_is_verified_by_its_index_parts_and_key_files(self):
        self.keyed_fixture()
        result = self.inspect()
        self.assertTrue(result["verified"])
        self.assertEqual(set(result["assets"]), {self.stem + ".ivf.faiss.zst", "keys.olk", "keys.oka", "gates.json",
                                                 "validation.json", self.stem + ".manifest.json"})
        for tool, verified in (("keyed_gates", True), ("another_tool", False)):
            self.validation["tool"] = tool
            self.sync_reports()
            with contextlib.nullcontext() if verified else self.assertRaisesRegex(ValueError, "validation is incomplete"):
                self.assertTrue(self.inspect()["verified"])
        self.validation["tool"] = "keyed_gates"
        self.sync_reports()
        self.client.releases["vectors-v41"]["assets"] = [a for a in self.client.releases["vectors-v41"]["assets"]
                                                         if a["name"] != "keys.oka"]
        with self.assertRaisesRegex(ValueError, "lacks its key files"):
            self.inspect()

    def test_a_keyed_base_says_whether_the_new_gates_saw_it(self):
        self.keyed_fixture()
        self.assertEqual((self.inspect()["verified"], self.inspect()["keyed_gates"]), (True, False))
        # a report added later counts as the release's own does
        report = {**self.validation, "tool": "keyed_gates"}
        self.client.put("vectors-v41", rt.KEYED_REPORT, json.dumps(report).encode())
        result = self.inspect()
        self.assertEqual((result["verified"], result["keyed_gates"]), (True, True))
        self.assertIn(rt.KEYED_REPORT, result["assets"])
        for change in ({"passed": False}, {"skipped": ["G6"]}, {"set": {**self.validation["set"], "slotsDead": 1}}):
            with self.subTest(change), self.assertRaisesRegex(ValueError, "validation is incomplete"):
                self.client.put("vectors-v41", rt.KEYED_REPORT, json.dumps({**report, **change}).encode())
                self.inspect()
        # one whose upload was cut off is none, and stays for the next upload to replace
        assets = self.client.releases["vectors-v41"]["assets"]
        assets[:] = [asset for asset in assets if asset["name"] != rt.KEYED_REPORT]
        self.client.put_incomplete("vectors-v41", rt.KEYED_REPORT)
        result = self.inspect()
        self.assertEqual((result["verified"], result["keyed_gates"], rt.KEYED_REPORT in result["assets"]), (True, False, False))
        self.assertEqual(self.mutations(), [])
        self.validation["tool"] = "keyed_gates"
        assets[:] = [asset for asset in assets if asset["name"] != rt.KEYED_REPORT]
        self.sync_reports()
        self.assertTrue(self.inspect()["keyed_gates"])

    def test_absent_api_digest_streams_and_hashes_data(self):
        self.fixture()
        asset = self.client.releases["vectors-v41"]["assets"][0]
        asset.pop("digest")
        self.assertTrue(self.inspect()["verified"])
        self.assertIn(self.stem + ".oxv.zst", {row[1] for row in self.client.downloads})

    def test_missing_and_draft_are_not_verified_and_download_nothing(self):
        self.fixture()
        self.client.releases["vectors-v41"]["draft"] = True
        self.assertEqual(self.inspect()["status"], "draft")
        self.client.releases.clear()
        self.assertEqual(self.inspect()["status"], "missing")
        self.assertEqual(self.client.downloads, [])

    def test_the_preflight_removes_a_cut_off_upload_before_anything_is_computed(self):
        self.fixture()
        marker = "<!-- otzaria-vector-intent:" + "f" * 64 + " -->"
        for body, discard, kept in ((marker, True, ["gates.json"]), (marker, False, ["base.oxv.zst", "gates.json"]),
                                    ("someone's draft", True, ["base.oxv.zst", "gates.json"])):
            with self.subTest(body=body, discard=discard):
                self.client.seed("vectors-v41", {"gates.json": b"{}"}, draft=True)
                self.client.releases["vectors-v41"]["body"] = body
                self.client.put_incomplete("vectors-v41", "base.oxv.zst")
                self.assertEqual(self.inspect(discard=discard)["status"], "draft")
                self.assertEqual(sorted(a["name"] for a in self.client.releases["vectors-v41"]["assets"]), kept)

    def test_identity_versions_target_failed_skipped_missing_and_extra_evidence_fail_closed(self):
        edits = [
            lambda: self.manifest["identity"]["model"].update(max_tokens=64),
            lambda: self.manifest.update(toLibraryVersion=40),
            lambda: self.manifest.update(fromLibraryVersion=False),
            lambda: self.client.releases["vectors-v41"].update(target_commitish="b" * 40),
            lambda: self.gates["gates"][0].update(status="failed"),
            lambda: self.gates["gates"].pop(),
            lambda: self.validation.update(skipped=["G6"]),
            lambda: self.validation.update(tool="keyed_gates"),   # which checks no segment
            lambda: self.validation["gates"][-1].update(status="skipped"),
            lambda: self.validation["gates"][-1]["metrics"].update(queries=0),
            lambda: self.validation["gates"][-1]["metrics"].update(recallAt10=0.95),
            lambda: self.validation["set"].update(libraryVersion=40),
            lambda: self.client.put("vectors-v41", self.stem + ".oxv.zst", b"wrong payload"),
            lambda: self.client.put("vectors-v41", "extra.json", b"extra"),
            lambda: self.manifest["files"].append(copy.deepcopy(self.manifest["files"][0])),
            lambda: self.manifest["files"][0].update(uncompressedSha256="0" * 64),
        ]
        for edit in edits:
            with self.subTest(edit=edit):
                self.fixture()
                edit()
                self.sync_reports()
                with self.assertRaises(ValueError):
                    self.inspect()
                self.assertEqual(self.mutations(), [])

    def test_current_recall_passage_and_codec_policy_are_checked(self):
        self.fixture()
        for expected in ({"min_recall_10": 1.0}, {"passage_package": "0" * 64},
                         {"codec_params_sha256": "0" * 64}, {"min_recall_50": float("nan")}):
            with self.subTest(expected=expected):
                with self.assertRaises(ValueError):
                    self.inspect(**expected)

    def test_metadata_download_corruption_is_not_trusted_even_with_matching_api_name(self):
        self.fixture()
        self.client.data["vectors-v41", "gates.json"] = b"{}"
        with self.assertRaisesRegex(ValueError, "size"):
            self.inspect()


class GitHubContracts(unittest.TestCase):
    def test_transient_and_timeout_retry_but_authentication_does_not(self):
        success = types.SimpleNamespace(returncode=0, stdout="[]", stderr="")
        transient = types.SimpleNamespace(returncode=1, stdout="", stderr="HTTP 503 service unavailable")
        forbidden = types.SimpleNamespace(returncode=1, stdout="", stderr="HTTP 403 forbidden")
        for first, retries in ((transient, 2), (subprocess.TimeoutExpired("gh", 1), 2), (forbidden, 1)):
            with self.subTest(first=first), mock.patch.object(rt.time, "sleep"):
                with mock.patch.object(rt.subprocess, "run", side_effect=[first, success]) as execute:
                    if retries == 1:
                        with self.assertRaisesRegex(RuntimeError, "403"):
                            rt.GitHub("o/r").call(["api", "repos/o/r"])
                    else:
                        self.assertEqual(rt.GitHub("o/r").call(["api", "repos/o/r"]), "[]")
                    self.assertEqual(execute.call_count, retries)

    def test_release_assets_use_explicit_pagination_and_encode_tag_path(self):
        client = rt.GitHub("o/r")
        with mock.patch.object(client, "call", side_effect=[
                json.dumps({"id": 17, "assets": []}), json.dumps([{"name": f"a{i}"} for i in range(100)]),
                json.dumps([{"name": "last"}])]) as call:
            result = client.release("family/v41")
        self.assertEqual(len(result["assets"]), 101)
        self.assertTrue(result["_assets_complete"])
        self.assertIn("family%2Fv41", call.call_args_list[0].args[0][1])
        self.assertIn("page=2", call.call_args_list[-1].args[0][1])


class DraftLookup(TransportFixture):
    def setUp(self):
        super().setUp()
        self.client = ApiGitHub()
        self.client.extra = []

    def test_publish_reads_back_the_draft_it_created(self):
        # Run 47682720321: the draft was created and releases/tags/<tag> answered 404.
        result = self.publish()
        self.assertTrue(result["published"])
        self.assertFalse(self.client.releases["vectors-v41"]["draft"])
        self.assertEqual(len(self.client.releases["vectors-v41"]["assets"]), 3)
        self.assertEqual([a[1] for a in self.mutations()], ["create", "upload", "upload", "upload", "edit"])

    def test_a_staged_draft_is_found_and_resumed_without_a_second_create(self):
        self.publish(stage_only=True)
        self.publish()
        self.assertEqual([a[1] for a in self.mutations()].count("create"), 1)
        self.assertFalse(self.client.releases["vectors-v41"]["draft"])

    def test_draft_lookup_pages_and_ignores_published_and_other_tags(self):
        self.client.extra = [{"tag_name": f"other-{i}", "id": 1000 + i, "draft": True} for i in range(150)]
        self.client.extra.append({"tag_name": "vectors-v41", "id": 5000, "draft": False})
        self.client.seed("vectors-v41", draft=True)
        info = self.client.release("vectors-v41")
        self.assertTrue(info["draft"])
        self.assertTrue(info["_assets_complete"])
        self.assertTrue(any("page=2" in a[1] for a in self.client.actions if a[1].startswith("repos/")))

    def test_two_drafts_with_one_tag_are_refused(self):
        self.client.seed("vectors-v41", draft=True)
        self.client.extra = [{"tag_name": "vectors-v41", "id": 99, "draft": True}]
        with self.assertRaisesRegex(ValueError, "2 draft releases carry the tag"):
            self.client.release("vectors-v41")

    def test_missing_release_is_none(self):
        self.assertIsNone(self.client.release("vectors-v41"))


class TransferTimeout(TransportFixture):
    def test_a_big_upload_or_download_gets_time_for_its_size(self):
        client = rt.GitHub("o/r")
        self.assertEqual(client.transfer_timeout(10), 1800)
        size = 1900516987  # the v42 base that the flat 1,800 s cut off
        self.assertGreaterEqual(client.transfer_timeout(size), size / (256 * 1024))
        done = types.SimpleNamespace(returncode=0, stdout="", stderr="")
        with mock.patch.object(rt.subprocess, "run", return_value=done) as execute:
            client.call(["release", "upload", "t", "f"], retry=False, timeout=client.transfer_timeout(size))
            client.call(["api", "repos/o/r"])
        self.assertEqual(execute.call_args_list[0].kwargs["timeout"], client.transfer_timeout(size))
        self.assertEqual(execute.call_args_list[1].kwargs["timeout"], 1800)

    def test_publish_and_download_pass_the_size_bound(self):
        seen = []
        original = FakeGitHub.call
        def call(fake, args, retry=True, timeout=None):
            seen.append((args[1], timeout))
            return original(fake, args, retry, timeout)
        with mock.patch.object(FakeGitHub, "call", call):
            self.publish()
            info = self.client.release("vectors-v41")
            asset = next(a for a in info["assets"] if a["name"] == "segment.oxv.zst")
            self.client.download("vectors-v41", asset, self.root / "back")
        bound = self.client.transfer_timeout
        uploads = sorted(t for action, t in seen if action == "upload")
        self.assertEqual(uploads, sorted(bound(path.stat().st_size) for path in self.paths))
        self.assertEqual([t for action, t in seen if action == "download"], [bound(asset["size"])])
        with mock.patch.object(rt, "MIN_TRANSFER_BYTES_PER_S", 1):
            self.assertEqual(bound(5000), 5000)


if __name__ == "__main__":
    unittest.main()
