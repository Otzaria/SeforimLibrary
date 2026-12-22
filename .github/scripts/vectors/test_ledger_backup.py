"""Exact incremental ledger backup/restore and failure containment; no network."""
import contextlib
import copy
import hashlib
import io
import json
from pathlib import Path
import random
import shutil
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import ledger_backup as lb


class FakeGitHub:
    repo = "Otzaria/SeforimLibrary"

    def __init__(self, root):
        self.root = root
        self.releases = {}
        self.downloads = []
        self.digest_checks = []
        self.asset_pages = []

    def publish(self, result):
        manifest = Path(result["manifest"])
        value = lb.read_manifest(manifest)
        tag = value["tag"]
        info = self.releases.setdefault(tag, {"id": len(self.releases) + 1,
                                              "draft": False, "assets": []})
        destination = self.root / tag
        destination.mkdir(parents=True, exist_ok=True)
        for path in [*map(Path, result["new_assets"]), manifest]:
            shutil.copyfile(path, destination / path.name)
            info["assets"] = [asset for asset in info["assets"] if asset["name"] != path.name]
            info["assets"].append({"name": path.name, "size": path.stat().st_size,
                                   "digest": "sha256:" + lb.sha256(path)})

    def release(self, tag):
        value = copy.deepcopy(self.releases.get(tag))
        if value is not None:
            value["assets"] = value["assets"][:30]
        return value

    def digest(self, tag, asset):
        self.digest_checks.append((tag, asset["name"]))
        return asset["digest"].removeprefix("sha256:")

    def download(self, tag, asset, path):
        return self.call(["release", "download", tag, "--repo", self.repo,
                          "--pattern", asset["name"], "--output", str(path)])

    def call(self, args):
        if args[0] == "api":
            release_id = int(args[1].split("/releases/")[1].split("/")[0])
            page = int(args[1].split("&page=")[1])
            self.asset_pages.append((release_id, page))
            release = next(value for value in self.releases.values() if value["id"] == release_id)
            return json.dumps(release["assets"][(page - 1) * 100:page * 100])
        assert args[:2] == ["release", "download"]
        tag = args[2]
        name, output = args[args.index("--pattern") + 1], args[args.index("--output") + 1]
        self.downloads.append((tag, name))
        shutil.copyfile(self.root / tag / name, output)
        return ""


class LedgerBackups(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.source = self.root / "ledger"
        self.source.mkdir()
        (self.source / "nested").mkdir()
        (self.source / "empty-dir").mkdir()
        data = random.Random(97).randbytes(25000)
        (self.source / "records.bin").write_bytes(data)
        (self.source / "nested" / "books.json").write_bytes(b'{"book":"example"}\n')
        (self.source / "empty").write_bytes(b"")
        (self.source / "records.bin").chmod(0o640)
        self.client = FakeGitHub(self.root / "remote")

    def create(self, tag, previous=None, **kwargs):
        return lb.create(self.source, self.root / f"backup-{tag}", self.client, tag,
                         name="QA491-12345678", previous_manifest=previous,
                         chunk_size=4096, codec=kwargs.pop("codec", "gzip"), **kwargs)

    def assert_same(self, target):
        self.assertEqual(lb.inventory(target), lb.inventory(self.source))
        for path in lb.inventory(self.source)[1]:
            self.assertEqual((target / path).read_bytes(), (self.source / path).read_bytes())
            self.assertEqual((target / path).stat().st_mode & 0o777,
                             (self.source / path).stat().st_mode & 0o777)

    def test_full_backup_is_deterministic_and_round_trips_exact_files(self):
        first = self.create("v1")
        again = self.create("v1")
        self.assertEqual(first, again)
        self.assertTrue(first["full"])
        self.assertEqual(first["chain_depth"], 0)
        self.assertEqual(first["retention_dependencies"], [])
        self.assertEqual(first["source_bytes"], 25019)
        self.client.publish(first)
        result = lb.restore(Path(first["manifest"]), self.client, self.root / "restored")
        self.assertEqual(result["files"], 3)
        self.assert_same(self.root / "restored")

    def test_one_changed_chunk_uploads_only_that_chunk_and_restores_without_parent_manifest(self):
        first = self.create("v1")
        self.client.publish(first)
        with (self.source / "records.bin").open("r+b") as stream:
            stream.seek(9000)
            stream.write(b"changed bytes")
        second = self.create("v2", Path(first["manifest"]))
        self.assertFalse(second["full"])
        self.assertEqual(second["chain_depth"], 1)
        self.assertEqual(second["retention_dependencies"], ["v1"])
        self.assertEqual(len(second["new_assets"]), 1)
        self.assertGreater(second["reused_bytes"], second["new_bytes"])
        self.client.publish(second)
        # A flattened manifest needs old objects, not its old manifest, to restore.
        old_asset = lb.read_manifest(Path(first["manifest"]))["asset"]
        self.client.releases["v1"]["assets"] = [asset for asset in self.client.releases["v1"]["assets"]
                                                if asset["name"] != old_asset]
        lb.restore(Path(second["manifest"]), self.client, self.root / "restored")
        self.assert_same(self.root / "restored")
        # Each referenced remote object is digest-checked, never trusted by its name.
        for chunk in lb.read_manifest(Path(second["manifest"]))["files"][-1]["chunks"]:
            obj = chunk["object"]
            self.assertIn((obj["tag"], obj["name"]), self.client.digest_checks)

    def test_no_change_creates_manifest_only_and_file_deletion_is_exact(self):
        first = self.create("v1")
        self.client.publish(first)
        (self.source / "nested" / "books.json").unlink()
        (self.source / "added-empty").write_bytes(b"")
        second = self.create("v2", Path(first["manifest"]))
        self.assertEqual(second["new_assets"], [])
        self.assertEqual(second["new_bytes"], 0)
        self.client.publish(second)
        lb.restore(Path(second["manifest"]), self.client, self.root / "restored")
        self.assert_same(self.root / "restored")

    def test_remote_assets_are_paginated_before_verifying_reuse(self):
        first = self.create("v1")
        self.client.publish(first)
        assets = self.client.releases["v1"]["assets"]
        self.client.releases["v1"]["assets"] = [
            {"name": f"unrelated-{i}", "size": 1, "digest": "sha256:" + "0" * 64}
            for i in range(205)] + assets
        second = self.create("v2", Path(first["manifest"]))
        self.assertEqual(second["new_assets"], [])
        self.assertEqual(self.client.asset_pages, [(1, 1), (1, 2), (1, 3)])

    def test_periodic_full_base_removes_every_retention_dependency(self):
        first = self.create("v1")
        self.client.publish(first)
        second = self.create("v2", Path(first["manifest"]))
        self.client.publish(second)
        third = self.create("v3", Path(second["manifest"]), max_chain_depth=1)
        self.assertTrue(third["full"])
        self.assertIn("ancestry limit", third["fallback_reason"])
        self.assertEqual(third["chain_depth"], 0)
        self.assertEqual(third["retention_dependencies"], [])
        self.assertEqual(len(third["new_assets"]), len(first["new_assets"]))
        self.client.publish(third)
        del self.client.releases["v1"]
        del self.client.releases["v2"]
        lb.restore(Path(third["manifest"]), self.client, self.root / "restored")
        self.assert_same(self.root / "restored")

    def test_explicit_exclusions_omit_segments_receipts_and_prior_backup_manifests(self):
        for name in ("release", "chain", "chain.pending"):
            (self.source / name).mkdir()
            (self.source / name / "segment.oxv").write_bytes(b"not part of the ledger backup")
        for name in ("transaction.json", "backup-manifest.json"):
            (self.source / name).write_bytes(b"outdated local paths or previous backup")
        result = self.create("v1", exclude_dirs=["release", "chain", "chain.pending"],
                             exclude_files=["transaction.json", "backup-manifest.json"])
        value = lb.read_manifest(Path(result["manifest"]))
        self.assertEqual(value["excluded_directories"], ["chain", "chain.pending", "release"])
        self.assertEqual(len(value["files"]), 3)
        self.client.publish(result)
        target = self.root / "restored"
        lb.restore(Path(result["manifest"]), self.client, target)
        self.assertEqual(lb.inventory(target), lb.inventory(self.source,
                         value["excluded_directories"], value["excluded_files"]))

    def test_missing_wrong_digest_or_draft_predecessor_falls_back_to_full(self):
        for kind in ("missing", "wrong-digest", "draft", "manifest-digest"):
            with self.subTest(kind=kind):
                first = self.create("v1")
                self.client.publish(first)
                assets = self.client.releases["v1"]["assets"]
                if kind == "missing":
                    assets.pop(0)
                elif kind == "wrong-digest":
                    assets[0]["digest"] = "sha256:" + "0" * 64
                elif kind == "draft":
                    self.client.releases["v1"]["draft"] = True
                else:
                    assets[-1]["digest"] = "sha256:" + "0" * 64
                second = self.create("v2", Path(first["manifest"]))
                self.assertTrue(second["full"])
                self.assertIsNotNone(second["fallback_reason"])
                self.assertEqual(second["retention_dependencies"], [])
                self.assertEqual(len(second["new_assets"]), len(first["new_assets"]))
                self.client.releases.clear()

    def test_missing_dependency_and_corrupt_download_never_create_restore_target(self):
        first = self.create("v1")
        self.client.publish(first)
        second = self.create("v2", Path(first["manifest"]))
        self.client.publish(second)
        old = self.client.releases.pop("v1")
        target = self.root / "restored"
        with self.assertRaisesRegex(ValueError, "missing"):
            lb.restore(Path(second["manifest"]), self.client, target)
        self.assertFalse(target.exists())
        self.client.releases["v1"] = old
        remote = self.client.root / "v1" / Path(first["new_assets"][0]).name
        remote.write_bytes(b"corrupt")
        with self.assertRaisesRegex(ValueError, "digest"):
            lb.restore(Path(second["manifest"]), self.client, target)
        self.assertFalse(target.exists())
        self.assertEqual(list(self.root.glob("restored.restore-*")), [])

    def test_invalid_cache_is_replaced_only_after_verified_redownload(self):
        result = self.create("v1")
        self.client.publish(result)
        cache = self.root / "cache"
        cache.mkdir()
        obj = next(chunk["object"] for row in lb.read_manifest(Path(result["manifest"]))["files"]
                   for chunk in row["chunks"])
        (cache / obj["sha256"]).write_bytes(b"not the named digest")
        lb.restore(Path(result["manifest"]), self.client, self.root / "restored", cache)
        self.assert_same(self.root / "restored")
        self.assertEqual(lb.sha256(cache / obj["sha256"]), obj["sha256"])

    def test_path_order_size_and_retention_validation(self):
        result = self.create("v1")
        good = lb.read_manifest(Path(result["manifest"]))
        edits = [
            lambda value: value["files"][0].update(path="../escape"),
            lambda value: value["files"].append(copy.deepcopy(value["files"][0])),
            lambda value: value["files"][-1]["chunks"].reverse(),
            lambda value: value.update(retention_dependencies=["forgotten-release"]),
            lambda value: value.update(chunk_size=True),
            lambda value: value.update(chain_depth=1),
            lambda value: value["files"][-1]["chunks"][0].update(offset=1),
            lambda value: value["files"][-1]["chunks"][0].update(size=0),
            lambda value: value.update(directories=[]),
            lambda value: value["files"][-1]["chunks"][0]["object"].update(name="*.zst"),
        ]
        for edit in edits:
            with self.subTest(edit=edit):
                bad = copy.deepcopy(good)
                edit(bad)
                with self.assertRaises((ValueError, KeyError, TypeError)):
                    lb.validate_manifest(bad)

    def test_raw_chunk_digest_and_final_file_digest_are_both_required(self):
        for scope in ("chunk", "file"):
            with self.subTest(scope=scope):
                result = self.create("v1")
                path = Path(result["manifest"])
                value = lb.read_manifest(path)
                row = value["files"][-1]
                (row["chunks"][0] if scope == "chunk" else row)["sha256"] = "0" * 64
                lb.atomic_json(path, value)
                self.client.publish(result)
                with self.assertRaisesRegex(ValueError, "digest"):
                    lb.restore(path, self.client, self.root / "restored")
                self.assertFalse((self.root / "restored").exists())

    def test_decompressed_output_cannot_exceed_declared_bytes(self):
        (self.source / "records.bin").write_bytes(b"x" * 900)
        result = self.create("v1")
        path = Path(result["manifest"])
        value = lb.read_manifest(path)
        row = value["files"][-1]
        row["size"] -= 1
        row["chunks"][0]["size"] -= 1
        lb.atomic_json(path, value)
        self.client.publish(result)
        with self.assertRaisesRegex(ValueError, "exceeds"):
            lb.restore(path, self.client, self.root / "restored")
        self.assertFalse((self.root / "restored").exists())

    def test_source_symlinks_changes_and_existing_targets_are_preserved(self):
        link = self.source / "link"
        link.symlink_to(self.source / "records.bin")
        with self.assertRaisesRegex(ValueError, "regular"):
            self.create("v1")
        link.unlink()
        original = lb.compress_chunk
        def mutate(*args):
            original(*args)
            with (self.source / "records.bin").open("ab") as stream:
                stream.write(b"changed")
        with mock.patch.object(lb, "compress_chunk", side_effect=mutate):
            with self.assertRaisesRegex(ValueError, "changed"):
                self.create("v1")
        self.assertEqual(list((self.root / "backup-v1").glob("*.ledger-manifest.json")), [])
        result = self.create("v1")
        self.client.publish(result)
        target = self.root / "restored"
        target.mkdir()
        (target / "keep").write_bytes(b"owned by caller")
        with self.assertRaisesRegex(ValueError, "absent"):
            lb.restore(Path(result["manifest"]), self.client, target)
        self.assertEqual((target / "keep").read_bytes(), b"owned by caller")

    def test_mutation_of_an_earlier_file_while_reading_a_later_file_is_refused(self):
        original = lb.compress_chunk
        def mutate_earlier(stream, *args):
            original(stream, *args)
            if Path(stream.name).name == "records.bin":
                (self.source / "nested" / "books.json").write_bytes(b"changed earlier file")
        with mock.patch.object(lb, "compress_chunk", side_effect=mutate_earlier):
            with self.assertRaisesRegex(ValueError, "before snapshot commit"):
                self.create("v1")
        self.assertEqual(list((self.root / "backup-v1").glob("*.ledger-manifest.json")), [])

    @unittest.skipUnless(shutil.which("zstd"), "zstd is not installed")
    def test_real_zstd_round_trip_uses_selected_executable(self):
        result = self.create("v1", codec="zstd", zstd=shutil.which("zstd"))
        self.client.publish(result)
        lb.restore(Path(result["manifest"]), self.client, self.root / "restored",
                   zstd=shutil.which("zstd"))
        self.assert_same(self.root / "restored")

    def grow(self, version, rows):
        """The ledger of `version`: rows added throughout, so no chunk keeps its place."""
        for old in self.source.glob("ledger-v*.keys"):
            old.unlink()
        for at in range(0, len(self.rows), len(self.rows) // rows):
            self.rows.insert(at, self.random.randbytes(16))
        (self.source / f"ledger-v{version}.keys").write_bytes(b"".join(self.rows))

    def ledgers(self, versions, **options):
        """Backups of consecutive versions, each on the one before, published as they are made."""
        self.random = random.Random(5)
        self.rows = [self.random.randbytes(16) for _ in range(9000)]
        (self.source / "records.bin").unlink()
        results, previous = [], None
        for version in versions:
            self.grow(version, 20)
            with mock.patch.object(lb, "MIN_PATCHED", 1024):
                results.append(lb.create(self.source, self.root / f"backup-v{version}", self.client, f"v{version}",
                                         name="QA491-12345678", previous_manifest=previous, chunk_size=16384, **options))
            previous = Path(results[-1]["manifest"])
            self.client.publish(results[-1])
        return results

    def restored(self, result):
        target = self.root / ("restored-" + Path(result["manifest"]).parent.name)
        lb.restore(Path(result["manifest"]), self.client, target)
        self.assert_same(target)

    @unittest.skipUnless(shutil.which("zstd"), "zstd is not installed")
    def test_rows_added_throughout_upload_only_the_difference(self):
        first, second, third = self.ledgers((43, 44, 45))
        self.assertTrue(first["full"])
        for result, depth in ((second, 1), (third, 2)):
            self.assertLess(result["new_bytes"], first["new_bytes"] // 5)
            self.assertEqual((result["chain_depth"], result["fallback_reason"]), (depth, None))
            self.assertEqual(result["retention_dependencies"], ["v43"])   # never a patch on a patch
        # What restores the last one: its own release and the full backup's objects, no manifest but its own
        del self.client.releases["v44"]
        assets = self.client.releases["v43"]["assets"]
        assets[:] = [asset for asset in assets if not asset["name"].endswith("manifest.json")]
        self.restored(third)
        self.assertEqual([path for path in (self.root / "backup-v45").iterdir() if path.is_dir()], [])

    @unittest.skipUnless(shutil.which("zstd"), "zstd is not installed")
    def test_identical_chunks_in_files_with_different_record_sizes_keep_the_patches_own_stride(self):
        (self.source / "records.bin").unlink()
        data = bytearray(random.Random(31).randbytes(22000))

        def write(version):
            for old in self.source.glob("*-v*.bin"):
                old.unlink()
            for kind, stride in (("pairs", 20), ("occurrences", 44)):
                header = b"OXVTEST1" + (len(data) // stride).to_bytes(8, "little")
                (self.source / f"{kind}-v{version}.bin").write_bytes(header + data)

        write(43)
        with mock.patch.object(lb, "MIN_PATCHED", 1024):
            first = self.create("v43", codec="zstd")
            self.client.publish(first)
            data[4200:4204] = b"edit"
            write(44)
            second = self.create("v44", Path(first["manifest"]), codec="zstd")
        self.assertGreater(second["patched_chunks"], 0)
        self.client.publish(second)
        self.restored(second)

    def test_a_lagged_stream_is_undone_whatever_its_block_sizes(self):
        rng = random.Random(3)
        for stride in (1, 20, 44):
            for size in (0, 1, stride - 1, stride, 5000):
                data, written = rng.randbytes(size), io.BytesIO()
                def cut(value):
                    while value:
                        n = rng.randint(1, 700)
                        yield value[:n]
                        value = value[n:]
                encoder, decoder = lb.Lagged(stride, written), lb.Lagged(stride)
                for block in cut(data):
                    encoder.write(block)
                self.assertEqual(b"".join(decoder.undo(block) for block in cut(written.getvalue())), data)

    @unittest.skipUnless(shutil.which("zstd"), "zstd is not installed")
    def test_a_new_book_that_renumbers_every_record_uploads_little(self):
        rng = random.Random(8)
        books = [[rng.randbytes(16) for _ in range(300)] for _ in range(40)]
        (self.source / "records.bin").unlink()
        def write(version):
            rows = b"".join(number.to_bytes(4, "little") + key for number, book in enumerate(books) for key in book)
            count = sum(map(len, books)).to_bytes(8, "little")
            (self.source / f"pairs-v{version}.bin").write_bytes(b"OXVPAIR1" + count + rows)
        def backup(version, previous=None):
            with mock.patch.object(lb, "MIN_PATCHED", 1024):
                result = lb.create(self.source, self.root / f"backup-v{version}", self.client, f"v{version}",
                                   name="QA491-12345678", previous_manifest=previous, chunk_size=65536)
            self.client.publish(result)
            return result
        write(43)
        first = backup(43)
        (self.source / "pairs-v43.bin").unlink()
        books.insert(1, [rng.randbytes(16) for _ in range(30)])
        write(44)
        second = backup(44, Path(first["manifest"]))
        self.assertLess(second["new_bytes"], first["new_bytes"] // 40)
        self.restored(second)

    @unittest.skipUnless(shutil.which("zstd"), "zstd is not installed")
    def test_the_chain_ends_in_a_full_backup(self):
        results = self.ledgers((43, 44, 45), max_chain_depth=1)
        self.assertEqual([result["full"] for result in results], [True, False, True])
        self.assertEqual(results[2]["patched_chunks"], 0)
        self.restored(results[2])

    @unittest.skipUnless(shutil.which("zstd"), "zstd is not installed")
    def test_what_cannot_be_patched_is_stored_whole(self):
        create = lb.create
        def failing(*args, **kwargs):
            with mock.patch.object(lb, "patch_chunk", side_effect=ValueError("zstd patch failed")):
                return create(*args, **kwargs)
        def corrupt(*args, **kwargs):
            if "v43" in self.client.releases:   # GitHub's digest agrees, the bytes that arrive do not
                for path in (self.client.root / "v43").glob("*.chunk.zst"):
                    path.write_bytes(b"corrupt")
            return create(*args, **kwargs)
        def unrelated(*args, **kwargs):
            if "v43" in self.client.releases:
                (self.source / "ledger-v44.keys").write_bytes(self.random.randbytes(16 * len(self.rows)))
            return create(*args, **kwargs)
        for change in (failing, corrupt, unrelated):
            with self.subTest(change=change.__name__):
                self.setUp()
                with mock.patch.object(lb, "create", change):
                    first, second = self.ledgers((43, 44))
                self.assertEqual(second["patched_chunks"], 0)
                self.assertGreater(second["new_bytes"], first["new_bytes"] // 2)
                self.assertEqual("patches" in (second["fallback_reason"] or ""), change is not unrelated)
                if change is not corrupt:
                    self.restored(second)

    @unittest.skipUnless(shutil.which("zstd"), "zstd is not installed")
    def test_a_patch_names_whole_chunks_of_an_earlier_backup(self):
        _, second = self.ledgers((43, 44))
        good = lb.read_manifest(Path(second["manifest"]))
        def patched(value):
            return next(chunk for row in value["files"] for chunk in row["chunks"] if "reference" in chunk)
        edits = [
            lambda value: patched(value).pop("reference"),
            lambda value: patched(value).update(reference=patched(value)["reference"] * 4),
            lambda value: patched(value)["reference"][0]["object"].update(codec=lb.PATCH),
            lambda value: patched(value)["reference"][0]["object"].update(tag="v44"),
            lambda value: patched(value)["object"].update(codec="zstd"),
            lambda value: patched(value).pop("stride"),
            lambda value: patched(value).update(stride=-1),
            lambda value: value.update(retention_dependencies=[]),
            lambda value: value["base"].update(tag="v44"),
        ]
        for edit in edits:
            with self.subTest(edit=edits.index(edit)):
                bad = copy.deepcopy(good)
                edit(bad)
                with self.assertRaises((ValueError, KeyError, TypeError)):
                    lb.validate_manifest(bad)

    def test_cli_executable_overrides_and_result_are_explicit(self):
        result = self.root / "result.json"
        with mock.patch.object(lb, "GitHub", return_value=self.client) as constructor:
            with contextlib.redirect_stdout(io.StringIO()) as stdout:
                self.assertEqual(lb.main([
                    "create", "--source", str(self.source), "--out", str(self.root / "backup-v1"),
                    "--tag", "v1", "--prefix", "family-12345678", "--repository", self.client.repo,
                    "--gh", "/selected/gh", "--zstd", "/selected/zstd", "--codec", "gzip",
                    "--result", str(result)]), 0)
        constructor.assert_called_once_with(self.client.repo, executable="/selected/gh")
        self.assertEqual(json.loads(stdout.getvalue()), json.loads(result.read_text()))
        self.assertEqual(Path(json.loads(result.read_text())["manifest"]).name,
                         "family-12345678.ledger-manifest.json")


if __name__ == "__main__":
    unittest.main()
