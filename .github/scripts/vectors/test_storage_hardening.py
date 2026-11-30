"""Recovery boundaries, content proofs and resource admission for pipeline helpers."""
import copy
import hashlib
import io
import json
import os
from pathlib import Path
import random
import select
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import types
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import artifact_io
import capacity
import input_handoff
import ledger_transaction as ledger
import pipeline_state as state
import process_control
import publication_context as context


class StorageFixture(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        environment = mock.patch.dict(os.environ, {"VECTORS_CAPACITY_RESERVE_GIB": "0",
            "VECTORS_INPUT_HOST_FREE_PATH": "", "VECTORS_HOST_FREE_PATH": ""})
        environment.start()
        self.addCleanup(environment.stop)

    def json(self, path, value):
        state.atomic_json(path, value)
        return path


class Checkpoints(StorageFixture):
    def fixture(self):
        self.journal = self.root / "journal"
        self.context = self.json(self.root / "context.json", {"recipe": "same", "model": "v1"})
        self.source = self.root / "input \u05e1\u05e4\u05e8.txt"
        self.source.write_bytes(b"input content")
        self.output = self.root / "outputs"
        self.output.mkdir()
        (self.output / "part.bin").write_bytes(b"verified output")
        state.seal(self.journal, "family:validation", self.context, [self.source], [self.output])

    def valid(self):
        return state.valid(self.journal, "family:validation", self.context, [self.source])

    def test_content_change_invalidates_even_with_preserved_size_and_mtime(self):
        self.fixture()
        self.assertTrue(self.valid())
        before = self.source.stat()
        self.source.write_bytes(b"wrong content")
        os.utime(self.source, ns=(before.st_atime_ns, before.st_mtime_ns))
        self.assertFalse(self.valid())

    def test_added_missing_or_changed_output_and_changed_context_invalidate(self):
        for fault in ("added", "missing", "changed", "context"):
            with self.subTest(fault=fault):
                directory = self.root / fault
                directory.mkdir()
                self.root = directory
                self.fixture()
                if fault == "added":
                    (self.output / "extra").write_bytes(b"untracked")
                elif fault == "missing":
                    (self.output / "part.bin").unlink()
                elif fault == "changed":
                    (self.output / "part.bin").write_bytes(b"different bytes")
                else:
                    self.context.write_text('{"recipe":"different"}')
                self.assertFalse(self.valid())

    def test_empty_malformed_and_symlinked_receipts_are_not_hits(self):
        self.fixture()
        path = state.receipt_path(self.journal, "family:validation")
        receipt = json.loads(path.read_text())
        receipt["outputs"] = {}
        self.json(path, receipt)
        self.assertFalse(self.valid())
        for value in ([], None, "invalid", {}):
            self.json(path, value)
            self.assertFalse(self.valid())
        path.unlink()
        path.symlink_to(self.context)
        self.assertFalse(self.valid())
        self.assertEqual(state.receipt_path(self.journal, "../../escape").parent, self.journal)

    def test_file_change_during_hash_cannot_be_hidden_by_restoring_mtime(self):
        path = self.root / "mutable"
        path.write_bytes(b"old bytes")
        before = path.stat()
        original = state.sha256
        def change(asked):
            result = original(asked)
            asked.write_bytes(b"new bytes")
            os.utime(asked, ns=(before.st_atime_ns, before.st_mtime_ns))
            return result
        with mock.patch.object(state, "sha256", side_effect=change):
            with self.assertRaisesRegex(ValueError, "changed while hashing"):
                state.fingerprint(path)

    def test_warehouse_extension_requires_same_identity_and_unchanged_committed_prefix(self):
        old = {"format": "otzaria-vector-warehouse", "version": 1, "identity": {"package": "model"},
               "records": 2, "batches": [{"first": 0, "records": 2, "keys_sha256": "a" * 64}]}
        newer = copy.deepcopy(old)
        newer["records"] = 3
        newer["batches"].append({"first": 2, "records": 1, "keys_sha256": "b" * 64})
        baseline = self.json(self.root / "old.json", old)
        current = self.json(self.root / "new.json", newer)
        self.assertTrue(state.warehouse_extends(baseline, current))
        for edit in (lambda value: value["identity"].update(package="other"),
                     lambda value: value["batches"][0].update(keys_sha256="0" * 64),
                     lambda value: value.update(records=1)):
            bad = copy.deepcopy(newer)
            edit(bad)
            self.json(current, bad)
            self.assertFalse(state.warehouse_extends(baseline, current))

    def test_measure_records_real_exit_resources_without_argv(self):
        report = self.root / "measure.jsonl"
        self.assertEqual(state.measured([sys.executable, "-c", "raise SystemExit(7)", "secret-argument"],
                                        report, "synthetic"), 7)
        value = json.loads(report.read_text())
        self.assertEqual(value["exit_code"], 7)
        self.assertGreaterEqual(value["wall_s"], 0)
        self.assertGreater(value["max_rss_kib"], 0)
        self.assertNotIn("secret-argument", report.read_text())


@unittest.skipUnless(shutil.which("zstd"), "zstd is required for the streaming round-trip")
class StreamingArtifacts(StorageFixture):
    def test_bounded_compressed_parts_round_trip_and_failed_checks_promote_nothing(self):
        source = self.root / "source.bin"
        source.write_bytes(random.Random(41).randbytes(90000))
        rows = artifact_io.pack(source, self.root / "output.zst", limit=16384, threads=1, level=1)
        self.assertGreater(len(rows), 1)
        self.assertTrue(all(row["size"] <= 16384 for row in rows))
        parts = [self.root / row["name"] for row in rows]
        whole = hashlib.sha256(b"".join(path.read_bytes() for path in parts)).hexdigest()
        manifest = self.json(self.root / "parts.json", {"sha256": whole, "parts": rows})
        restored = self.root / "restored.bin"
        artifact_io.unpack(parts, restored, whole, manifest=manifest)
        self.assertEqual(restored.read_bytes(), source.read_bytes())
        with self.assertRaisesRegex(ValueError, "existing"):
            artifact_io.unpack(parts, restored, whole, manifest=manifest)
        with self.assertRaisesRegex(ValueError, "digest mismatch"):
            artifact_io.unpack(parts, self.root / "failed.bin", "0" * 64)
        self.assertFalse((self.root / "failed.bin").exists())
        wrong = copy.deepcopy(rows)
        wrong[0]["sha256"] = "0" * 64
        self.json(manifest, {"sha256": whole, "parts": wrong})
        with self.assertRaisesRegex(ValueError, "part digest"):
            artifact_io.unpack(parts, self.root / "bad-part.bin", whole, manifest=manifest)
        self.assertFalse((self.root / "bad-part.bin").exists())
        self.assertEqual(list(self.root.glob("*.partial-*")), [])

    def archive(self, entries):
        raw = io.BytesIO()
        with tarfile.open(fileobj=raw, mode="w") as tar:
            for name, kind, data in entries:
                entry = tarfile.TarInfo(name)
                entry.type = kind
                entry.size = len(data) if kind == tarfile.REGTYPE else 0
                if kind == tarfile.SYMTYPE:
                    entry.linkname = "../../escape"
                tar.addfile(entry, io.BytesIO(data) if entry.isfile() else None)
        compressed = subprocess.run([shutil.which("zstd"), "-q", "-1", "-c"],
                                    input=raw.getvalue(), capture_output=True, check=True).stdout
        path = self.root / "archive.zst"
        path.write_bytes(compressed)
        return path, hashlib.sha256(compressed).hexdigest()

    def test_standard_root_directory_tar_is_accepted(self):
        path, digest = self.archive([(".", tarfile.DIRTYPE, b""),
                                     ("./index", tarfile.DIRTYPE, b""),
                                     ("./index/meta.json", tarfile.REGTYPE, b'{"valid":true}')])
        artifact_io.unpack([path], self.root / "index", digest, archive=True)
        self.assertEqual((self.root / "index/index/meta.json").read_bytes(), b'{"valid":true}')

    def test_unsafe_link_and_canonical_duplicate_tar_members_are_rejected_atomically(self):
        cases = [[("../escape", tarfile.REGTYPE, b"x")],
                 [("unsafe", tarfile.SYMTYPE, b"")],
                 [("a", tarfile.REGTYPE, b"one"), ("./a", tarfile.REGTYPE, b"two")]]
        for entries in cases:
            with self.subTest(entries=entries):
                path, digest = self.archive(entries)
                with self.assertRaisesRegex(ValueError, "unsafe or duplicate"):
                    artifact_io.unpack([path], self.root / "decoded", digest, archive=True)
                self.assertFalse((self.root / "decoded").exists())
                self.assertFalse((self.root.parent / "escape").exists())
                self.assertEqual(list(self.root.glob("*.partial-*")), [])

    def test_missing_compressor_cleans_its_private_stage(self):
        source = self.root / "source"
        source.write_bytes(b"input")
        for action in (lambda: artifact_io.pack(source, self.root / "out", zstd="/missing-zstd"),
                       lambda: artifact_io.unpack([source], self.root / "out", "0" * 64, zstd="/missing-zstd")):
            with self.assertRaises(FileNotFoundError):
                action()
            self.assertEqual(list(self.root.glob("*.partial-*")), [])


class InputSnapshots(StorageFixture):
    def fixture(self, tag="v1"):
        self.index = self.root / "index"
        self.index.mkdir(exist_ok=True)
        (self.index / "meta.json").write_bytes(b"{}")
        (self.index / "segment.bin").write_bytes(b"x" * 4096)
        self.db = self.root / "source.db"
        self.db.write_bytes(b"d" * 2048)
        self.cache = self.root / "cache"
        self.provenance = self.json(self.root / "provenance.json", {
            "schemaVersion": 1, "libraryReleaseTag": tag,
            "indexArchiveSha256": "a" * 64, "seforimDbZstSha256": "b" * 64})

    def publish(self, tag="v1", max_bytes=10000):
        return input_handoff.publish(self.cache, tag, self.index, self.db, self.provenance, max_bytes)

    def test_cached_snapshot_restores_exact_index_and_db(self):
        self.fixture()
        self.publish()
        out = self.root / "handoff"
        self.assertTrue(input_handoff.restore(self.cache, "v1", self.provenance, out))
        self.assertEqual(state.fingerprint(self.index), state.fingerprint(out / "index/index"))
        self.assertEqual(self.db.read_bytes(), (out / "seforim.db").read_bytes())
        with self.assertRaisesRegex(ValueError, "already exists"):
            input_handoff.restore(self.cache, "v1", self.provenance, out)

    def test_corrupt_destination_copy_is_never_accepted_and_is_cleaned(self):
        self.fixture()
        self.publish()
        original = input_handoff.copy
        def corrupt(source, target):
            original(source, target)
            if source.name == "seforim.db":
                target.write_bytes(b"wrong copied data")
        out = self.root / "handoff"
        with mock.patch.object(input_handoff, "copy", side_effect=corrupt):
            with self.assertRaisesRegex(ValueError, "destination digests"):
                input_handoff.restore(self.cache, "v1", self.provenance, out)
        self.assertFalse((out / "index/index").exists())
        self.assertFalse((out / "seforim.db").exists())

    def test_corrupt_cache_is_refused_before_copy(self):
        self.fixture()
        cached = self.publish()
        (cached / "seforim.db").write_bytes(b"corrupt")
        with mock.patch.object(input_handoff, "copy") as copying:
            with self.assertRaisesRegex(ValueError, "digest mismatch"):
                input_handoff.restore(self.cache, "v1", self.provenance, self.root / "handoff")
        copying.assert_not_called()

    def test_gc_removes_abandoned_partials_and_budgets_real_bytes_not_stale_receipts(self):
        self.fixture()
        first = self.publish()
        receipt_path = first / "receipt.json"
        receipt = json.loads(receipt_path.read_text())
        receipt["bytes"] = 0
        self.json(receipt_path, receipt)
        partial = self.cache / ".partial-dead-owner"
        partial.mkdir()
        (partial / "half-copy").write_bytes(b"p" * 20000)
        provenance = json.loads(self.provenance.read_text())
        provenance["libraryReleaseTag"] = "v2"
        self.json(self.provenance, provenance)
        second = self.publish("v2")
        self.assertTrue(second.exists())
        self.assertFalse(first.exists())
        self.assertFalse(partial.exists())
        self.assertLessEqual(input_handoff.stored_bytes(self.cache), 10000)

    def test_space_and_host_volume_are_checked_before_any_copy(self):
        self.fixture()
        with mock.patch.object(input_handoff.capacity, "check", return_value=[{"passed": False}]):
            with mock.patch.object(input_handoff, "copy") as copying:
                with self.assertRaisesRegex(ValueError, "space"):
                    self.publish()
                copying.assert_not_called()
        self.publish()
        with mock.patch.object(input_handoff.capacity, "check", return_value=[{"passed": False}]):
            with mock.patch.object(input_handoff, "copy") as copying:
                with self.assertRaisesRegex(ValueError, "space"):
                    input_handoff.restore(self.cache, "v1", self.provenance, self.root / "handoff")
                copying.assert_not_called()


class LedgerRecovery(StorageFixture):
    def generation(self, path, version):
        path.mkdir(parents=True)
        (path / "nested/deeper").mkdir(parents=True)
        (path / "nested/deeper/records.bin").write_bytes(f"generation {version}".encode())
        name = f"otzaria-vectors-12345678-v{version}-base.manifest.json"
        value = str(version) * 64
        self.json(path / "published.json", {"published": f"vectors-v{version}",
                  "manifest": name, "manifest_sha256": value, "to": version})
        publication = self.json(self.root / f"publication-{version}.json", {
            "published": True, "tag": f"vectors-v{version}", "target": "a" * 40,
            "assets": {name: {"size": 1, "sha256": value}}})
        ledger.seal(path, publication)
        return publication

    def test_both_rename_crash_boundaries_recover_without_losing_verified_generations(self):
        original = os.replace
        for boundary in (1, 2):
            with self.subTest(boundary=boundary):
                current = self.root / f"ledger-{boundary}"
                pending, previous = Path(str(current) + ".next"), Path(str(current) + ".prev")
                self.generation(current, 1)
                self.generation(pending, 2)
                calls = 0
                def crash(source, destination):
                    nonlocal calls
                    calls += 1
                    original(source, destination)
                    if calls == boundary:
                        raise OSError("simulated stop after rename")
                with mock.patch.object(ledger.os, "replace", side_effect=crash):
                    with self.assertRaisesRegex(OSError, "simulated"):
                        ledger.commit(current)
                self.assertTrue(ledger.valid(previous))
                ledger.commit(current)
                self.assertTrue(ledger.valid(current))
                self.assertEqual((current / "nested/deeper/records.bin").read_bytes(), b"generation 2")

    def test_incomplete_next_restores_valid_previous_and_remains_available_on_repeated_retry(self):
        current = self.root / "ledger"
        pending, previous = Path(str(current) + ".next"), Path(str(current) + ".prev")
        self.generation(previous, 1)
        pending.mkdir()
        (pending / "incomplete").write_bytes(b"preserve this")
        self.assertEqual(ledger.commit(current), "restored_previous")
        self.assertTrue(ledger.valid(current))
        self.assertEqual(ledger.commit(current), "incomplete_next_preserved")
        self.assertEqual((pending / "incomplete").read_bytes(), b"preserve this")

    def test_unverified_previous_is_not_promoted_and_valid_next_replaces_old(self):
        current = self.root / "ledger"
        previous = Path(str(current) + ".prev")
        previous.mkdir()
        (previous / "incomplete").write_text("old incomplete")
        with self.assertRaisesRegex(ValueError, "unverified previous"):
            ledger.commit(current)
        pending = Path(str(current) + ".next")
        self.generation(pending, 2)
        self.assertEqual(ledger.commit(current), "committed")
        self.assertTrue(ledger.valid(current))
        self.assertFalse(previous.exists())

    def test_seal_matches_publication_manifest_and_syncs_nested_directories(self):
        path = self.root / "ledger"
        publication = self.generation(path, 1)
        with mock.patch.object(ledger, "sync_parent", wraps=ledger.sync_parent) as sync:
            ledger.seal(path, publication)
        synced = [call.args[0] for call in sync.call_args_list]
        self.assertLess(synced.index(path / "nested/deeper"), synced.index(path / "nested"))
        self.assertLess(synced.index(path / "nested"), synced.index(path))
        receipt = json.loads(publication.read_text())
        next(iter(receipt["assets"].values()))["sha256"] = "0" * 64
        self.json(publication, receipt)
        with self.assertRaisesRegex(ValueError, "manifest does not match"):
            ledger.seal(path, publication)


class CapacityAndCapsules(StorageFixture):
    def test_wsl_host_capacity_is_an_independent_required_check(self):
        work, host = self.root / "work", self.root / "host"
        work.mkdir(); host.mkdir()
        def usage(path):
            return types.SimpleNamespace(free=100 if Path(path) == work else 50)
        with mock.patch.object(capacity.shutil, "disk_usage", side_effect=usage):
            checks = capacity.check(work, 60, 10, host)
        self.assertTrue(checks[0]["passed"])
        self.assertFalse(checks[1]["passed"])
        self.assertEqual(checks[1]["kind"], "wsl_host")
        with self.assertRaisesRegex(ValueError, "unavailable"):
            capacity.check(work, 1, 0, self.root / "missing")

    def test_allocation_budgets_include_live_extra_copies_and_refuse_negatives(self):
        estimate = {"shard_bytes": 100, "warehouse_append_bytes": 200,
                    "base_upper_bytes": 1000, "assembly_additional_upper_bytes": 4000}
        values = capacity.stage_budgets(estimate, backup_bytes=500, pending_upload_bytes=750)
        self.assertGreater(values["package"], estimate["base_upper_bytes"])
        self.assertGreaterEqual(values["persist"], 1500)
        self.assertGreaterEqual(values["overlap"], 4750)
        with self.assertRaisesRegex(ValueError, "negative"):
            capacity.stage_budgets(dict(estimate, shard_bytes=-1))

    def capsule(self):
        self.work, self.state = self.root / "work", self.root / "state"
        self.work.mkdir(); self.state.mkdir()
        family = self.work / "family"
        family.mkdir()
        values = {field: "" for field in context.FIELDS}
        values.update(name="family", prefix="vectors-family", FAMILY=str(self.state / "model.json"),
                      FW=str(family), CONTEXT=str(family / "context.json"), ID8="a" * 8,
                      MANIFEST_SHA="a" * 64, PLAN_IDENTITY="b" * 64,
                      PASSAGE_PACKAGE_CHECKSUM="c" * 64, LEDGER_BYTES="0",
                      RELEASE_TAG="vectors-family-v1", STEM="otzaria-vectors-aaaaaaaa-v1-base")
        self.payload = family / "data.zst"
        self.payload.write_bytes(b"verified compressed bytes")
        body = {"format": "otzaria-prepared-family-v1", "values": values,
                "arrays": {"DATA": [str(self.payload)], "DELTA_DATA": [], "CHAIN": []}}
        self.path = self.root / "capsule.json"
        self.write_capsule(body)
        return body

    def write_capsule(self, body):
        self.json(self.path, {"body": body, "sha256": context.digest(body)})

    def test_capsule_paths_keys_and_hash_are_checked_without_evaluating_text(self):
        body = self.capsule()
        body["values"]["anchor"] = "literal $(not-a-command) `also-not-a-command`"
        self.write_capsule(body)
        self.assertEqual(context.read(self.path, self.work, self.state), body)
        bad = copy.deepcopy(body)
        bad["values"]["FW"] = str(self.root / "outside")
        self.write_capsule(bad)
        with self.assertRaisesRegex(ValueError, "escapes"):
            context.read(self.path, self.work, self.state)
        bad = copy.deepcopy(body)
        bad["values"]["PATH"] = "/untrusted"
        self.write_capsule(bad)
        with self.assertRaisesRegex(ValueError, "unexpected"):
            context.read(self.path, self.work, self.state)
        self.write_capsule(body)
        document = json.loads(self.path.read_text())
        document["body"]["values"]["FW"] = "changed without resealing"
        self.json(self.path, document)
        with self.assertRaisesRegex(ValueError, "invalid"):
            context.read(self.path, self.work, self.state)

    def test_capsule_symlinks_cannot_escape_and_prepared_payload_change_invalidates_receipt(self):
        body = self.capsule()
        run_context = self.json(self.root / "context.json", {"run": 1})
        journal = self.root / "journal"
        state.seal(journal, "prepared", run_context, [self.payload], [self.path])
        self.payload.write_bytes(b"changed payload after preparation")
        self.assertFalse(state.valid(journal, "prepared", run_context, [self.payload]))
        link = self.work / "escape"
        link.symlink_to(self.root / "outside", target_is_directory=True)
        body["arrays"]["DATA"] = [str(link / "data")]
        self.write_capsule(body)
        with self.assertRaisesRegex(ValueError, "escapes"):
            context.read(self.path, self.work, self.state)

    def test_capsule_requires_nonempty_paths_safe_ledger_id_and_real_digest(self):
        body = self.capsule()
        for field, value in (("FW", ""), ("ID8", "../escape"), ("MANIFEST_SHA", "not-a-digest")):
            with self.subTest(field=field):
                bad = copy.deepcopy(body)
                bad["values"][field] = value
                self.write_capsule(bad)
                with self.assertRaises(ValueError):
                    context.read(self.path, self.work, self.state)


@unittest.skipUnless(Path("/proc/self/stat").exists(), "Linux process inventory is required")
class ProcessLifetimes(StorageFixture):
    def test_separate_session_descendant_stops_but_unrelated_sibling_survives(self):
        script = ("import subprocess,sys; "
                  "child=subprocess.Popen([sys.executable,'-c','import time; time.sleep(60)'],start_new_session=True); "
                  "print(child.pid,flush=True); child.wait()")
        root = subprocess.Popen([sys.executable, "-c", script], stdout=subprocess.PIPE,
                                text=True, start_new_session=True)
        sibling = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"], start_new_session=True)
        child = None
        try:
            self.assertTrue(select.select([root.stdout], [], [], 5)[0])
            child = int(root.stdout.readline())
            self.assertEqual(os.getsid(child), child)
            self.assertIn(child, process_control.descendants(root.pid, process_control.processes()))
            process_control.terminate(root.pid, grace=0.02)
            root.wait(timeout=5)
            self.assertNotIn(child, process_control.processes())
            self.assertIsNone(sibling.poll())
        finally:
            process_control.terminate(root.pid, grace=0)
            for process in (root, sibling):
                if process.poll() is None:
                    process.kill()
                process.wait(timeout=5)
            root.stdout.close()
            if child in process_control.processes():
                os.kill(child, signal.SIGKILL)

    def test_measured_command_forwards_sigterm_and_records_failure(self):
        report = self.root / "metrics.jsonl"
        process = subprocess.Popen([sys.executable, str(Path(state.__file__)), "measure", "--name", "cancel",
                                    "--report", str(report), "--", sys.executable, "-c",
                                    "import time; print('ready',flush=True); time.sleep(60)"],
                                   stdout=subprocess.PIPE, text=True, start_new_session=True)
        try:
            self.assertTrue(select.select([process.stdout], [], [], 5)[0])
            self.assertEqual(process.stdout.readline().strip(), "ready")
            process.send_signal(signal.SIGTERM)
            self.assertEqual(process.wait(timeout=5), 128 + signal.SIGTERM)
            self.assertEqual(json.loads(report.read_text())["exit_code"], -signal.SIGTERM)
        finally:
            process_control.terminate(process.pid, grace=0)
            if process.poll() is None:
                process.kill()
            process.wait(timeout=5)
            process.stdout.close()


if __name__ == "__main__":
    unittest.main()
