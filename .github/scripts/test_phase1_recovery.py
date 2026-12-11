"""Real tiny-file restore tests; system mounts/API are the only mocked boundaries."""
from contextlib import ExitStack, closing, redirect_stdout
import copy
import errno
import hashlib
import io
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

import phase1_recovery as recovery

try:
    import yaml
except ImportError:
    yaml = None

HERE = Path(__file__).parent
SELECTOR = "48780359002:1"
RECORD = HERE.parent / "contracts/phase1-recovery/run-48780359002-attempt-1.json"


class Phase1RecoveryTest(unittest.TestCase):
    def setUp(self):
        self.quiet = redirect_stdout(io.StringIO())
        self.quiet.__enter__()
        self.addCleanup(self.quiet.__exit__, None, None, None)
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.workspace = self.root / "workspace"
        self.build = self.workspace / "build"
        self.build.mkdir(parents=True)
        self.mount = self.root / "d"
        self.host = self.root / "c"
        self.host.mkdir()
        self.contracts = self.root / "contracts"
        self.contracts.mkdir()
        self.record = json.loads(RECORD.read_text())
        self.record["source_workspace"] = str(self.workspace)
        self.inputs = {**self.record["inputs"], "phase1_recovery": SELECTOR,
                       "private_repo": "", "private_tag": "", "private_asset_sha256": "",
                       "relink_recovery_run_id": ""}
        self.backup = self.mount / "OtzariaRecovery/run-48780359002/attempt-1/post-generate"
        self.backup.mkdir(parents=True)
        with closing(sqlite3.connect(self.backup / "seforim.db")) as db, db:
            db.execute("CREATE TABLE schema_meta (key TEXT PRIMARY KEY NOT NULL, value TEXT NOT NULL)")
            db.executemany("INSERT INTO schema_meta VALUES (?,?)", [("db_version", "43"), ("db_schema_version", "7")])
        for name in recovery.FILES[1:]:
            (self.backup / name).write_bytes((name + "\n").encode() * 20)
        (self.backup / "image-embed-report.json").write_text('{"failed":1,"failures":[]}\n')
        for directory, head in ((self.workspace / ".git", self.record["source_commit"]),
                                (self.workspace / ".pipeline-control/.git", "a" * 40)):
            directory.mkdir(parents=True)
            (directory / "HEAD").write_text(head + "\n")
        self.paths = mock.patch.multiple(recovery, CONTRACTS=self.contracts, BACKUP_MOUNT=self.mount,
                                         HOST_MOUNT=self.host, WORKSPACE=self.workspace)
        self.paths.start()
        self.addCleanup(self.paths.stop)
        self.env = {"GITHUB_REPOSITORY": recovery.REPOSITORY, "GITHUB_WORKSPACE": str(self.workspace),
                    "GITHUB_SHA": "a" * 40, "PHASE1_RECOVERY": SELECTOR,
                    "DISPATCH_INPUTS_JSON": json.dumps(self.inputs),
                    "DISCOVER_DB_VERSION": "43", "DISCOVER_SEED_TAG": self.record["allocator_seed"]["tag"],
                    "IMAGE_EMBED_MAX_FAILURES": "20", "GITHUB_OUTPUT": str(self.root / "output"),
                    "GITHUB_ENV": str(self.root / "env"),
                    **{"ACRONYMIZER_" + k.upper(): v for k, v in self.record["acronymizer"].items()}}
        self.environment = mock.patch.dict(os.environ, self.env)
        self.environment.start()
        self.addCleanup(self.environment.stop)
        self.repin()

    def repin(self, change=None):
        self.manifest = {
            "format": "otzaria-phase1-backup-v1", "status": "ready_for_manual_recovery",
            "phase": "post-generate-pre-linker", "automatic_workflow_resume": False,
            **{k: self.record[k] for k in ("run_id", "run_attempt", "source_commit", "control_commit", "source_workspace", "inputs")},
            "files": [{"name": name, "size": (self.backup / name).stat().st_size,
                       "sha256": hashlib.sha256((self.backup / name).read_bytes()).hexdigest()} for name in recovery.FILES],
            "source_stat_identity": {}, "started_utc": "2026-12-11T14:27:47+00:00",
            "verified_utc": "2026-12-11T14:31:23+00:00",
        }
        self.manifest["total_bytes"] = sum(item["size"] for item in self.manifest["files"])
        if change:
            change(self.manifest)
        raw = (json.dumps(self.manifest, sort_keys=True) + "\n").encode()
        (self.backup / "READY.json").write_bytes(raw)
        self.record["manifest_sha256"] = hashlib.sha256(raw).hexdigest()
        self.write_record()

    def write_record(self):
        (self.contracts / "run-48780359002-attempt-1.json").write_text(json.dumps(self.record))

    def mocked_system(self):
        stack = ExitStack()
        for name in ("check_host", "check_copy_budget", "check_origin", "check_releases"):
            stack.enter_context(mock.patch.object(recovery, name))
        stack.enter_context(mock.patch.object(recovery, "available", return_value=128 * recovery.GIB))
        return stack

    def restore(self):
        with self.mocked_system():
            return recovery.restore(recovery.load_contract(SELECTOR, self.inputs))

    def assert_not_published(self):
        self.assertFalse((self.build / "phase1-recovery.json").exists())
        self.assertFalse((self.root / "env").exists())
        self.assertFalse((self.root / "output").exists())

    def test_restore_copies_six_exact_files_and_outputs_only_after_success(self):
        before = {p.name: p.read_bytes() for p in self.backup.iterdir()}
        with self.mocked_system(), mock.patch.object(sys, "argv", ["phase1_recovery.py", "restore"]):
            recovery.main()
        self.assertEqual({p.name for p in self.build.iterdir()}, set(recovery.FILES) | {"phase1-recovery.json"})
        for name in recovery.FILES:
            self.assertEqual((self.build / name).read_bytes(), before[name])
            self.assertNotEqual((self.build / name).stat().st_ino, (self.backup / name).stat().st_ino)
        self.assertEqual({p.name: p.read_bytes() for p in self.backup.iterdir()}, before)
        values = dict(line.split("=", 1) for line in (self.root / "env").read_text().splitlines())
        self.assertEqual(values["SNAPSHOT_ZST_SHA256"], next(x["sha256"] for x in self.manifest["files"] if x["name"] == "lines_snapshot.db.zst"))
        for field in ("tag", "asset", "sha256"):
            self.assertEqual(values["ALLOCATOR_SEED_" + field.upper()], self.record["allocator_seed"][field])
        self.assertEqual((self.root / "output").read_text(), "restored=true\n")

    def test_every_original_input_must_match_with_its_type(self):
        for name in recovery.INPUT_KEYS:
            with self.subTest(name=name):
                changed = {**self.inputs, name: not self.inputs[name] if name == "prerelease" else self.inputs[name] + "-changed"}
                with self.assertRaises(recovery.Refused):
                    recovery.load_contract(SELECTOR, changed)
        with self.assertRaises(recovery.Refused):
            recovery.load_contract(SELECTOR, {**self.inputs, "prerelease": "false"})

    def test_private_or_unknown_input_is_refused(self):
        for name in ("private_repo", "private_tag", "private_asset_sha256", "unexpected"):
            with self.subTest(name=name), self.assertRaises(recovery.Refused):
                recovery.load_contract(SELECTOR, {**self.inputs, name: "changed"})

    def test_free_path_and_unreviewed_selectors_are_refused(self):
        for value in ("../../tmp", "48780359002:0", "48780359002:1/../../x", "999:1"):
            with self.subTest(value=value), self.assertRaises((recovery.Refused, OSError)):
                recovery.load_contract(value, {**self.inputs, "phase1_recovery": value})

    def test_manifest_hash_mismatch_stops_before_copy(self):
        with (self.backup / "READY.json").open("ab") as stream:
            stream.write(b" ")
        with self.assertRaisesRegex(recovery.Refused, "READY.json differs"):
            self.restore()
        self.assertEqual(list(self.build.iterdir()), [])
        self.assert_not_published()

    def test_manifest_provenance_or_file_set_cannot_change(self):
        original = self.record.copy()
        for change in (lambda m: m.update(run_id=1), lambda m: m.update(control_commit="f" * 40),
                       lambda m: m.update(automatic_workflow_resume=True),
                       lambda m: m.update(inputs={**m["inputs"], "prerelease": 0}),
                       lambda m: m["files"][0].update(name="../seforim.db"),
                       lambda m: m["files"][0].update(name="seforim.db.buildstate")):
            self.record = original.copy()
            self.repin(change)
            with self.assertRaises(recovery.Refused):
                self.restore()
            self.assertEqual(list(self.build.iterdir()), [])

    def test_missing_or_symlinked_file_is_refused(self):
        target = self.backup / "linker_sidecar.tsv"
        data = target.read_bytes()
        target.unlink()
        with self.assertRaises(recovery.Refused):
            self.restore()
        external = self.root / "external"
        external.write_bytes(data)
        target.symlink_to(external)
        with self.assertRaises(recovery.Refused):
            self.restore()
        self.assertEqual(list(self.build.iterdir()), [])

    def test_symlinked_backup_ancestor_or_destination_is_refused(self):
        real = self.backup.with_name("actual")
        self.backup.rename(real)
        self.backup.symlink_to(real, target_is_directory=True)
        with self.assertRaises(OSError):
            self.restore()
        self.backup.unlink()
        real.rename(self.backup)
        actual_build = self.build.with_name("actual-build")
        self.build.rename(actual_build)
        self.build.symlink_to(actual_build, target_is_directory=True)
        with self.assertRaises(OSError):
            self.restore()
        self.assertEqual(list(actual_build.iterdir()), [])

    def test_nonregular_metadata_and_source_are_refused_without_open_blocking(self):
        ready = self.backup / "READY.json"
        raw = ready.read_bytes()
        ready.unlink()
        os.mkfifo(ready)
        with self.assertRaisesRegex(recovery.Refused, "invalid metadata file"):
            self.restore()
        ready.unlink()
        ready.write_bytes(raw)
        source = self.backup / "linker_sidecar.tsv"
        source.unlink()
        os.mkfifo(source)
        with self.assertRaisesRegex(recovery.Refused, "wrong-sized"):
            self.restore()
        self.assertEqual(list(self.build.iterdir()), [])

    def test_sqlite_sidecar_or_incomplete_marker_is_refused(self):
        for name in ("seforim.db-wal", "seforim.db.buildstate-journal", "seforim.db.candidate", "INCOMPLETE"):
            path = self.backup / name
            path.write_bytes(b"unfinished")
            with self.subTest(name=name), self.assertRaisesRegex(recovery.Refused, "partial, sidecar"):
                self.restore()
            path.unlink()
        self.assertEqual(list(self.build.iterdir()), [])

    def test_source_hash_mismatch_leaves_only_incomplete_copy(self):
        path = self.backup / "linker_sidecar.tsv"
        path.write_bytes(b"X" + path.read_bytes()[1:])
        with self.assertRaisesRegex(recovery.Refused, "backup SHA256 differs"):
            self.restore()
        self.assert_not_published()
        self.assertEqual({p.name for p in self.build.iterdir()}, {".phase1-recovery-incomplete"})

    def test_changed_source_after_its_copy_fails_global_identity_check(self):
        original = recovery.copy_one
        def changed(source, stage, item, before, deadline, build):
            result = original(source, stage, item, before, deadline, build)
            if item["name"] == "seforim.db":
                path = self.backup / item["name"]
                info = path.stat()
                with path.open("r+b") as stream:
                    stream.seek(-1, os.SEEK_END)
                    stream.write(b"X")
                os.utime(path, ns=(info.st_atime_ns, info.st_mtime_ns))
            return result
        with mock.patch.object(recovery, "copy_one", side_effect=changed), self.assertRaisesRegex(recovery.Refused, "global backup identity"):
            self.restore()
        self.assert_not_published()

    def test_readback_hash_mismatch_never_adopts_files(self):
        original = recovery.hash_file
        def corrupted(*args):
            _, info = original(*args)
            return "0" * 64, info
        with mock.patch.object(recovery, "hash_file", side_effect=corrupted), self.assertRaisesRegex(recovery.Refused, "restored SHA256"):
            self.restore()
        self.assert_not_published()

    def test_existing_destination_is_not_overwritten(self):
        target = self.build / "seforim.db"
        target.write_bytes(b"existing")
        with self.assertRaisesRegex(recovery.Refused, "never overwrites"):
            self.restore()
        self.assertEqual(target.read_bytes(), b"existing")
        self.assert_not_published()

    def test_disk_full_mid_copy_does_not_publish_or_change_backup(self):
        before = {p.name: p.read_bytes() for p in self.backup.iterdir()}
        def partial(handle, data, deadline):
            os.write(handle, data[:3])
            raise OSError(errno.ENOSPC, "synthetic disk full")
        with mock.patch.object(recovery, "write_all", side_effect=partial), self.assertRaises(OSError):
            self.restore()
        self.assert_not_published()
        self.assertEqual({p.name: p.read_bytes() for p in self.backup.iterdir()}, before)

    def test_partial_publication_failure_retains_incomplete_marker(self):
        original = os.link
        calls = []
        def link(*args, **kwargs):
            calls.append(args[0])
            if len(calls) == 2:
                raise OSError(errno.EIO, "synthetic link failure")
            return original(*args, **kwargs)
        with mock.patch.object(recovery.os, "link", side_effect=link), self.assertRaises(OSError):
            self.restore()
        self.assert_not_published()
        self.assertTrue((self.build / ".phase1-recovery-incomplete").is_dir())
        self.assertTrue((self.build / "seforim.db").is_file())

    def test_restored_numeric_version_and_image_gate_are_enforced(self):
        with closing(sqlite3.connect(self.backup / "seforim.db")) as db, db:
            db.execute("UPDATE schema_meta SET value='44' WHERE key='db_version'")
        self.repin()
        with self.assertRaisesRegex(recovery.Refused, "DB version/schema"):
            self.restore()
        self.assert_not_published()

    def test_image_failures_cannot_bypass_generate_gate(self):
        (self.backup / "image-embed-report.json").write_text('{"failed":21,"failures":[]}')
        self.repin()
        with self.assertRaisesRegex(recovery.Refused, "image failure gate"):
            self.restore()
        self.assert_not_published()

    def test_current_checkout_and_discovery_must_match(self):
        with mock.patch.dict(os.environ, {"DISCOVER_DB_VERSION": "44"}), self.assertRaisesRegex(recovery.Refused, "discovered version/seed"):
            self.restore()
        (self.workspace / ".git/HEAD").write_text("f" * 40 + "\n")
        with self.assertRaisesRegex(recovery.Refused, "checkout differs"):
            self.restore()
        self.assertEqual(list(self.build.iterdir()), [])

    def test_physical_host_free_space_is_separate_from_guest_space(self):
        with mock.patch.object(recovery.os.path, "ismount", return_value=True), \
             mock.patch.object(recovery, "available", side_effect=lambda p: 39 * recovery.GIB if p == self.host else 700 * recovery.GIB):
            with self.assertRaisesRegex(recovery.Refused, "Windows C:"):
                recovery.check_host()
        with mock.patch.object(recovery.os.path, "ismount", return_value=True), \
             mock.patch.object(recovery, "available", return_value=80 * recovery.GIB):
            recovery.check_host()

    def test_copy_budget_requires_real_tmpfs_ram_and_pair_publication_room(self):
        mountinfo = f"1 0 0:1 / {self.build} rw - tmpfs tmpfs rw\n"
        memory = "MemAvailable: 46137344 kB\n"
        def proc_text(path, *args, **kwargs):
            return mountinfo if str(path) == "/proc/self/mountinfo" else memory
        with mock.patch.object(recovery.os.path, "ismount", return_value=True), \
             mock.patch.object(Path, "read_text", proc_text), mock.patch.object(recovery, "available", return_value=26 * recovery.GIB):
            recovery.check_copy_budget(self.manifest, self.build)
            large = copy.deepcopy(self.manifest)
            large["files"][0]["size"] = 13 * recovery.GIB
            large["total_bytes"] = 14 * recovery.GIB
            with self.assertRaisesRegex(recovery.Refused, "pair-publication"):
                recovery.check_copy_budget(large, self.build)
            memory = "MemAvailable: 45088768 kB\n"
            with self.assertRaisesRegex(recovery.Refused, "44 GiB MemAvailable"):
                recovery.check_copy_budget(self.manifest, self.build)
        with mock.patch.object(recovery.os.path, "ismount", return_value=False), self.assertRaisesRegex(recovery.Refused, "not a mounted"):
            recovery.check_copy_budget(self.manifest, self.build)

    def test_origin_requires_exact_failed_attempt_and_successful_generate_dump(self):
        run = {"id": self.record["run_id"], "run_attempt": 1, "head_sha": self.record["control_commit"],
               "event": "workflow_dispatch", "path": ".github/workflows/manual-generate-release.yml",
               "status": "completed", "conclusion": "failure"}
        jobs = {"total_count": 1, "jobs": [{"steps": [
            {"name": "Generate Seforim Database", "conclusion": "success"},
            {"name": "Dump lines snapshot for the linker", "conclusion": "success"}]}]}
        latest = run.copy()
        with mock.patch.object(recovery, "gh_json", side_effect=lambda endpoint: jobs if "/jobs?" in endpoint else (run if "/attempts/" in endpoint else latest)):
            recovery.check_origin(self.record)
            for field, value in (("status", "in_progress"), ("run_attempt", 2), ("head_sha", "f" * 40), ("conclusion", "success")):
                previous, run[field] = run[field], value
                with self.subTest(field=field), self.assertRaises(recovery.Refused):
                    recovery.check_origin(self.record)
                run[field] = previous
            latest["run_attempt"] = 2
            latest["conclusion"] = "cancelled"
            recovery.check_origin(self.record)
            for state in ("queued", "in_progress", "waiting"):
                latest["status"] = state
                with self.subTest(latest_status=state), self.assertRaisesRegex(recovery.Refused, "active or changed"):
                    recovery.check_origin(self.record)
            latest["status"] = "completed"
            jobs["jobs"][0]["steps"][1]["conclusion"] = "failure"
            with self.assertRaisesRegex(recovery.Refused, "Generate and Dump"):
                recovery.check_origin(self.record)

    def test_newer_release_or_changed_seed_prevents_old_version_publication(self):
        seed = self.record["allocator_seed"]
        releases = [{"tag_name": seed["tag"], "draft": False,
                     "assets": [{"name": seed["asset"], "digest": "sha256:" + seed["sha256"], "size": 744216709}]}]
        with mock.patch.object(recovery, "gh_json", return_value=releases):
            recovery.check_releases(self.record)
            releases.append({"tag_name": "v43-20261211180000", "draft": False, "assets": []})
            with self.assertRaisesRegex(recovery.Refused, "next release"):
                recovery.check_releases(self.record)
            releases.pop()
            releases[0]["assets"][0]["digest"] = "sha256:" + "0" * 64
            with self.assertRaisesRegex(recovery.Refused, "seed asset changed"):
                recovery.check_releases(self.record)

    def test_github_errors_never_emit_raw_stderr(self):
        result = subprocess.CompletedProcess([], 1, b"", b"secret-token must not appear")
        with mock.patch.object(recovery.subprocess, "run", return_value=result), self.assertRaises(recovery.Refused) as error:
            recovery.gh_json("repos/example")
        self.assertEqual(str(error.exception), "GitHub identity read failed")
        with mock.patch.object(recovery.subprocess, "run", side_effect=subprocess.TimeoutExpired("secret-command", 30)), self.assertRaises(recovery.Refused) as error:
            recovery.gh_json("repos/example")
        self.assertEqual(str(error.exception), "GitHub identity read timed out")


@unittest.skipIf(yaml is None, "PyYAML unavailable")
class Phase1WorkflowTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.workflow = yaml.safe_load((HERE.parent / "workflows/manual-generate-release.yml").read_text())
        cls.steps = {step.get("name"): step for step in cls.workflow["jobs"]["build-and-release"]["steps"]}

    def test_requested_recovery_never_falls_back_to_generate_or_reseed(self):
        restore = self.steps["Restore verified Phase1 backup"]
        self.assertEqual(restore["if"], "inputs.phase1_recovery != '' && steps.resume.outputs.resume != 'true'")
        self.assertEqual(restore["run"], "python3 .pipeline-control/.github/scripts/phase1_recovery.py restore")
        self.assertNotIn("continue-on-error", restore)
        for name in ("Generate Seforim Database", "Dump lines snapshot for the linker", "Seed allocator from offset-1 release"):
            condition = self.steps[name]["if"]
            self.assertIn("inputs.phase1_recovery == ''", condition)
            self.assertIn("steps.resume.outputs.resume != 'true'", condition)
        names = list(self.steps)
        self.assertLess(names.index("Mount RAM-backed build dir (tmpfs)"), names.index("Restore verified Phase1 backup"))
        self.assertLess(names.index("Auto-discover prior releases"), names.index("Restore verified Phase1 backup"))
        self.assertLess(names.index("Restore verified Phase1 backup"), names.index("Generate Seforim Database"))
        self.assertLess(names.index("Preflight reviewed Phase1 backup on this runner"), names.index("Verify pinned lineage and extract exact inputs"))

    def test_existing_linker_phase2_qa_and_publish_gates_are_not_skipped(self):
        for name, step in self.steps.items():
            if name and any(token in name for token in ("immutable snapshot", "Run LinkerToOtzaria", "Apply LINKER", "QA —", "Stage release", "Seal the staged")):
                self.assertNotIn("phase1_recovery", step.get("if", ""), name)
        acronym = self.steps["Restore exact acronymizer for Phase1 QA"]["run"]
        self.assertIn('gh release download "$ACRONYMIZER_TAG"', acronym)
        self.assertIn('echo "$ACRONYMIZER_SHA256  $target" | sha256sum -c -', acronym)
        resume = self.steps["Resume from the staged-assets checkpoint"]
        self.assertEqual(resume["env"]["DISPATCH_INPUTS_JSON"], "${{ toJSON(inputs) }}")

    def test_new_suite_runs_in_hosted_ci_and_reconcile(self):
        reconcile = next(s for s in self.workflow["jobs"]["reconcile"]["steps"] if s.get("name") == "Validate local orchestration boundary contracts")
        self.assertIn("test_phase1_recovery \\", reconcile["run"])
        self.assertIn("test_phase1_recovery \\", (HERE.parent / "workflows/ci.yml").read_text())


if __name__ == "__main__":
    unittest.main()
