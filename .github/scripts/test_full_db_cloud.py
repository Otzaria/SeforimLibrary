"""The full DB a hosted runner puts in the draft is the one this machine staged, or the machine uploads it."""
import contextlib
import hashlib
import io
import json
import os
from pathlib import Path
import random
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

SCRIPTS = Path(__file__).resolve().parent
sys.path[:0] = [str(SCRIPTS), str(SCRIPTS / "vectors")]
import cloud_assembly
import full_db_cloud as cloud
from test_cloud_assembly import CloudGitHub
from test_release_transport import TransportFixture

TAG, PREVIOUS = "v44-20261217120000", "v43-20261210120000"
TRANSFER = f"full-db-transfer-{TAG}"
NAME = "seforim-schema7.db.zst"
TARGET = "a" * 40


@unittest.skipIf(shutil.which("zstd") is None or os.name == "nt", "needs zstd and a POSIX shell")
class FullDbCloud(TransportFixture):
    def setUp(self):
        super().setUp()
        self.client = CloudGitHub(self.root)
        self.client.cloud = self.assembled
        self.cloud_error = None
        random.seed(5)
        rows = [random.randbytes(48) for _ in range(12000)]
        old = self.root / "old.db"
        old.write_bytes(b"".join(rows))
        for at in range(0, 12000, 900):
            rows.insert(at, random.randbytes(48))
        self.db = self.root / "seforim.db"
        self.db.write_bytes(b"".join(rows))
        self.full = self.root / "full-db"
        self.full.mkdir()
        self.compress(old, self.full / "previous.db.zst")
        archive = (self.full / "previous.db.zst").read_bytes()
        self.client.seed(PREVIOUS, {NAME + ".manifest.json": b"{}", NAME + ".part-000": archive[:300_000],
                                    NAME + ".part-001": archive[300_000:], "patch-v42-v43.db.zst": b"p"})
        self.client.seed(TAG, {"seforim.db.buildstate.zst": b"state"}, draft=True)
        self.client.releases[TAG]["target_commitish"] = TARGET
        self.stage()

    @staticmethod
    def compress(source, target):
        subprocess.run(["zstd", "-q", "-19", "-T2", "-f", "-o", str(target), str(source)], check=True)

    def stage(self, part=250_000):
        """What full_db_early.sh leaves: staged.json over the archive's parts and their manifest."""
        archive = self.root / "archive"
        self.compress(self.db, archive)
        data = archive.read_bytes()
        self.staged = {f"{NAME}.part-{at // part:03d}": data[at:at + part] for at in range(0, len(data), part)}
        rows = [{"name": name, "size": len(value), "sha256": hashlib.sha256(value).hexdigest()}
                for name, value in {NAME + ".manifest.json": b"{...}", **self.staged}.items()]
        (self.full / "staged.json").write_text(json.dumps({"assets": rows}))

    def assembled(self, transfer):
        # The machine states the digests after the dispatch; here the runner starts once they are there.
        self.queued = transfer
        return {"status": "queued", "conclusion": ""}

    def runner(self):
        work = self.root / "runner"
        shutil.rmtree(work, ignore_errors=True)
        work.mkdir()
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                cloud.assemble(self.client, self.queued, work)
        except Exception as error:
            self.cloud_error = error
            return {"status": "completed", "conclusion": "failure"}
        return {"status": "completed", "conclusion": "success"}

    def send(self, runner=None):
        wait = cloud_assembly.wait_for_run

        def waited(client, nonce, *, workflow, wait_s):
            self.assertEqual(workflow, "assemble-full-db.yml")
            if wait_s == cloud.RUN_WAIT_S:
                self.client.runs[-1].update((runner or self.runner)())
            return wait(client, nonce, workflow=workflow, wait_s=0.2)
        self.out = io.StringIO()
        with contextlib.redirect_stdout(self.out), contextlib.redirect_stderr(self.out), \
                mock.patch.object(cloud_assembly.time, "sleep"), \
                mock.patch.object(cloud_assembly, "zstd_version", return_value="1.5.5"), \
                mock.patch.object(cloud_assembly, "wait_for_run", waited):
            try:
                return cloud.send(self.client, TAG, TARGET, root=self.full, database=self.db,
                                  previous_tag=PREVIOUS, asset=NAME, window=64 * 1024)
            finally:
                self.assertNotIn(TRANSFER, self.client.releases)   # nothing is left behind
                self.assertFalse(list(self.full.glob("cloud-*")))

    def in_draft(self):
        return {name: data for (tag, name), data in self.client.data.items() if tag == TAG and name.startswith(NAME)}

    def machine_uploads(self):
        return [Path(args[3]).name for args in self.client.actions
                if args[:2] == ["release", "upload"] and "runner" not in args[3]]

    def test_the_draft_gets_the_staged_bytes_for_the_price_of_the_delta(self):
        self.assertTrue(self.send(), self.out.getvalue())
        self.assertGreater(len(self.staged), 1)
        self.assertEqual(self.in_draft(), self.staged)
        self.assertEqual(self.machine_uploads(), [cloud_assembly.DELTA_NAME, cloud.EXPECTED_NAME])
        sent = int(self.out.getvalue().split("a delta of ")[1].split()[0])
        self.assertLess(sent, self.db.stat().st_size // 10)

    def test_patches_uploaded_meanwhile_are_no_conflict(self):
        def runner():
            self.client.put(TAG, "patch-v43-v44.db.zst", b"patch")
            return self.runner()
        self.assertTrue(self.send(runner))
        self.assertEqual(self.in_draft(), self.staged)

    def test_an_archive_with_other_bytes_is_never_uploaded(self):
        staged = json.loads((self.full / "staged.json").read_text())
        staged["assets"][-1]["sha256"] = "0" * 64
        (self.full / "staged.json").write_text(json.dumps(staged))
        self.assertFalse(self.send())
        self.assertRegex(str(self.cloud_error), "build machine's")
        self.assertEqual(self.in_draft(), {})

    def test_a_cut_off_upload_leaves_nothing_the_machine_would_trip_over(self):
        self.client.failures[("upload", NAME + ".part-001")] = ["cut_off_forbidden"]
        self.assertFalse(self.send())
        self.assertEqual(self.in_draft(), {NAME + ".part-000": self.staged[NAME + ".part-000"]})
        self.assertTrue(all(asset.get("state", "uploaded") == "uploaded"
                            for asset in self.client.releases[TAG]["assets"]))

    def test_another_draft_is_never_written(self):
        def published():
            self.client.releases[TAG]["draft"] = False
            try:
                return self.runner()
            finally:
                self.client.releases[TAG]["draft"] = True
        self.assertFalse(self.send(published))
        self.assertIn("gone or changed", str(self.cloud_error))
        self.assertEqual(self.in_draft(), {})

    def test_a_run_that_never_starts_is_cancelled(self):
        self.assertFalse(self.send(lambda: {}))
        self.assertIn(["run", "cancel"], [args[:2] for args in self.client.actions])

    def test_a_failed_compression_cancels_the_run(self):
        (self.full / "staged.json").unlink()
        (self.full / "run.done").write_text("failed\n")
        with self.assertRaisesRegex(ValueError, "compression on this machine failed"):
            self.send()
        self.assertIn(["run", "cancel"], [args[:2] for args in self.client.actions])

    def test_unrelated_databases_are_not_worth_a_run(self):
        self.db.write_bytes(random.randbytes(600_000))
        with self.assertRaisesRegex(ValueError, "too little in common"):
            self.send()
        self.assertFalse(self.client.runs)

    def test_the_archive_of_a_release_is_its_highest_schema(self):
        def names(*assets):
            return cloud.published_archive({"assets": [{"name": name} for name in assets]})
        self.assertEqual(names("seforim.db.zst", NAME + ".part-001", NAME + ".part-000", NAME + ".manifest.json"),
                         [NAME + ".part-000", NAME + ".part-001"])
        self.assertEqual(names("seforim.db.zst", "patch-v1-v2.db.zst"), ["seforim.db.zst"])
        with self.assertRaises(ValueError):
            names("seforim.db.buildstate.zst")


@unittest.skipIf(shutil.which("setsid") is None or shutil.which("zstd") is None or shutil.which("jq") is None,
                 "needs setsid, jq and zstd")
class FullDbEarlyWithCloud(unittest.TestCase):
    """full_db_early.sh around it: `finish` does not wait for the cloud, and the marker does."""

    def run_it(self, stub, *modes):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            scripts = root / "scripts"
            scripts.mkdir()
            for name in ("full_db_early.sh", "db_asset_names.sh", "split_release_asset.sh", "step_metrics.py",
                         "input_cache.py"):
                shutil.copy(SCRIPTS / name, scripts / name)
            (scripts / "full_db_cloud.py").write_text("import os, signal, sys, time\n" + stub)
            (root / "build").mkdir()
            (root / "build" / "seforim.db").write_bytes(b"db" * 5000)
            (root / "previous").write_bytes(b"previous")
            env = dict(os.environ, RUNNER_TEMP=tmp, INPUT_CACHE_DIR=str(root / "cache"), GITHUB_REPOSITORY="o/r",
                       RELEASE_TAG=TAG, SOURCE_COMMIT=TARGET, FULL_DB_PREVIOUS_TAG=PREVIOUS,
                       FULL_DB_PREVIOUS_ARCHIVE="previous")
            seen = []
            for mode in (["start", NAME, "1"], *modes):
                done = subprocess.run(["bash", str(scripts / "full_db_early.sh"), *mode], cwd=root, env=env,
                                      capture_output=True, text=True, timeout=120)
                self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
                seen.append((done.stdout, (root / "full-db" / ".verified" / f"{NAME}.json").exists()))
            return seen

    def test_the_marker_waits_for_the_verdict_and_finish_does_not(self):
        for code in (0, 1):
            with self.subTest(code=code):
                _, finish, settle = self.run_it(
                    "assert open('full-db/previous.db.zst').read() == 'previous'\n"
                    f"time.sleep(8); print('verdict', sys.argv[1:]); sys.exit({code})", ["finish", "60"], ["settle", "60"])
                self.assertIn("full DB ready", finish[0])
                self.assertFalse(finish[1])
                self.assertIn("verdict ['--repo', 'o/r', 'send'", settle[0])
                self.assertTrue(settle[1])

    def test_a_cloud_that_hangs_is_stopped(self):
        stub = ("signal.signal(signal.SIGTERM, lambda *_: (print('stopped', flush=True), sys.exit(143)))\n"
                "time.sleep(600)")
        *_, settle = self.run_it(stub, ["finish", "60"], ["settle", "5"])
        self.assertIn("process group", settle[0])
        self.assertIn("stopped", settle[0])


if __name__ == "__main__":
    unittest.main()
