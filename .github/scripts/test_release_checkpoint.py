import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

HERE = Path(__file__).parent
CHECKPOINT = HERE / "release_checkpoint.py"
DESCRIPTORS = HERE / "release_descriptors.py"
WORKFLOW = HERE.parent / "workflows" / "manual-generate-release.yml"
TAG = "v42-20261203101010"
SEED = b"seed buildstate bytes"

GH_STUB = """#!{python}
import json, os, sys
if sys.argv[1:3] != ["api", "--paginate"]:
    sys.stderr.write("stub gh: unexpected %r\\n" % sys.argv[1:])
    raise SystemExit(90)
print(open(os.environ["STUB_RELEASES"]).read())
"""


class ReleaseCheckpointTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.work = self.tmp / "workspace"
        self.work.mkdir()
        bin_dir = self.tmp / "bin"
        bin_dir.mkdir()
        (bin_dir / "gh").write_text(GH_STUB.format(python=sys.executable), encoding="utf-8")
        (bin_dir / "gh").chmod(0o755)
        self.releases = self.tmp / "releases.json"
        self.set_releases()
        self.env = {
            **os.environ, "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
            "RELEASE_CHECKPOINT_DIR": str(self.tmp / "checkpoints"), "STUB_RELEASES": str(self.releases),
            "GITHUB_REPOSITORY": "Otzaria/SeforimLibrary", "GITHUB_RUN_ID": "777", "GITHUB_RUN_ATTEMPT": "1",
            "SOURCE_COMMIT": "a" * 40, "CONTROL_COMMIT": "b" * 40,
            "DISPATCH_INPUTS_JSON": json.dumps({"source_commit": "a" * 40, "sefaria_tag": "s1", "prerelease": False}),
            "ACRONYMIZER_TAG": "20261203", "ACRONYMIZER_ASSET": "acronymizer.db", "ACRONYMIZER_SHA256": "c" * 64,
            "ALLOCATOR_SEED_TAG": "v41-20261126162443", "ALLOCATOR_SEED_ASSET": "seforim.db.buildstate.zst",
            "ALLOCATOR_SEED_SHA256": hashlib.sha256(SEED).hexdigest(),
            "GITHUB_OUTPUT": str(self.tmp / "output"),
        }

    def set_releases(self, extra=(), seed_digest=None):
        v41 = {"tag_name": "v41-20261126162443", "draft": False, "assets": [
            {"name": "seforim.db.buildstate.zst", "digest": seed_digest or "sha256:" + hashlib.sha256(SEED).hexdigest()}]}
        self.releases.write_text(json.dumps([v41, {"tag_name": "v40-20261123094345", "draft": False, "assets": []},
                                             *extra]))

    def cli(self, script, *args, **env):
        return subprocess.run([sys.executable, str(script), *map(str, args)], cwd=self.work,
                              env={**self.env, **env}, capture_output=True, text=True)

    def build_attempt(self):
        """What the Stage step and the seal step do in the attempt that fails at publish."""
        stage = self.work / "release-staging"
        stage.mkdir()
        for name, data in (("seforim-schema7.db.zst.part-000", b"db" * 3000),
                           ("seforim-schema7.db.zst.manifest.json", b"{}"),
                           ("seforim.db.buildstate.zst", b"state" * 400),
                           ("patch-v41-v42.db.zst", b"patch" * 200)):
            (stage / name).write_bytes(data)
        self.assertEqual(self.cli(CHECKPOINT, "prepare", "release-staging").returncode, 0)
        self.assertEqual(self.cli(DESCRIPTORS, "freeze", "release-staging", "release-staging.descriptors.json").returncode, 0)
        (stage / "build_provenance.json").write_bytes(b'{"provenance":1}\n')
        self.assertEqual(self.cli(CHECKPOINT, "prepare", "release-staging").returncode, 0)
        for args in (("add", "release-staging", "release-staging.descriptors.json", "build_provenance.json"),
                     ("check", "release-staging", "release-staging.descriptors.json")):
            done = self.cli(DESCRIPTORS, *args)
            self.assertEqual(done.returncode, 0, done.stderr)
        sealed = self.cli(CHECKPOINT, "seal", "release-staging", "release-staging.descriptors.json",
                          "--tag", TAG, "--db-version", "42")
        self.assertEqual(sealed.returncode, 0, sealed.stdout + sealed.stderr)
        expected = {p.name: p.read_bytes() for p in stage.iterdir()}
        # The failed attempt's cleanup wipes the run-scoped workspace.
        for path in stage.iterdir():
            path.unlink()
        stage.rmdir()
        (self.work / "release-staging.descriptors.json").unlink()
        return expected

    def resume(self, **env):
        (self.tmp / "output").write_text("")
        done = self.cli(CHECKPOINT, "resume", "release-staging", "release-staging.descriptors.json",
                        GITHUB_RUN_ATTEMPT="2", **env)
        outputs = dict(line.split("=", 1) for line in (self.tmp / "output").read_text().splitlines())
        return done, outputs

    def run_dir(self):
        return self.tmp / "checkpoints" / "run-777"

    def assert_full_path(self, reason, **env):
        done, outputs = self.resume(**env)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertEqual(outputs, {"resume": "false"})
        self.assertIn("checkpoint not used — full path: " + reason, done.stdout)
        self.assertFalse((self.work / "release-staging").exists())
        self.assertFalse((self.work / "release-staging.descriptors.json").exists())
        return done

    def test_a_retry_resumes_at_publish_from_verified_bytes_only(self):
        expected = self.build_attempt()
        # Leftovers in the workspace are never adopted.
        (self.work / "release-staging").mkdir()
        (self.work / "release-staging" / "stale.bin").write_bytes(b"old")
        done, outputs = self.resume()
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertEqual(outputs, {"resume": "true", "release_tag": TAG, "db_version": "42"})
        self.assertIn("discarded what the workspace still held", done.stdout)
        stage = self.work / "release-staging"
        self.assertEqual({p.name: p.read_bytes() for p in stage.iterdir()}, expected)
        # Fresh descriptors that the publish step's own check accepts.
        check = self.cli(DESCRIPTORS, "check", "release-staging", "release-staging.descriptors.json")
        self.assertEqual(check.returncode, 0, check.stderr)
        self.assertEqual(self.cli(CHECKPOINT, "drop").returncode, 0)
        self.assertFalse(self.run_dir().exists())

    def test_each_bound_field_mismatch_takes_the_full_path(self):
        cases = (
            ("source_commit", {"SOURCE_COMMIT": "d" * 40}),
            ("control_commit", {"CONTROL_COMMIT": "e" * 40}),
            ("inputs", {"DISPATCH_INPUTS_JSON": json.dumps({"source_commit": "a" * 40, "sefaria_tag": "s2",
                                                            "prerelease": False})}),
            ("acronymizer", {"ACRONYMIZER_SHA256": "f" * 64}),
        )
        for field, env in cases:
            with self.subTest(field=field):
                self.build_attempt()
                self.assert_full_path(f"bound field {field} differs from this attempt", **env)
                self.assertFalse(self.run_dir().exists())
        self.build_attempt()
        self.assert_full_path("no sealed checkpoint for run 778", GITHUB_RUN_ID="778")

    def test_a_competing_release_or_a_replaced_seed_replans(self):
        self.build_attempt()
        self.set_releases(extra=[{"tag_name": "v42-20261203222222", "draft": False, "assets": []}])
        self.assert_full_path("db_version 42 is no longer next (newest published is v42)")
        self.set_releases(seed_digest="sha256:" + "0" * 64)
        self.build_attempt()
        self.assert_full_path("the seed asset v41-20261126162443/seforim.db.buildstate.zst no longer has the recorded digest")
        # A draft of another run with the same version does not take it.
        self.set_releases(extra=[{"tag_name": "v42-20261203222222", "draft": True, "assets": []}])
        self.build_attempt()
        done, outputs = self.resume()
        self.assertEqual(outputs["resume"], "true", done.stdout)

    def test_a_tag_already_published_fails_closed(self):
        self.build_attempt()
        self.set_releases(extra=[{"tag_name": TAG, "draft": False, "assets": []}])
        done, _ = self.resume()
        self.assertEqual(done.returncode, 1)
        self.assertIn(f"::error::release {TAG} is already published by an earlier attempt", done.stdout)

    def test_corruption_and_eviction_are_never_adopted(self):
        for damage, reason in (
            ("rewrite", "patch-v41-v42.db.zst no longer hashes to its frozen descriptor"),
            ("truncate", "patch-v41-v42.db.zst no longer hashes to its frozen descriptor"),
            ("delete", "checkpoint file set differs from its descriptors"),
            ("evict", "no sealed checkpoint for run 777"),
        ):
            with self.subTest(damage=damage):
                self.build_attempt()
                victim = self.run_dir() / "assets" / "patch-v41-v42.db.zst"
                if damage == "evict":
                    shutil.rmtree(self.run_dir())
                elif damage == "delete":
                    victim.unlink()
                else:
                    data = victim.read_bytes()
                    victim.unlink()  # the entry is read-only; replace it as a writer would
                    victim.write_bytes(b"x" * len(data) if damage == "rewrite" else data[:10])
                self.assert_full_path(reason)

    def test_an_interrupted_checkpoint_write_is_never_adopted(self):
        # Crash after prepare, before seal: only the pending directory exists.
        stage = self.work / "release-staging"
        stage.mkdir()
        (stage / "seforim.db.buildstate.zst").write_bytes(b"state")
        self.assertEqual(self.cli(CHECKPOINT, "prepare", "release-staging", GITHUB_RUN_ATTEMPT="3").returncode, 0)
        shutil.rmtree(stage)
        self.assert_full_path("no sealed checkpoint for run 777")
        self.assertTrue((self.tmp / "checkpoints" / ".tmp-run-777-3").is_dir())
        # A run directory without its metadata (or with a torn one) is partial.
        for torn in (None, b'{"format": "otzaria-release-checkpoint-v1", "identity": {'):
            with self.subTest(torn=torn):
                self.build_attempt()
                meta = self.run_dir() / "checkpoint.json"
                if torn is None:
                    meta.unlink()
                else:
                    meta.write_bytes(torn)
                self.assert_full_path("checkpoint metadata is unreadable or partial")

    def test_a_resumed_publish_never_adopts_a_foreign_or_full_draft(self):
        # The resumed publish step still goes through release_draft.sh: only this
        # build's exact draft carrying nothing but early assets is adopted.
        draft = {"id": 9, "tag_name": TAG, "name": TAG, "target_commitish": "a" * 40, "draft": True}
        for assets, target, state in (([], "a" * 40, "exact-draft"),
                                      (["seforim.db.buildstate.zst"], "a" * 40, "exact-draft"),
                                      (["build_provenance.json"], "a" * 40, "conflict"),
                                      ([], "f" * 40, "conflict")):
            with self.subTest(assets=assets, target=target):
                self.releases.write_text(json.dumps([dict(draft, target_commitish=target,
                                                          assets=[{"name": n} for n in assets])]))
                script = f'source "{HERE / "release_draft.sh"}"\nrelease_state\n'
                done = subprocess.run(["bash", "-c", script], cwd=self.work, capture_output=True, text=True,
                                      env={**self.env, "RELEASE_TAG": TAG, "RUNNER_TEMP": str(self.tmp)})
                self.assertEqual(done.stdout.strip(), state, done.stderr)

    def test_sealing_refuses_a_stage_changed_after_the_freeze(self):
        stage = self.work / "release-staging"
        stage.mkdir()
        (stage / "a.bin").write_bytes(b"a")
        self.assertEqual(self.cli(CHECKPOINT, "prepare", "release-staging").returncode, 0)
        self.assertEqual(self.cli(DESCRIPTORS, "freeze", "release-staging", "d.json").returncode, 0)
        (stage / "b.bin").write_bytes(b"b")
        sealed = self.cli(CHECKPOINT, "seal", "release-staging", "d.json", "--tag", TAG, "--db-version", "42")
        self.assertNotEqual(sealed.returncode, 0)
        self.assertFalse(self.run_dir().exists())

    def test_the_job_gates_every_rebuild_step_on_the_resume_decision(self):
        import yaml  # noqa: PLC0415 - PyYAML ships on the runners
        steps = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))["jobs"]["build-and-release"]["steps"]
        names = [step["name"] for step in steps]
        resume = names.index("Resume from the staged-assets checkpoint")
        self.assertLess(names.index("Preflight release write credentials"), resume)
        first, stage = names.index("Mount RAM-backed build dir (tmpfs)"), names.index("Stage release assets")
        self.assertLess(resume, first)
        kept = {"Compute release tag (v<dbVersion>-<timestamp>)", "Install DB workflow dependencies"}
        for step in steps[first:stage + 2]:
            if step["name"] in kept:
                continue
            self.assertIn("steps.resume.outputs.resume != 'true'", step.get("if", ""), step["name"])
        self.assertEqual(names[stage + 1], "Seal the staged-assets checkpoint (durable)")
        self.assertEqual(names[stage + 2], "Create draft, verify every uploaded asset, then publish")
        for step in steps[stage + 2:names.index("Drop the staged-assets checkpoint after publishing") + 1]:
            self.assertNotIn("resume", step.get("if", ""), step["name"])
        tag = steps[names.index("Compute release tag (v<dbVersion>-<timestamp>)")]
        self.assertIn('TAG="$RESUMED_TAG"', tag["run"])
        stage_run = steps[stage]["run"]
        prepare = "release_checkpoint.py prepare \"$STAGE\" || echo \"::warning::"
        self.assertEqual(stage_run.count(prepare), 2)
        self.assertLess(stage_run.index(prepare), stage_run.index("release_descriptors.py freeze"))
        self.assertLess(stage_run.rindex(prepare), stage_run.index("release_descriptors.py add"))
        self.assertIn("|| echo \"::warning::staged-assets checkpoint not sealed", steps[stage + 1]["run"])
        for step in (steps[resume], steps[stage + 1]):
            for key in ("SOURCE_COMMIT", "CONTROL_COMMIT", "DISPATCH_INPUTS_JSON"):
                self.assertIn(key, step["env"])
        self.assertEqual(steps[stage + 1]["env"]["CONTROL_COMMIT"], "${{ github.sha }}")


if __name__ == "__main__":
    unittest.main()
