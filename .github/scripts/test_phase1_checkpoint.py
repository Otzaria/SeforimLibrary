"""Real tiny-file save/restore tests; mounts, releases and zstd are the only mocked boundaries."""
from contextlib import ExitStack, closing, redirect_stdout
import errno
import hashlib
import io
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import tempfile
import unittest
from unittest import mock

import phase1_checkpoint as checkpoint
import phase1_recovery as recovery

try:
    import yaml
except ImportError:
    yaml = None

HERE = Path(__file__).parent
REPO = HERE.parents[1]
WORKFLOW = REPO / checkpoint.WORKFLOW
SEED = {"tag": "v44-20261218123905", "asset": "seforim.db.buildstate.zst", "sha256": "e" * 64}
TAG = "v45-20261220154712"
SOURCE = "73d5591935" + "0" * 30
INPUTS = {
    "runner_selection": "local", "prerelease": False, "source_commit": SOURCE,
    "sefaria_tag": "2026-12-20_15-17-50630136242-1", "sefaria_release_metadata_sha256": "1" * 64,
    "sefaria_archive_sha256": "2" * 64, "otzaria_tag": "library-links-1-1-640ae774b3d8",
    "otzaria_asset_sha256": "3" * 64, "fordb_archive_sha256": "a26fad9a83e6" + "4" * 52,
    "fordb_tag": "fordb-sha256-a26fad9a83e6" + "4" * 52, "saga_run_id": "50630136242", "saga_run_attempt": "1",
    "expected_links_commit": "5" * 40, "otzaria_target_commit": "5" * 40,
    "correlation_id": "sefaria:50630136242:1:2026-12-20_15-17-50630136242-1:" + "1" * 64,
    "private_repo": "", "private_tag": "", "private_asset_sha256": "", "relink_recovery_run_id": "",
    "phase1_recovery": "", "fixed_page_editions_repo": "", "fixed_page_editions_tag": "",
    "fixed_page_editions_sha": "", "fixed_page_allow_regression": "",
}


class Phase1CheckpointTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.workspace = self.root / "workspace"
        self.build = self.workspace / "build"
        self.build.mkdir(parents=True)
        self.cache = self.root / "cache"
        self.host = self.root / "c"
        self.host.mkdir()
        for directory, head in ((self.workspace / ".git", SOURCE), (self.workspace / ".pipeline-control/.git", "a" * 40)):
            directory.mkdir(parents=True)
            (directory / "HEAD").write_text(head + "\n")
        self.jdk = self.root / "jdk"
        self.jdk.mkdir()
        (self.jdk / "release").write_text('JAVA_VERSION="25.0.1"\n')
        self.home = self.root / "home"
        (self.home / ".gradle").mkdir(parents=True)
        (self.home / ".gradle/gradle.properties").write_text("generatorHeap=13g\nlinkerHeap=12g\n")
        self.inputs = dict(INPUTS)
        self.env = {
            "GITHUB_REPOSITORY": recovery.REPOSITORY, "GITHUB_WORKSPACE": str(self.workspace),
            "GITHUB_SHA": "a" * 40, "GITHUB_RUN_ID": "50638222501", "GITHUB_RUN_ATTEMPT": "2",
            "ACRONYMIZER_TAG": "20261217.90", "ACRONYMIZER_ASSET": "acronymizer.db", "ACRONYMIZER_SHA256": "c" * 64,
            "DISCOVER_DB_VERSION": "45", "DISCOVER_SEED_TAG": SEED["tag"], "RELEASE_TAG": TAG,
            **{"ALLOCATOR_SEED_" + k.upper(): v for k, v in SEED.items()},
            "IMAGE_EMBED_MAX_FAILURES": "20", "GITHUB_OUTPUT": str(self.root / "output"),
            "GITHUB_ENV": str(self.root / "env"), "PHASE1_CHECKPOINT_DIR": str(self.cache),
            "JAVA_HOME": str(self.jdk), "HOME": str(self.home),
        }
        patches = ExitStack()
        self.addCleanup(patches.close)
        patches.enter_context(mock.patch.dict(os.environ, self.env))
        patches.enter_context(mock.patch.multiple(recovery, WORKSPACE=self.workspace, HOST_MOUNT=self.host))
        patches.enter_context(mock.patch.object(checkpoint, "control", return_value=REPO))
        patches.enter_context(mock.patch.object(checkpoint, "zstd_version", return_value="zstd v1.5.5"))
        self.set_inputs()
        self.make_build()

    def set_inputs(self, **changes):
        self.inputs.update(changes)
        os.environ["DISPATCH_INPUTS_JSON"] = json.dumps(self.inputs)

    def make_build(self, db_version=45, failed=1):
        self.clear_build()
        with closing(sqlite3.connect(self.build / "seforim.db")) as db, db:
            db.execute("CREATE TABLE schema_meta (key TEXT PRIMARY KEY NOT NULL, value TEXT NOT NULL)")
            db.executemany("INSERT INTO schema_meta VALUES (?,?)", [("db_version", str(db_version)), ("db_schema_version", "7")])
        for name in checkpoint.FILES[1:]:
            (self.build / name).write_bytes((name + "\n").encode() * 20)
        (self.build / "image-embed-report.json").write_text(json.dumps({"failed": failed, "failures": []}) + "\n")
        os.environ["SNAPSHOT_ZST_SHA256"] = hashlib.sha256((self.build / "lines_snapshot.db.zst").read_bytes()).hexdigest()
        self.built = {name: (self.build / name).read_bytes() for name in checkpoint.FILES}

    def clear_build(self):
        """The next run starts on a freshly mounted, empty tmpfs."""
        for path in self.build.iterdir():
            path.unlink()

    def mocked_system(self, **extra):
        stack = ExitStack()
        for name in ("check_releases", "check_copy_budget"):
            stack.enter_context(mock.patch.object(recovery, name, **extra.pop(name, {})))
        stack.enter_context(mock.patch.object(recovery, "available", **extra.pop("available", {"return_value": 128 * recovery.GIB})))
        stack.enter_context(mock.patch.object(checkpoint.os.path, "ismount", return_value=True))
        return stack

    def run_action(self, action, **extra):
        for name in ("output", "env"):
            (self.root / name).unlink(missing_ok=True)
        captured = io.StringIO()
        with self.mocked_system(**extra), redirect_stdout(captured):
            code = checkpoint.main([action])
        return code, captured.getvalue()

    def outputs(self, name="output"):
        path = self.root / name
        return dict(line.split("=", 1) for line in path.read_text().splitlines()) if path.exists() else {}

    def current(self):
        return self.cache / "current"

    def saved(self, **extra):
        code, out = self.run_action("save", **extra)
        self.assertEqual(code, 0, out)
        self.assertIn(f"Phase1 checkpoint saved: {TAG}", out)
        self.clear_build()

    def next_run(self):
        # A new dispatch of the same saga: new run, new control commit (the 17-18.12 and
        # 20.12 pairs changed only the workflow), new callback identity.
        os.environ.update(GITHUB_RUN_ID="50677581451", GITHUB_RUN_ATTEMPT="1", GITHUB_SHA="b" * 40)
        (self.workspace / ".pipeline-control/.git/HEAD").write_text("b" * 40 + "\n")
        self.set_inputs(saga_run_id="50700000000", saga_run_attempt="2", prerelease=True,
                        correlation_id=INPUTS["correlation_id"].replace("50630136242:1", "50700000000:2"),
                        relink_recovery_run_id="123", fixed_page_allow_regression="edition-a")

    def assert_ordinary_path(self, reason):
        code, out = self.run_action("restore")
        self.assertEqual(code, 0, out)
        self.assertIn("Phase1 checkpoint not used — ordinary path: ", out)
        self.assertIn(reason, out)
        self.assertEqual(self.outputs(), {"restored": "false"})
        self.assertFalse((self.root / "env").exists())
        self.assertEqual(list(self.build.iterdir()), [])
        return out

    def test_a_new_run_with_identical_phase1_inputs_restores_every_byte_and_adopts_the_tag(self):
        self.saved()
        self.assertEqual({p.name for p in self.current().iterdir()}, set(checkpoint.FILES) | {"READY.json"})
        ready = json.loads((self.current() / "READY.json").read_text())
        self.assertEqual(ready["release_tag"], TAG)
        self.assertEqual(ready["created_by"], {"run_id": 50638222501, "run_attempt": 2, "control_commit": "a" * 40})
        self.assertEqual({f["name"]: f["sha256"] for f in ready["files"]},
                         {n: hashlib.sha256(b).hexdigest() for n, b in self.built.items()})
        for name in ("saga_run_id", "saga_run_attempt", "correlation_id", "prerelease",
                     "relink_recovery_run_id", "phase1_recovery", "fixed_page_allow_regression"):
            self.assertNotIn(name, checkpoint.INPUTS)
        self.next_run()
        code, out = self.run_action("restore")
        self.assertEqual(code, 0, out)
        self.assertIn(f"Phase1 checkpoint adopted: {TAG} (db_version 45) from run 50638222501 attempt 2", out)
        self.assertEqual(self.outputs(), {"restored": "true", "release_tag": TAG})
        values = self.outputs("env")
        self.assertEqual(values["SNAPSHOT_ZST_SHA256"], hashlib.sha256(self.built["lines_snapshot.db.zst"]).hexdigest())
        self.assertEqual({k: values["ALLOCATOR_SEED_" + k.upper()] for k in SEED}, SEED)
        self.assertEqual({p.name: p.read_bytes() for p in self.build.iterdir()}, self.built)
        for name in checkpoint.FILES:
            self.assertNotEqual((self.build / name).stat().st_ino, (self.current() / name).stat().st_ino)
            self.assertTrue((self.build / name).stat().st_mode & 0o200, "Phase-2 writes the DB and buildstate")
        # Kept after use and after publishing: only the next save replaces it.
        self.assertTrue((self.current() / "READY.json").is_file())

    def test_every_key_component_that_differs_takes_the_ordinary_path_and_names_itself(self):
        self.saved()
        cases = [(f"inputs.{name}", {"inputs": {name: "server-2" if name == "runner_selection" else (self.inputs[name] or "x") + "-changed"}})
                 for name in checkpoint.INPUTS]
        cases += [
            ("source_commit", {"inputs": {"source_commit": "f" * 40}}),
            ("acronymizer.tag", {"env": {"ACRONYMIZER_TAG": "20261220"}}),
            ("acronymizer.asset", {"env": {"ACRONYMIZER_ASSET": "other.db"}}),
            ("acronymizer.sha256", {"env": {"ACRONYMIZER_SHA256": "d" * 64}}),
            ("db_version", {"env": {"DISCOVER_DB_VERSION": "46"}}),
            ("allocator_seed_tag", {"env": {"DISCOVER_SEED_TAG": "v44-20261219000000"}}),
            ("recipe_sha256", {"recipe": "0" * 64}),
            ("toolchain.zstd", {"zstd": "zstd v1.5.6"}),
            ("toolchain.jdk_release_sha256", {"file": (self.jdk / "release", 'JAVA_VERSION="25.0.2"\n')}),
            ("toolchain.gradle_properties_sha256", {"file": (self.home / ".gradle/gradle.properties", "linkerHeap=12g\n")}),
        ]
        for field, change in cases:
            with self.subTest(field=field), ExitStack() as stack:
                original = json.dumps(self.inputs)
                stack.callback(os.environ.__setitem__, "DISPATCH_INPUTS_JSON", original)
                stack.enter_context(mock.patch.dict(os.environ, change.get("env", {})))
                if "inputs" in change:
                    os.environ["DISPATCH_INPUTS_JSON"] = json.dumps({**self.inputs, **change["inputs"]})
                if "recipe" in change:
                    stack.enter_context(mock.patch.object(checkpoint, "recipe", return_value=change["recipe"]))
                if "zstd" in change:
                    stack.enter_context(mock.patch.object(checkpoint, "zstd_version", return_value=change["zstd"]))
                if "file" in change:
                    path, text = change["file"]
                    stack.callback(path.write_bytes, path.read_bytes())
                    path.write_text(text)
                out = self.assert_ordinary_path("key differs from run 50638222501 attempt 2's: ")
                self.assertEqual(out.split("'s: ", 1)[1].splitlines()[0], field)
        self.assertTrue((self.current() / "READY.json").is_file(), "a mismatch never deletes; the next save replaces")

    def test_a_changed_missing_or_extra_byte_is_never_adopted_and_build_stays_empty(self):
        def flip(path):
            data = bytearray(path.read_bytes())
            data[len(data) // 2] ^= 1
            path.write_bytes(bytes(data))
        damages = (
            ("flip", lambda c: flip(c / "linker_sidecar.tsv"), "backup SHA256 differs: linker_sidecar.tsv"),
            ("flip-db", lambda c: flip(c / "seforim.db"), "backup SHA256 differs: seforim.db"),
            ("truncate", lambda c: (c / "seforim.db.buildstate").write_bytes(b"short"), "wrong-sized: seforim.db.buildstate"),
            ("delete", lambda c: (c / "lines_snapshot.db.zst").unlink(), "partial or unexpected files"),
            ("extra", lambda c: (c / "seforim.db-wal").write_bytes(b"x"), "partial or unexpected files"),
            ("symlink", lambda c: ((c / "linker_sidecar.tsv").unlink(), (c / "linker_sidecar.tsv").symlink_to(self.root / "c")),
             "symlinked or wrong-sized: linker_sidecar.tsv"),
            ("torn READY", lambda c: (c / "READY.json").write_text('{"format": "otzaria-phase1-checkpoint-v1"'), "JSONDecodeError"),
            ("unsealed READY", lambda c: (c / "READY.json").write_text(json.dumps({"format": "otzaria-phase1-checkpoint-v1"})),
             "not a sealed Phase1 checkpoint"),
        )
        for label, damage, reason in damages:
            with self.subTest(damage=label):
                self.make_build()
                self.saved()
                for path in self.current().iterdir():
                    path.chmod(0o600)
                damage(self.current())
                self.assert_ordinary_path(reason)

    def test_a_readback_mismatch_or_failed_publication_leaves_build_empty(self):
        original_link = os.link
        calls = []
        def link(*args, **kwargs):
            calls.append(args[0])
            if len(calls) == 3:
                raise OSError(errno.EIO, "synthetic link failure")
            return original_link(*args, **kwargs)
        for label, patch, reason in (
            ("readback", mock.patch.object(recovery, "hash_file", return_value=("0" * 64, None)), "restored SHA256 differs"),
            ("link", mock.patch.object(checkpoint.os, "link", side_effect=link), "OSError"),
        ):
            with self.subTest(failure=label):
                self.make_build()
                self.saved()
                with patch:
                    self.assert_ordinary_path(reason)

    def test_a_build_dir_that_cannot_be_emptied_again_stops_the_job(self):
        self.saved()
        with mock.patch.object(recovery, "hash_file", return_value=("0" * 64, None)), \
             mock.patch.object(checkpoint.shutil, "rmtree"):
            code, out = self.run_action("restore")
        self.assertEqual(code, 1)
        self.assertIn("::error::Phase1 checkpoint: build/ still holds a refused restore: " + checkpoint.STAGE, out)

    def test_an_interrupted_cleanup_stops_instead_of_running_generate(self):
        self.saved()
        with mock.patch.object(recovery, "hash_file", return_value=("0" * 64, None)), \
             mock.patch.object(checkpoint.shutil, "rmtree", side_effect=recovery.Refused("interrupted cleanup")):
            code, out = self.run_action("restore")
        self.assertEqual((code, self.outputs()), (1, {}), out)
        self.assertIn("cannot clean build/ after a refused restore (Refused)", out)
        self.assertTrue((self.build / checkpoint.STAGE).is_dir())

    def test_an_existing_build_file_is_never_overwritten(self):
        self.saved()
        (self.build / "seforim.db").write_bytes(b"existing")
        code, out = self.run_action("restore")
        self.assertEqual((code, self.outputs()), (1, {}), out)
        self.assertIn("::error::Phase1 checkpoint: build/ is not empty", out)
        self.assertEqual([p.name for p in self.build.iterdir()], ["seforim.db"])
        self.assertEqual((self.build / "seforim.db").read_bytes(), b"existing")

    def test_a_cache_miss_never_starts_generate_with_existing_build_files(self):
        for case in ("missing", "different-key"):
            with self.subTest(case=case):
                self.make_build()
                if case == "different-key":
                    self.saved()
                    self.set_inputs(sefaria_tag="different-tag")
                    self.make_build()
                code, out = self.run_action("restore")
                self.assertEqual((code, self.outputs()), (1, {}), out)
                self.assertIn("::error::Phase1 checkpoint: build/ is not empty", out)
                self.assertFalse((self.root / "env").exists())
                self.assertEqual({p.name: p.read_bytes() for p in self.build.iterdir()}, self.built)

    def test_a_missing_or_symlinked_build_target_stops_the_job(self):
        self.saved()
        self.build.rmdir()
        for symlinked in (False, True):
            with self.subTest(symlinked=symlinked):
                if symlinked:
                    self.build.symlink_to(self.host, target_is_directory=True)
                code, out = self.run_action("restore")
                self.assertEqual((code, self.outputs()), (1, {}), out)
                self.assertIn("cannot verify an empty build/", out)
                self.assertFalse((self.root / "env").exists())
        self.assertEqual(list(self.host.iterdir()), [])

    def test_a_newer_release_a_replaced_seed_or_a_tight_tmpfs_takes_the_ordinary_path(self):
        self.saved()
        for name, reason in (("check_releases", "Phase1 DB version is no longer the unique next release"),
                             ("check_releases", "allocator seed asset changed"),
                             ("check_copy_budget", "tmpfs cannot hold Phase1 and the Phase2 pair-publication reserve")):
            with self.subTest(reason=reason):
                for result in ("output", "env"):
                    (self.root / result).unlink(missing_ok=True)
                captured = io.StringIO()
                with self.mocked_system(**{name: {"side_effect": recovery.Refused(reason)}}), redirect_stdout(captured):
                    self.assertEqual(checkpoint.main(["restore"]), 0)
                self.assertIn("ordinary path: " + reason, captured.getvalue())
                self.assertEqual(self.outputs(), {"restored": "false"})
                self.assertEqual(list(self.build.iterdir()), [])

    def test_the_image_gate_is_rechecked_on_restore(self):
        self.make_build(failed=21)
        self.saved()
        self.assert_ordinary_path("restored Phase1 exceeds the image failure gate")

    def test_the_wrong_workspace_checkout_is_refused(self):
        self.saved()
        (self.workspace / ".git/HEAD").write_text("f" * 40 + "\n")
        self.assert_ordinary_path("payload or control checkout differs")

    def test_no_room_on_either_volume_is_a_warning_and_nothing_is_kept(self):
        self.saved()
        self.make_build()
        for volume, reason in ((self.host, "Windows C: has 40.0 GiB free"), (None, "guest disk has 20.0 GiB free")):
            with self.subTest(volume=reason):
                def free(path, volume=volume):
                    if volume is None:
                        return 20 * recovery.GIB if Path(path) == self.cache else 128 * recovery.GIB
                    return 40 * recovery.GIB if Path(path) == volume else 128 * recovery.GIB
                code, out = self.run_action("save", available={"side_effect": free})
                self.assertEqual(code, 0)
                self.assertIn("::warning::Phase1 checkpoint not saved: " + reason, out)
                # The previous checkpoint was built from other inputs or refused: it goes first.
                self.assertEqual(sorted(p.name for p in self.cache.iterdir()), [".lock"])
                self.assertEqual({p.name: p.read_bytes() for p in self.build.iterdir()}, self.built)

    def test_an_interrupted_save_is_never_adoptable_and_is_cleared_by_the_next(self):
        def partial(handle, data, deadline):
            os.write(handle, data[:3])
            raise OSError(errno.ENOSPC, "synthetic disk full")
        with mock.patch.object(recovery, "write_all", side_effect=partial):
            code, out = self.run_action("save")
        self.assertEqual(code, 0)
        self.assertIn("::warning::Phase1 checkpoint not saved: OSError", out)
        self.assertEqual(sorted(p.name for p in self.cache.iterdir()), [".lock"])
        # A save killed outright leaves only its staging directory behind.
        killed = self.cache / ".incomplete-1-1"
        killed.mkdir()
        for name in checkpoint.FILES:
            shutil.copyfile(self.build / name, killed / name)
        self.clear_build()
        self.assert_ordinary_path("no Phase1 checkpoint on this runner")
        self.make_build()
        self.saved()
        self.assertEqual(sorted(p.name for p in self.cache.iterdir()), [".lock", "current"])

    def test_only_one_checkpoint_is_ever_kept_and_the_newest_replaces_it(self):
        self.saved()
        self.make_build()
        self.set_inputs(sefaria_tag="2026-12-27_00-00-1-1")
        self.saved()
        self.assertEqual(sorted(p.name for p in self.cache.iterdir()), [".lock", "current"])
        ready = json.loads((self.current() / "READY.json").read_text())
        self.assertEqual(ready["key"]["inputs"]["sefaria_tag"], "2026-12-27_00-00-1-1")

    def test_a_save_refuses_state_that_does_not_describe_these_bytes(self):
        for label, change, reason in (
            ("snapshot", {"SNAPSHOT_ZST_SHA256": "0" * 64}, "is not the snapshot the Dump recorded"),
            ("seed", {"ALLOCATOR_SEED_TAG": "v43-20261211000000"}, "is not the discovered seed release"),
            ("tag", {"RELEASE_TAG": "v46-20261220154712"}, "does not carry db_version"),
            ("db", {"DISCOVER_DB_VERSION": "46", "RELEASE_TAG": "v46-20261220154712"},
             "does not carry the discovered db_version"),
        ):
            with self.subTest(label=label), mock.patch.dict(os.environ, change):
                code, out = self.run_action("save")
                self.assertEqual(code, 0)
                self.assertIn("::warning::Phase1 checkpoint not saved: ", out)
                self.assertIn(reason, out)
                self.assertFalse(self.current().exists())


METRICS = ".github/scripts/step_metrics.py"


class RecipeTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.control = Path(self.temp.name)
        text = WORKFLOW.read_text(encoding="utf-8")
        (self.control / checkpoint.WORKFLOW).parent.mkdir(parents=True)
        (self.control / checkpoint.WORKFLOW).write_text(text, encoding="utf-8")
        for path in set(re.findall(r"\.pipeline-control/([A-Za-z0-9_./-]+)", text)) | {".github/scripts/release_checkpoint.py"}:
            if (REPO / path).is_file():
                (self.control / path).parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(REPO / path, self.control / path)
        self.base = checkpoint.recipe(self.control)

    def edited(self, old, new, path=checkpoint.WORKFLOW):
        target = self.control / path
        text = target.read_text(encoding="utf-8")
        self.assertEqual(text.count(old), 1, old)
        target.write_text(text.replace(old, new), encoding="utf-8")
        try:
            return checkpoint.recipe(self.control)
        finally:
            target.write_text(text, encoding="utf-8")

    def test_the_real_workflow_has_a_stable_recipe(self):
        self.assertRegex(self.base, r"^[0-9a-f]{64}$")
        self.assertEqual(checkpoint.recipe(REPO), self.base)

    def test_commands_and_scripts_of_phase1_steps_change_it_comments_and_later_steps_do_not(self):
        same = (
            ("          # -PlinkerSidecar makes the Sefaria import", "          # -PlinkerSidecar now makes the Sefaria import"),
            ("          rm -rf prefetch\n", "          rm -rf ./prefetch\n"),
            ("      - name: Overlay QA validators from the workflow revision\n",
             "      - name: Overlay QA validators from the workflow revision (edited)\n"),
        )
        for old, new in same:
            with self.subTest(same=new):
                self.assertEqual(self.edited(old, new), self.base)
        changed = (
            ("            -PinMemoryDb=false \\\n", "            -PinMemoryDb=true \\\n"),
            ("zstd -T\"$(zstd_workers)\" -12 -f -o build/lines_snapshot.db.zst", "zstd -T\"$(zstd_workers)\" -19 -f -o build/lines_snapshot.db.zst"),
            ("          generatorHeap=13g\n", "          generatorHeap=14g\n"),
            ("unzstd -f \"$SEED_ZST\" -o build/seforim.db.buildstate", "unzstd -f \"$SEED_ZST\" -o build/seforim.db.buildstate.x"),
        )
        for old, new in changed:
            with self.subTest(changed=new):
                self.assertNotEqual(self.edited(old, new), self.base)
        script = Path(".github/scripts/merge_private_books.py")
        text = (self.control / script).read_text(encoding="utf-8")
        self.assertNotEqual(self.edited(text, text + "\n# changed\n", script), self.base)
        unused = Path(".github/scripts/release_checkpoint.py")
        text = (self.control / unused).read_text(encoding="utf-8")
        self.assertEqual(self.edited(text, text + "\n# changed\n", unused), self.base)

    def test_the_measurement_wrapper_does_not_change_it_and_every_other_phase1_script_does(self):
        text = WORKFLOW.read_text(encoding="utf-8")
        begin = text.index(f"      - name: {checkpoint.RECIPE_FIRST}\n")
        end = text.index("      - name: Save the automatic Phase1 checkpoint (durable)\n", begin)
        self.assertIn(METRICS + " run --name generate-db", text[begin:end])

        def appended(script):
            before = (self.control / script).read_text(encoding="utf-8")
            return self.edited(before, before + "\n# changed\n", script)

        self.assertEqual(appended(METRICS), self.base,
                         "an edit to the measurement wrapper costs a whole Phase1 rebuild")
        # The commands it wraps, and that it wraps them, stay part of the recipe.
        self.assertNotEqual(self.edited("step_metrics.py run --name generate-db --jvm", "step_metrics.py run --name generate-db"),
                            self.base)
        # input_cache.py hands out archives this job does not hash again on a hit, so it counts.
        for script in ("input_cache.py", "validate-sefaria-release-metadata.py", "validate_otzaria_provenance.py",
                       "merge_private_books.py", "zstd_workers.sh", "select_gradle_toolchain.sh",
                       "install-db-workflow-deps.sh"):
            with self.subTest(changed=script):
                self.assertNotEqual(appended(".github/scripts/" + script), self.base)
        (self.control / METRICS).unlink()
        with self.assertRaisesRegex(recovery.Refused, "recipe file is missing: " + re.escape(METRICS)):
            checkpoint.recipe(self.control)

    def test_excluded_steps_exist_inside_the_range_and_a_lost_boundary_refuses(self):
        names = re.findall(r"^      - name: (.+)$", WORKFLOW.read_text(encoding="utf-8"), re.M)
        first, last = names.index(checkpoint.RECIPE_FIRST), names.index(checkpoint.RECIPE_LAST)
        self.assertLessEqual(checkpoint.NOT_RECIPE, set(names[first:last + 1]))
        for required in ("Verify pinned lineage and extract exact inputs", "Merge private books",
                         "Seed allocator from offset-1 release", "Generate Seforim Database"):
            self.assertIn(required, names[first:last + 1])
            self.assertNotIn(required, checkpoint.NOT_RECIPE)
        with self.assertRaisesRegex(recovery.Refused, "recipe steps not found"):
            self.edited("      - name: Dump lines snapshot for the linker\n", "      - name: Dump lines\n")
        script = self.control / ".github/scripts/zstd_workers.sh"
        script.unlink()
        with self.assertRaisesRegex(recovery.Refused, "recipe file is missing: .github/scripts/zstd_workers.sh"):
            checkpoint.recipe(self.control)


@unittest.skipIf(yaml is None, "PyYAML unavailable")
class Phase1CheckpointWorkflowTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
        cls.list = cls.workflow["jobs"]["build-and-release"]["steps"]
        cls.steps = {step.get("name"): step for step in cls.list}
        cls.names = [step.get("name") for step in cls.list]

    def test_restore_runs_after_discovery_and_before_the_tag_is_computed(self):
        step = self.steps["Restore the automatic Phase1 checkpoint"]
        self.assertEqual(step["id"], "phase1_checkpoint")
        self.assertEqual(step["run"], "python3 .pipeline-control/.github/scripts/phase1_checkpoint.py restore")
        for condition in ("inputs.runner_selection == 'local'", "inputs.phase1_recovery == ''",
                          "steps.resume.outputs.resume != 'true'", "steps.discover.outputs.has_prev == 'true'"):
            self.assertIn(condition, step["if"])
        # A refused restore that cannot empty build/ must stop the job, not let Generate run on it.
        self.assertNotIn("continue-on-error", step)
        for name in ("DISPATCH_INPUTS_JSON", "DISCOVER_DB_VERSION", "DISCOVER_SEED_TAG"):
            self.assertIn(name, step["env"])
        position = self.names.index("Restore the automatic Phase1 checkpoint")
        for earlier in ("Mount RAM-backed build dir (tmpfs)", "Bridle daemon heaps + generator forks for the 16 GB runner",
                        "Verify durable Java 25 toolchain", "Install DB workflow dependencies",
                        "Merge private books", "Auto-discover prior releases"):
            self.assertLess(self.names.index(earlier), position, earlier)
        self.assertEqual(self.names[position + 1], "Compute release tag (v<dbVersion>-<timestamp>)")
        tag = self.steps["Compute release tag (v<dbVersion>-<timestamp>)"]
        self.assertEqual(tag["env"]["PHASE1_TAG"], "${{ steps.phase1_checkpoint.outputs.release_tag }}")
        self.assertLess(tag["run"].index('TAG="$RESUMED_TAG"'), tag["run"].index('TAG="$PHASE1_TAG"'))

    def test_an_adopted_checkpoint_skips_exactly_reseeding_generate_and_dump(self):
        for name in ("Seed allocator from offset-1 release", "Generate Seforim Database", "Dump lines snapshot for the linker"):
            self.assertIn("steps.phase1_checkpoint.outputs.restored != 'true'", self.steps[name]["if"], name)
            self.assertIn("inputs.phase1_recovery == ''", self.steps[name]["if"], name)
        acronym = self.steps["Restore exact acronymizer for Phase1 QA"]["if"]
        self.assertIn("steps.phase1_checkpoint.outputs.restored == 'true'", acronym)
        self.assertIn("inputs.phase1_recovery != ''", acronym)
        for name, step in self.steps.items():
            if name and any(token in name for token in ("immutable snapshot", "Run LinkerToOtzaria", "Apply LINKER",
                                                        "QA —", "Stage release", "Seal the staged", "Prefetch")):
                self.assertNotIn("phase1_checkpoint", step.get("if", ""), name)

    def test_save_follows_the_dump_and_can_never_fail_the_build(self):
        position = self.names.index("Save the automatic Phase1 checkpoint (durable)")
        self.assertEqual(self.names[position - 1], "Dump lines snapshot for the linker")
        # Saved first, so that a QA failure costs a fixed validator no rebuild.
        self.assertEqual(self.names[position + 1], "Overlay QA validators from the workflow revision")
        self.assertLess(position, self.names.index("Publish immutable snapshot release for the relink run"))
        step = self.list[position]
        self.assertIs(step["continue-on-error"], True)
        self.assertEqual(step["run"], "python3 .pipeline-control/.github/scripts/phase1_checkpoint.py save")
        for condition in ("inputs.runner_selection == 'local'", "inputs.phase1_recovery == ''",
                          "steps.resume.outputs.resume != 'true'", "steps.phase1_checkpoint.outputs.restored != 'true'"):
            self.assertIn(condition, step["if"])
        self.assertEqual(step["env"]["RELEASE_TAG"], "${{ steps.release_meta.outputs.release_tag }}")

    def test_the_checkpoint_outlives_publishing_and_the_recipe_is_checked_out(self):
        for step in self.list:
            self.assertNotIn("phase1_checkpoint.py drop", step.get("run", ""), step.get("name"))
        with redirect_stdout(io.StringIO()), self.assertRaises(SystemExit):
            checkpoint.main(["drop"])
        control = next(s for s in self.list if s.get("name") == "Checkout immutable pipeline control scripts")
        self.assertIn(".github/workflows/manual-generate-release.yml", control["with"]["sparse-checkout"].split())

    def test_suite_runs_in_hosted_ci_and_reconcile(self):
        reconcile = next(s for s in self.workflow["jobs"]["reconcile"]["steps"]
                         if s.get("name") == "Validate local orchestration boundary contracts")
        self.assertIn("test_phase1_checkpoint \\", reconcile["run"])
        self.assertIn("test_phase1_checkpoint \\", (REPO / ".github/workflows/ci.yml").read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
