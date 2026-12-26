"""Real shell receipt reuse across validation policy changes, without models."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import build_pin_identity

HERE = Path(__file__).resolve().parent


class PinIdentity(unittest.TestCase):
    def test_real_pin_file_ignores_only_literal_validation_settings(self):
        original = (HERE / "pins.env").read_bytes()
        changed = original.replace(b"=2000", b"=4000").replace(b"=0.97,0.97", b"=0.98,0.98")
        self.assertNotEqual(original, changed)
        self.assertEqual(build_pin_identity.build_identity(original), build_pin_identity.build_identity(changed))
        self.assertNotEqual(build_pin_identity.build_identity(original),
                            build_pin_identity.build_identity(original.replace(b"CPU_THREADS=2", b"CPU_THREADS=3")))

    def test_computed_or_indirect_pin_falls_back_to_full_content_hash(self):
        examples = [b'G6_FLOORS="$(computed)"\n', b'G6_QUERIES=$QUERY_COUNT\n',
                    b'G6_QUERIES=2000\nOTHER="$G6_QUERIES"\n',
                    b'G6_QUERIES=2000\nG6="$G6_QUERIES"\n',
                    b'G6_QUERIES=2000\neval "OTHER=value"\n',
                    b'G6_QUERIES=2000\n. more-pins.env\n']
        for content in examples:
            with self.subTest(content=content):
                self.assertEqual(build_pin_identity.build_identity(content), hashlib.sha256(content).hexdigest())


@unittest.skipUnless(shutil.which("bash"), "bash required")
class StageContexts(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.source = self.root / "source"
        self.source.mkdir()
        self.state = self.root / "state"
        self.work = self.state / "work/tag"
        self.family = self.work / "family"
        self.family.mkdir(parents=True)
        self.pins = self.source / "pins.env"
        self.pins.write_text('G6_FLOORS="family=0.97,0.97"\nG6_QUERIES="family=2000"\nCPU_THREADS=2\n')
        for name in ("pipeline_state.py", "build_pin_identity.py"):
            shutil.copyfile(HERE / name, self.source / name)
        (self.family / "model.json").write_text('{"model":"fixture"}')
        (self.work / "input-identity.json").write_text('{"input":"fixture"}')
        (self.work / "input").write_text("source content")
        (self.work / "output").write_text("verified output")
        driver = (HERE / "build_library_vectors.sh").read_text()
        run_context = driver[driver.index('mkdir -p "$JOURNAL"'):driver.index('# The released application\'s semantic identity')]
        family_start = driver.index('  local CONTEXT=$FW/context.json')
        family_context = driver[family_start:driver.index('  PREV=""; PV="";', family_start)]
        family_context = family_context.replace("  local CONTEXT=", "  CONTEXT=", 1)
        self.shell = r'''
set -euo pipefail
HERE=$FIXTURE_SOURCE
STATE=$FIXTURE_STATE
WORK=$STATE/work/tag
TAG=v42-20261206004418
REPO=fixture/repository
SIDECAR_REV=sidecar
PLUGIN_REV=plugin
CLI=$STATE/bin/cli
EXPORT=$STATE/bin/export
VALIDATE=$STATE/bin/validator
VECTORS_CONTROL_PYTHON=$FIXTURE_PYTHON
VECTORS_RESOURCE_PATHS='{}'
. "$FIXTURE_RUNTIME"
. "$HERE/pins.env"
''' + run_context + r'''
if declare -F input_stage_contexts > /dev/null; then input_stage_contexts; fi
if [ "$FIXTURE_SCOPE" = family ]; then
  FW=$WORK/family
  FAMILY=$FW/model.json
  MODE=auto
  codec=i8-sym-vec
  threshold=0.99
  PASSAGE_PACKAGE_CHECKSUM=passage
  QUERY_PACKAGE_CHECKSUM=query
  STAGE_SCOPE=family
  layout_name=${FIXTURE_LAYOUT:-segment}
''' + family_context + r'''
fi
if [ "$FIXTURE_ACTION" = seal ]; then
  stage_seal "$FIXTURE_STAGE" --input "$WORK/input" --output "$WORK/output"
else
  stage_hit "$FIXTURE_STAGE" --input "$WORK/input"
fi
'''

    def run_stage(self, stage, action="check", scope="family", **environment):
        return subprocess.run(["bash", "-c", self.shell], text=True, capture_output=True,
                              env={**os.environ, "FIXTURE_SOURCE": str(self.source), "FIXTURE_STATE": str(self.state),
                                   "FIXTURE_PYTHON": sys.executable, "FIXTURE_RUNTIME": str(HERE / "performance_runtime.sh"),
                                   "FIXTURE_STAGE": stage, "FIXTURE_ACTION": action, "FIXTURE_SCOPE": scope, **environment})

    def assert_passes(self, result):
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_validation_policy_change_reuses_build_receipts_but_not_validation_or_publication(self):
        stages = ("previous-segment", "previous-keyed", "plan", "rotation", "assemble-base", "assemble-delta", "validation", "prepared")
        for stage in stages:
            self.assert_passes(self.run_stage(stage, "seal"))
        self.pins.write_text(self.pins.read_text().replace("=2000", "=4000").replace("=0.97,0.97", "=0.98,0.98"))
        for stage in stages:
            with self.subTest(stage=stage):
                result = self.run_stage(stage)
                if stage in {"validation", "prepared"}:
                    self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
                else:
                    self.assert_passes(result)

    def test_the_familys_other_layout_reuses_the_assembly_and_nothing_prepared_for_publication(self):
        for stage in ("assemble-base", "keyed", "prepared"):
            self.assert_passes(self.run_stage(stage, "seal"))
        self.assert_passes(self.run_stage("assemble-base", FIXTURE_LAYOUT="keyed"))
        for stage in ("keyed", "prepared"):
            with self.subTest(stage=stage):
                self.assertEqual(self.run_stage(stage, FIXTURE_LAYOUT="keyed").returncode, 1)

    def test_input_expansion_and_source_catalog_survive_sample_change(self):
        for stage in ("inputs", "source-catalog"):
            self.assert_passes(self.run_stage(stage, "seal", scope="input"))
        self.pins.write_text(self.pins.read_text().replace("=2000", "=4000"))
        for stage in ("inputs", "source-catalog"):
            self.assert_passes(self.run_stage(stage, scope="input"))

    def copy_sources(self):
        """The real scripts, and an exporter with the receipts bootstrap leaves beside it."""
        for path in [*HERE.glob("*.py"), *HERE.glob("*.sh")]:
            shutil.copyfile(path, self.source / path.name)
        shutil.copytree(HERE / "patches", self.source / "patches")
        (self.state / "bin").mkdir()
        for suffix in ("", ".rev", ".build", ".patches"):
            (self.state / "bin" / ("export" + suffix)).write_text("fixture exporter" + suffix)

    # What decides the bytes of the released index and database on disk, and of their catalog.
    # capacity.py only admits a copy; it is bound because input_handoff.py loads it.
    INPUT_FILES = ("artifact_io.py", "input_handoff.py", "capacity.py", "pipeline_state.py")
    CATALOG_FILES = ("performance_runtime.sh", "dependency_patches.py", "patches/manifest.json")

    def test_input_stages_survive_code_that_cannot_change_their_output(self):
        self.copy_sources()
        for stage in ("inputs", "source-catalog", "plan"):
            self.assert_passes(self.run_stage(stage, "seal", scope="input"))
        deciding = {*self.INPUT_FILES, *self.CATALOG_FILES}
        for path in [*self.source.glob("*.py"), *self.source.glob("*.sh")]:
            if path.name not in deciding:
                path.write_text(path.read_text() + "\n# another commit\n")
        self.pins.write_text(self.pins.read_text().replace("CPU_THREADS=2", "CPU_THREADS=3"))
        for stage in ("inputs", "source-catalog"):
            with self.subTest(stage=stage):
                self.assert_passes(self.run_stage(stage, scope="input"))
        self.assertEqual(self.run_stage("plan", scope="input").returncode, 1)

    def test_input_stages_are_rebuilt_when_anything_that_decides_their_output_changes(self):
        self.copy_sources()
        export = self.state / "bin/export"
        driver = self.source / "build_library_vectors.sh"
        catalog_only = [self.source / name for name in self.CATALOG_FILES] + [
            export, *(export.with_name("export" + suffix) for suffix in (".rev", ".build", ".patches"))]
        for path in [self.source / name for name in self.INPUT_FILES] + [driver] + catalog_only:
            with self.subTest(path=path.name):
                original = path.read_bytes()
                for stage in ("inputs", "source-catalog"):
                    self.assert_passes(self.run_stage(stage, "seal", scope="input"))
                # The driver counts through the section that prepares the inputs.
                path.write_bytes(original.replace(b"ARCHIVE=otzaria-library-index.tar.zst\n", b"ARCHIVE=another.tar.zst\n")
                                 if path == driver else original + b"\n")
                self.assertNotEqual(path.read_bytes(), original)
                self.assertEqual(self.run_stage("source-catalog", scope="input").returncode, 1)
                self.assertEqual(self.run_stage("inputs", scope="input").returncode, 0 if path in catalog_only else 1)
                path.write_bytes(original)
        for stage in ("inputs", "source-catalog"):
            self.assert_passes(self.run_stage(stage, "seal", scope="input"))
        (self.work / "output").write_text("damaged output")
        for stage in ("inputs", "source-catalog"):
            self.assertEqual(self.run_stage(stage, scope="input").returncode, 1)

    def test_input_stages_whose_inputs_cannot_be_named_keep_the_full_context(self):
        for why in ("no input section in the driver", "an exporter that cannot be hashed"):
            with self.subTest(why):
                shutil.rmtree(self.source); self.source.mkdir()
                shutil.rmtree(self.state / "bin", ignore_errors=True)
                self.pins.write_text("CPU_THREADS=2\n")
                self.copy_sources()
                driver = self.source / "build_library_vectors.sh"
                stage = "source-catalog"
                if why.startswith("no input"):
                    driver.write_text(driver.read_text().replace("# ─── 1 index ", "# ─── index "))
                    stage = "inputs"
                else:
                    (self.state / "bin/export").rename(self.state / "bin/real")
                    (self.state / "bin/export").symlink_to(self.state / "bin/real")
                self.assert_passes(self.run_stage(stage, "seal", scope="input"))
                self.assert_passes(self.run_stage(stage, scope="input"))
                path = self.source / "embed_worker.py"
                path.write_text(path.read_text() + "\n# another commit\n")
                self.assertEqual(self.run_stage(stage, scope="input").returncode, 1)

    def test_every_module_the_input_stages_load_is_bound(self):
        # resource_sampler.py only measures the commands, and cannot reach their output.
        script = ("import sys; sys.path.insert(0, sys.argv[1]); import artifact_io, input_handoff, dependency_patches; "
                  "print(*(m.__file__.rsplit('/', 1)[1] for m in list(sys.modules.values()) "
                  "if (getattr(m, '__file__', None) or '').startswith(sys.argv[1])))")
        loaded = subprocess.run([sys.executable, "-B", "-c", script, str(HERE)], check=True, text=True, capture_output=True)
        self.assertEqual(set(loaded.stdout.split()), {*self.INPUT_FILES, "dependency_patches.py"})

    def test_nonvalidation_pin_model_input_output_or_implementation_change_invalidates_build(self):
        for target, replacement in ((self.pins, "CPU_THREADS=3\n"),
                                    (self.family / "model.json", '{"model":"different"}'),
                                    (self.work / "input", "changed source"),
                                    (self.work / "output", "changed output"),
                                    (self.source / "build_pin_identity.py", "# changed implementation\n")):
            with self.subTest(target=target.name):
                original = target.read_bytes()
                self.assert_passes(self.run_stage("assemble-base", "seal"))
                target.write_bytes(original + replacement.encode())
                self.assertEqual(self.run_stage("assemble-base").returncode, 1)
                target.write_bytes(original)

    def test_query_batch_change_reruns_validation_and_keeps_assembly(self):
        for stage in ("assemble-base", "validation"):
            self.assert_passes(self.run_stage(stage, "seal"))
        self.assert_passes(self.run_stage("assemble-base", VECTORS_QUERY_BATCH="16"))
        self.assertEqual(self.run_stage("validation", VECTORS_QUERY_BATCH="16").returncode, 1)


if __name__ == "__main__":
    unittest.main()
