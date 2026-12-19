"""Execute the real profile shell functions with tiny local immutable fixtures."""
import copy
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import pipeline_state

HERE = Path(__file__).resolve().parent


@unittest.skipUnless(all(shutil.which(tool) for tool in ("bash", "jq", "sha256sum")), "profile shell tools required")
class ProfileQualification(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.source, self.state = self.root / "source", self.root / "state"
        self.source.mkdir()
        (self.state / "bin/families/family").mkdir(parents=True)
        shutil.copyfile(HERE / "pipeline_state.py", self.source / "pipeline_state.py")
        (self.source / "retrieval_pilot.py").write_text(
            "import json, os; print(json.dumps({'applicable': os.environ.get('FIXTURE_AUXILIARY_ONLY') != '1'}))\n")
        self.production = self.source / "production.py"
        self.production.write_text("unchanged implementation\n")
        self.pin = self.source / "pins.env"
        self.pin.write_text("EXACT_PIN=1\n")
        self.dependency = self.source / "dependencies.json"
        self.dependency.write_text('{"patch":"unchanged"}')
        self.family = self.state / "bin/families/family/model.json"
        self.family.write_text('{"family_id":"fixture","embedding_dim":4}')
        self.calls = self.root / "query-calls"
        self.query = self.root / "query-package"
        self.query.mkdir()
        (self.query / "query.onnx").write_bytes(b"query package fixture")
        self.rotation = self.root / "rotation.bin"
        self.rotation.write_bytes(b"fixed rotation")
        self.shell = r'''
set -euo pipefail
HERE=$FIXTURE_SOURCE
STATE=$FIXTURE_STATE
TAG=$FIXTURE_TAG
WORK=$STATE/work/$TAG
FW=$WORK/family
mkdir -p "$FW" "$WORK/checkpoints"
FAMILY=$STATE/bin/families/family/model.json
VECTORS_CONTROL_PYTHON=$FIXTURE_PYTHON
VECTORS_RESOURCE_PATHS='{}'
. "$FIXTURE_RUNTIME"
name=family
STAGE_SCOPE=$name
DEFAULT_CODEC=i8-sym-vec
codec=${FIXTURE_CODEC:-i8-sym-vec}
threshold=${FIXTURE_ALIAS:-}
ROTATION=${FIXTURE_ROTATION:-}
ROTATION_KEPT=$STATE/absent-kept-rotation.bin
ROTATIONS=${FIXTURE_ROTATIONS:-}
G6_FLOORS=${FIXTURE_FLOORS:-}
PASSAGE_PACKAGE_CHECKSUM=${FIXTURE_PASSAGE:-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa}
QUERY_PACKAGE_CHECKSUM=${FIXTURE_QUERY:-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb}
PLAN=$FW/plan
INDEX=$WORK/index
DB=$WORK/seforim.db
PY=$FIXTURE_PYTHON
QUERY_GRAPH=query.onnx
QUERY_REMOTE_GRAPH=remote-query.onnx
MODEL_REPO=fixture/repo
MODEL_REVISION=fixture-revision
CLI=$STATE/bin/sidecar
VALIDATE=$STATE/bin/validator
VECTOR_THREADS=12
PREV=${FIXTURE_PREVIOUS:-}
PV=29
PREV_RELEASE=${FIXTURE_PREVIOUS_RELEASE:-}
CACHE_POLICY=()
context_files=(--file "$HERE/production.py" --file "$HERE/pins.env" --file "$HERE/dependencies.json")
die() { printf '%s\n' "$*" >&2; exit 2; }
measure() {
  [ "$1" = query-package ] || { echo "unexpected measured command" >&2; return 91; }
  printf 'fetch\n' >> "$FIXTURE_CALLS"
  printf '%s\n' "$FIXTURE_QUERY_DIRECTORY"
}
onnx_runtime() { printf '%s\n' "$STATE/runtime.so"; }
family_scope() {
  local CONTEXT=$FW/context.json
  printf '{"family_context":true}\n' > "$CONTEXT"
  case "$FIXTURE_ACTION" in
    context) profile_context ;;
    prepare) prepare_retrieval_pilot ;;
    record) record_profile_qualification ;;
    scope)
      record_profile_qualification
      prepare_retrieval_pilot
      printf 'normal family output\n' > "$FW/after.txt"
      stage_seal after-qualification --output "$FW/after.txt"
      ;;
    *) exit 90 ;;
  esac
  "$CONTROL_PYTHON" - "$FW/probe.json" "$JOURNAL" "$CONTEXT" "${PILOT_CONFIG:-}" "${QPKG:-}" <<'PY'
import json,sys
from pathlib import Path
Path(sys.argv[1]).write_text(json.dumps(dict(zip(('journal','context','pilot','query'),sys.argv[2:]))))
PY
}
family_scope
'''

    def run_profile(self, action, tag="v30", **changes):
        environment = {**os.environ, "FIXTURE_SOURCE": str(self.source), "FIXTURE_STATE": str(self.state),
                       "FIXTURE_PYTHON": sys.executable, "FIXTURE_RUNTIME": str(HERE / "performance_runtime.sh"),
                       "FIXTURE_TAG": tag, "FIXTURE_ACTION": action, "FIXTURE_CALLS": str(self.calls),
                       "FIXTURE_QUERY_DIRECTORY": str(self.query), "VECTORS_RETRIEVAL_PILOT": "auto", **changes}
        return subprocess.run(["bash", "-c", self.shell], env=environment, capture_output=True, text=True)

    def work(self, tag="v30"):
        return self.state / "work" / tag / "family"

    def probe(self, tag="v30"):
        return json.loads((self.work(tag) / "probe.json").read_text())

    def profile(self, tag="v30"):
        return json.loads((self.work(tag) / "profile-context.json").read_text())

    def marker(self):
        return pipeline_state.receipt_path(self.state / "qualifications", "family:qualified-profile")

    def full_report(self, tag="v30"):
        return {"tool": "validate_semantic_vectors", "reportVersion": 1, "passed": True, "skipped": [],
                "gates": [{"gate": gate, "status": "passed"} for gate in ("G3", "G4", "G6")],
                "releases": [str(self.work(tag) / "release")],
                "set": {"identityDigest": "a" * 64, "libraryReleaseTag": tag}}

    def write_report(self, value=None, tag="v30", codec="i8-sym-vec"):
        release = self.work(tag) / "release"
        release.mkdir(parents=True, exist_ok=True)
        (release / "validation.json").write_text(json.dumps(self.full_report(tag) if value is None else value))
        (release / "release.json").write_text(json.dumps({"kind": "base", "identityDigest": "a" * 64,
            "identity": {"store": {"vector_precision": codec}}}))

    def assert_ok(self, result):
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_context_is_stable_across_library_tag_and_work_directory(self):
        self.assert_ok(self.run_profile("context", "v30"))
        self.assert_ok(self.run_profile("context", "v31"))
        self.assertEqual(self.profile("v30"), self.profile("v31"))
        self.assertEqual(self.profile()["values"]["rotation"], "none")
        self.assertNotIn("tag", self.profile()["values"])
        self.assertTrue(all("/work/" not in path for path in self.profile()["files"]))

    def test_codec_alias_packages_floors_model_code_and_rotation_invalidate_context(self):
        self.assert_ok(self.run_profile("context"))
        baseline = self.profile()
        for changes in ({"FIXTURE_CODEC": "f32"}, {"FIXTURE_ALIAS": "0.97"},
                        {"FIXTURE_PASSAGE": "c" * 64}, {"FIXTURE_QUERY": "d" * 64},
                        {"FIXTURE_FLOORS": "family=0.97,0.98"}):
            with self.subTest(changes=changes):
                self.assert_ok(self.run_profile("context", **changes))
                self.assertNotEqual(self.profile(), baseline)
        for path in (self.production, self.family, self.pin, self.dependency):
            original = path.read_bytes()
            with self.subTest(file=path.name):
                path.write_bytes(original + b"\nchanged")
                self.assert_ok(self.run_profile("context"))
                self.assertNotEqual(self.profile(), baseline)
            path.write_bytes(original)
        options = {"FIXTURE_CODEC": "rot192-i8i4", "FIXTURE_ROTATION": str(self.rotation)}
        self.assert_ok(self.run_profile("context", **options))
        rotated = self.profile()
        self.rotation.write_bytes(b"another rotation")
        self.assert_ok(self.run_profile("context", **options))
        self.assertNotEqual(self.profile(), rotated)

    def test_full_qualification_skips_auto_pilot_across_tag_without_query_fetch(self):
        self.write_report()
        self.assert_ok(self.run_profile("record"))
        self.assertTrue(self.marker().is_file())
        self.assert_ok(self.run_profile("prepare", "v31"))
        self.assertEqual(self.probe("v31")["pilot"], "")
        self.assertFalse(self.calls.exists())

    def test_directory_presence_or_unsealed_report_cannot_qualify_a_profile(self):
        evidence = self.state / "qualifications/evidence/family.json"
        evidence.parent.mkdir(parents=True)
        evidence.write_text(json.dumps(self.full_report()))
        self.assert_ok(self.run_profile("prepare"))
        config = Path(self.probe()["pilot"])
        self.assertTrue(config.is_file())
        document = json.loads(config.read_text())
        self.assertEqual((document["max_keys"], document["sample_queries"], document["threads"]), (1024, 32, 8))
        self.assertEqual((document["min_recall_10"], document["min_recall_50"]), (0.98, 0.99))
        self.assertEqual(self.calls.read_text(), "fetch\n")

    def test_explicit_true_forces_and_false_disables_only_early_pilot(self):
        self.write_report()
        self.assert_ok(self.run_profile("record"))
        self.assert_ok(self.run_profile("prepare", "v31", VECTORS_RETRIEVAL_PILOT="true"))
        self.assertTrue(Path(self.probe("v31")["pilot"]).is_file())
        before = self.calls.read_text()
        self.assert_ok(self.run_profile("prepare", "v32", VECTORS_RETRIEVAL_PILOT="false"))
        self.assertEqual(self.probe("v32")["pilot"], "")
        self.assertEqual(self.calls.read_text(), before)
        self.write_report(tag="v32")
        self.assert_ok(self.run_profile("record", "v32", VECTORS_RETRIEVAL_PILOT="false"))
        self.assertTrue(self.marker().is_file())

    def test_auxiliary_only_plan_skips_pilot_without_qualifying_profile(self):
        self.assert_ok(self.run_profile("prepare", FIXTURE_AUXILIARY_ONLY="1"))
        self.assertEqual(self.probe()["pilot"], "")
        self.assertFalse(self.calls.exists())
        self.assertFalse(self.marker().exists())

    def test_only_exact_full_pass_scope_can_seal_profile(self):
        original = self.full_report()
        cases = [dict(original, passed=False), dict(original, tool="pilot"), dict(original, reportVersion=2),
                 dict(original, reportVersion=True),
                 dict(original, skipped=["G3"]), dict(original, gates=original["gates"][:-1]),
                 dict(original, gates=original["gates"] + [{"gate": "G6", "status": "failed"}]),
                 {"format": "otzaria-retrieval-pilot-v1", "passed": True, "publication_eligible": False}]
        pilot = copy.deepcopy(original)
        pilot["skipped"] = ["G3", "G4"]
        pilot["gates"][0]["status"] = pilot["gates"][1]["status"] = "skipped"
        cases.append(pilot)
        for report in cases:
            with self.subTest(report=report):
                shutil.rmtree(self.state / "qualifications", ignore_errors=True)
                self.write_report(report)
                result = self.run_profile("record")
                self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertFalse(self.marker().exists())
                self.assertFalse((self.state / "qualifications/evidence/family.json").exists())

    def test_tampered_evidence_or_changed_context_forces_auto_pilot(self):
        self.write_report()
        self.assert_ok(self.run_profile("record"))
        evidence = self.state / "qualifications/evidence/family.json"
        evidence.write_bytes(evidence.read_bytes() + b"\n")
        self.assert_ok(self.run_profile("prepare", "v31"))
        self.assertTrue(self.probe("v31")["pilot"])
        self.write_report(tag="v31")
        self.assert_ok(self.run_profile("record", "v31"))
        self.assert_ok(self.run_profile("prepare", "v32", FIXTURE_CODEC="f32"))
        self.assertTrue(self.probe("v32")["pilot"])

    def test_journal_and_context_restore_before_later_family_stage(self):
        self.write_report()
        self.assert_ok(self.run_profile("scope"))
        probe = self.probe()
        journal = self.state / "work/v30/checkpoints"
        self.assertEqual(probe["journal"], str(journal))
        self.assertEqual(probe["context"], str(self.work() / "context.json"))
        following = pipeline_state.receipt_path(journal, "family:after-qualification")
        self.assertTrue(following.is_file())
        self.assertTrue(pipeline_state.valid(journal, "family:after-qualification", self.work() / "context.json"))
        self.assertFalse(pipeline_state.receipt_path(self.state / "qualifications", "family:after-qualification").exists())

    def previous_epoch(self):
        previous, release = self.root / "previous-ledger", self.root / "previous-base"
        previous.mkdir()
        release.mkdir()
        parameters = b"the exact retained codec parameter bytes"
        digest = hashlib.sha256(parameters).hexdigest()
        (previous / "ledger-v29.manifest.json").write_text(json.dumps(
            {"codec": {"params": parameters.hex(), "params_sha256": digest}}))
        (release / "release.json").write_text(json.dumps({"codecParamsSha256": digest}))
        rotation = self.source / "rotation/family.bin"
        rotation.parent.mkdir()
        rotation.write_bytes(b"newly pinned but unused epoch")
        options = {"FIXTURE_CODEC": "rot192-i8i4", "FIXTURE_PREVIOUS": str(previous),
                   "FIXTURE_PREVIOUS_RELEASE": str(release),
                   "FIXTURE_ROTATIONS": "family=" + hashlib.sha256(rotation.read_bytes()).hexdigest()}
        return parameters, digest, options

    def test_keep_epoch_pilot_and_qualification_use_exact_previous_parameters(self):
        parameters, digest, options = self.previous_epoch()
        self.assert_ok(self.run_profile("prepare", **options))
        document = json.loads(Path(self.probe()["pilot"]).read_text())
        self.assertEqual(Path(document["rotation"]).read_bytes(), parameters)
        self.assertEqual(self.profile()["values"]["rotation"], digest)
        self.assertEqual(document["min_recall_50"], 0.98)
        self.write_report(codec="rot192-i8i4")
        release = self.work() / "release/release.json"
        release.write_text(json.dumps(dict(json.loads(release.read_text()), codecParamsSha256=digest)))
        self.assert_ok(self.run_profile("record", **options))
        self.assertTrue(self.marker().exists())
        calls = self.calls.read_text()
        self.assert_ok(self.run_profile("prepare", "v31", **options))
        self.assertEqual(self.probe("v31")["pilot"], "")
        self.assertEqual(self.calls.read_text(), calls)
        self.assertEqual(self.profile("v30"), self.profile("v31"))

    def test_actual_full_release_rotation_mismatch_is_never_persistently_qualified(self):
        _, _, options = self.previous_epoch()
        self.write_report(codec="rot192-i8i4")
        release = self.work() / "release/release.json"
        release.write_text(json.dumps(dict(json.loads(release.read_text()), codecParamsSha256="f" * 64)))
        result = self.run_profile("record", **options)
        self.assert_ok(result)  # full release gates still govern publication
        self.assertIn("different rotation epoch", result.stdout)
        self.assertFalse(self.marker().exists())

    def test_unbound_previous_epoch_fails_enabled_pilot_but_never_caches_qualification(self):
        _, _, options = self.previous_epoch()
        previous_release = Path(options["FIXTURE_PREVIOUS_RELEASE"]) / "release.json"
        previous_release.write_text(json.dumps({"codecParamsSha256": "f" * 64}))
        result = self.run_profile("prepare", **options)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse((self.work() / "retrieval-pilot-config.json").exists())
        self.assertFalse(self.calls.exists())
        self.write_report(codec="rot192-i8i4")
        result = self.run_profile("record", **options)
        self.assert_ok(result)
        self.assertIn("not cached", result.stdout)
        self.assertFalse(self.marker().exists())


if __name__ == "__main__":
    unittest.main()
