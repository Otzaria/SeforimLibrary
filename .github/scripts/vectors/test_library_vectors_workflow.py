"""Contract tests for build-library-vectors.yml and its driver, build_library_vectors.sh.

The workflow is thin on purpose: it decides when (after the release's index is stored), where
(the build machine, which holds the warehouse and the GPU) and in which mode; the driver does
the work, the same way by hand. Load-bearing properties, pinned here:

  * it runs only behind a successful index build of a database release (or a manual run
    naming one), and publishing is opt-in;
  * a runner with no warehouse yet plans every text and creates the warehouse on its first add;
  * a warehouse is verified before the plan reads it: bad data stops the build, and a bad
    index is rebuilt;
  * the DB the index provenance names is downloaded, held to that digest, and given to the
    planner and the gates: the vectors are made from it, and of the index only its provenance is read;
  * an index of an application with the old search engine, or of an unknown one, stops the run
    before any work: a triggered run ends as a no-op, a manual one is refused;
  * a plan of fewer than CPU_EMBED_MAX texts is embedded on the CPU by the sidecar's embed-shard
    (the reference), so the GPU worker never gets a plan its parity certificate cannot cover;
  * a gate failure or an existing vectors release that is incomplete stops it before anything is
    published;
  * it publishes through a draft at the commit of the library release's tag: data first, the
    manifest last, and the draft is published only once it holds exactly the files built;
  * what it publishes is a prerelease, which keeps it out of update-release-manifest.yml and the
    database history;
  * nothing is published unless keyed_gates.py passes the release as a device installs it (G3
    coverage, G4 resolution, G6 retrieval), and its report is published with the gates;
  * it persists the ledger only after a publish, one ledger per family;
  * in mode auto a family also publishes a delta from the release it published last, as the
    prerelease <prefix>-delta-<tag>, split against that release's ledger and validated installed
    after that release's base, with the base kept in the chain's codec epoch; any doubt about the
    chain (no ledger, another release's, another package, codec, alias threshold or identity)
    publishes a base in a new epoch, and a delta past G7 a base in the chain's epoch;
  * a new rot192-i8i4 epoch takes the rotation pins.env pins, else the one the runner fitted
    before, else fits one, kept after a publish; every validation reports G6's recall;
  * it builds every family the released application requires from one database, sharing warehouses only within a
    passage package, in its order, each published as its own <prefix>-<tag>: the first family is
    published before a later family runs, and a later family's failure leaves it published.

The YAML assertions read the parsed workflow; the driver's are made by running it against stub
tools (gh, the planner, the sidecar CLI, the worker's Python, zstd) and reading what it called.
The stubs refuse what the real tools refuse (a missing warehouse, an add with no shards), so a
driver that depends on state the runner lacks fails here too.
"""

import hashlib
import itertools
import json
import os
import re
import shlex
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest
import zipfile
from pathlib import Path
from unittest import mock

import pipeline_state
import plan_identity

try:
    import yaml
except ImportError:  # pragma: no cover
    yaml = None

HERE = Path(__file__).resolve().parent
SCRIPTS = HERE.parent
WORKFLOWS = SCRIPTS.parent / "workflows"
VECTORS = WORKFLOWS / "build-library-vectors.yml"
INDEX = WORKFLOWS / "build-library-index.yml"
RELEASE_MANIFEST = WORKFLOWS / "update-release-manifest.yml"
DRIVER = HERE / "build_library_vectors.sh"
PINS = HERE / "pins.env"
DATABASE_TAG = re.compile(r"^v[0-9]+-[0-9]{14}$")
BOOTSTRAP = HERE / "bootstrap_runner.sh"
PIN = dict(line.split("=", 1) for line in PINS.read_text().splitlines() if line and not line.startswith("#") and "=" in line)
TAG = "v30-20260930165019"
TAG_COMMIT = "c66256253b25c0aa0b13d04e399647496f3b0bee"   # the commit TAG names (the stub gh's answer)
DAAS = "daas-p256-e4l8-v2"
DAAS_PIN = dict(line.split("=", 1) for line in (HERE / "model-pins/daas_p256.env").read_text().splitlines()
                if line and not line.startswith("#") and "=" in line)
# (name, release prefix) of each family, in build order: those pins.env pins, and two of the tests'
# (driver_with_rotation pins them in a copy), the first in the sidecar's codec and the second in rot192-i8i4
CONFIGURED_FAMILIES = [(c.split(":")[0].rsplit("/", 1)[-1], c.split(":")[1]) for c in PIN["FAMILY_CONFIGS"].strip('"').split()]
FAMILIES = [("meivin-round2-onnx", "vectors"), ("meivin-round2-windows-onnx", "vectors-windows")]
FIRST, WINDOWS = FAMILIES[0][0], FAMILIES[1][0]
TEST_PIN = {   # the profile of both, so they share one warehouse
    "PASSAGE_QUANTIZATION": "fp32",
    "PASSAGE_PACKAGE_CHECKSUM": "4a4a2ae88a86f15ffe6069bfcefc3abd13c207cec5d7aaef52c0c59d752ade46",
    "QUERY_PACKAGE_CHECKSUM": "9e408407922b4aab26dd148cbe4b9a0e573c65591cfc799ba28e991d77d9d065",
    "QUERY_GRAPH": "query.onnx", "MODEL_REPO": "test/round2", "MODEL_REVISION": "99b8a61", "MODEL_GRAPH": "passage.onnx",
}
ROTATION_KEY = f"{WINDOWS}.fp32-4a4a2ae8"   # the windows family's rotation, fitted on the stub warehouse
CODECS = {FIRST: "i8-sym-vec"}   # the others': rot192-i8i4
# each family's model.json, as plan_identity.py reads it
MODELS = {name: {"family_id": family_id, "chunking_identity": chunking,
                 "query_packages": [{"checksum": pin["PASSAGE_PACKAGE_CHECKSUM"], "quantization": "fp32"}]}
          for name, family_id, chunking, pin in ((FIRST, "test/first", 2685558872390372738, TEST_PIN),
                                                 (WINDOWS, "test/windows", 320260894818558297, TEST_PIN))}
MODELS[DAAS] = json.loads((HERE / "models" / DAAS / "model.json").read_text())


# The one download a published family's skip check makes: the stored index's ~1 KB provenance,
# whose record of the released application's models is part of the skip key.
PROVENANCE_PEEK = "--pattern otzaria-library-index.provenance.json --clobber"


def input_download(call):
    return "release download" in call and not call.rstrip().endswith(PROVENANCE_PEEK)


def planned(call):
    return call.startswith("build-plan --seforim-db ")


def run_text(job):
    return "\n".join(step["run"] for step in job.get("steps") or [] if "run" in step)


# Verbatim from Otzaria/otzaria@838c48d8 tool/release/sync_library_release.py: what a release needs before
# the application's manifest names it.
LIBRARY = "Otzaria/SeforimLibrary"


def vectors_ready(gh, tag, provenance):
    models = provenance.get("semanticModels", {})
    required = provenance.get("requiredSemanticModels", ["meivin-qa491-onnx", "meivin-qa491-windows-onnx"])
    legacy = {"meivin-qa491-onnx": "vectors-qa491-",
              "meivin-qa491-windows-onnx": "vectors-qa491-windows-"}
    for family in required:
        prefix = models.get(family, {}).get("releasePrefix") or legacy.get(family)
        if not prefix:
            raise ValueError(f"no vector prefix recorded for {family}")
        release = gh.get(f"repos/{LIBRARY}/releases/tags/{prefix}{tag}", missing=True)
        if not release or release["draft"]:
            return False
        if not {"gates.json", "validation.json"} <= {a["name"] for a in release["assets"]}:
            return False
        manifests = [a["name"] for a in release["assets"] if a["name"].endswith('.manifest.json') and '.oxv.' not in a["name"]]
        if len(manifests) != 1:
            return False
        manifest = gh.asset(prefix + tag, manifests[0], LIBRARY)
        identity = manifest.get('identity', {})
        model = identity.get('model', {})
        expected = models.get(family, {})
        if (manifest.get('libraryReleaseTag') != tag
                or (expected.get('familyId') and model.get('family_id') != expected['familyId'])
                or (expected.get('chunkingIdentity') and str(model.get('chunking_identity')) != str(expected['chunkingIdentity']))
                or (provenance.get('lineTextVersion') and identity.get('text', {}).get('line_text_version') != provenance['lineTextVersion'])):
            return False
    return True


def linux_tools():
    if not all(shutil.which(t) for t in ("bash", "jq", "sha256sum", "split", "flock", "tar")):
        return False
    return subprocess.run(["stat", "-c", "%s", "/"], capture_output=True).returncode == 0


@unittest.skipIf(yaml is None, "PyYAML unavailable")
class Workflow(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.doc = yaml.safe_load(VECTORS.read_text(encoding="utf-8"))
        cls.index = yaml.safe_load(INDEX.read_text(encoding="utf-8"))
        cls.gate = cls.doc["jobs"]["gate"]
        cls.job = cls.doc["jobs"]["vectors"]

    def run_gate(self, provenance="otzaria_search", record=None, releases=(), records=None, **env):
        """The gate's script with a gh that holds the index run's record, the release's stored provenance (its
        indexFormat, or a whole one; None for none) and the releases named: (exit, log, outputs)."""
        if provenance is not None and not isinstance(provenance, dict):
            provenance = {"schemaVersion": 1, "libraryReleaseTag": TAG, "indexFormat": provenance}
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            (root / "releases").write_text("".join(f"{n}={s}\n" for n, s in dict(releases).items()))
            if provenance is not None:
                (root / "provenance").write_text(json.dumps(provenance))
            if records is None:
                records = {} if record is None else {1: record}
            artifacts = [{"id": 999, "name": "unrelated-artifact", "expired": False}]
            for artifact_id, (attempt, content) in enumerate(records.items(), start=100):
                name = f"library-index-target-{attempt}" if attempt else "library-index-target"
                artifacts.append({"id": artifact_id, "name": name, "expired": False})
                with zipfile.ZipFile(root / f"artifact-{artifact_id}.zip", "w") as archive:
                    archive.writestr("library-index-target.json", json.dumps(content))
            (root / "artifacts").write_text(json.dumps({"artifacts": artifacts}))
            (root / "gh").write_text(textwrap.dedent("""\
                #!/usr/bin/env bash
                arg() { local wanted=$1; shift; while [ $# -gt 0 ]; do [ "$1" != "$wanted" ] || { echo "$2"; return; }; shift; done; }
                case "$1 $2" in
                  'api repos/o/r/actions/runs/77/artifacts?per_page=100') cat "$ROOT/artifacts" ;;
                  "api repos/o/r/actions/artifacts/"*/zip) id=${2%/zip}; cat "$ROOT/artifact-${id##*/}.zip" ;;
                  "api "*) cat "$PINS" ;;
                  "release download") [ "$3" = "$TAG_EXPECTED" ] && [ "$(arg --pattern "$@")" = otzaria-library-index.provenance.json ] || exit 2
                    [ -f "$ROOT/provenance" ] || exit 1; cp "$ROOT/provenance" "$(arg --output "$@")" ;;
                  "release view") state=$(sed -n "s/^$3=//p" "$ROOT/releases")
                    [ -n "$state" ] || exit 1; [ "$state" = draft ] && echo true || echo false ;;
                esac
                """))
            (root / "gh").chmod(0o755)
            run = {**os.environ, "PATH": f"{root}:{os.environ['PATH']}", "ROOT": str(root), "PINS": str(PINS), "TAG_EXPECTED": TAG,
                   "GITHUB_OUTPUT": str(root / "out"), "GITHUB_REPOSITORY": "o/r", "GITHUB_SHA": "0" * 40, "RUNNER_TEMP": str(root),
                   "EVENT": "workflow_run", "RUN_ID": "77", "RUN_ATTEMPT": "1", "RUN_URL": "https://example/run/77", "RUN_CONCLUSION": "success",
                   "RUN_TITLE": f"library-index {TAG}", "PUBLISH": "true", **env}
            p = subprocess.run(["bash", "-c", run_text(self.gate)], env=run, capture_output=True, text=True)
            return p.returncode, p.stdout + p.stderr, (root / "out").read_text() if (root / "out").exists() else ""

    def run_manual_gate(self, mode="base", index_run="", provenance="otzaria_search", tag=TAG):
        return self.run_gate(provenance, EVENT="workflow_dispatch", INPUT_TAG=tag, INPUT_MODE=mode, INPUT_INDEX_RUN=index_run)

    def test_it_runs_after_the_index_workflow_or_by_hand_and_on_nothing_else(self):
        on = self.doc[True]
        self.assertEqual(set(on), {"workflow_run", "workflow_dispatch"})
        self.assertEqual(on["workflow_run"]["workflows"], [self.index["name"]])
        self.assertEqual(on["workflow_run"]["types"], ["completed"])
        inputs = on["workflow_dispatch"]["inputs"]
        self.assertEqual(set(inputs), {"release_tag", "mode", "family", "index_run"})
        self.assertTrue(inputs["release_tag"]["required"])
        self.assertEqual(inputs["mode"]["options"], ["dry-run", "auto", "base"])
        self.assertEqual(inputs["mode"]["default"], "dry-run")

    def test_the_gate_admits_a_successful_index_build_of_a_database_release_only(self):
        gate = run_text(self.gate)
        self.assertIn('[ "$RUN_CONCLUSION" != success ]', gate)
        patterns = re.findall(r"grep -Eq '(\^v[^']*\$)'", gate)
        self.assertEqual(set(patterns), {DATABASE_TAG.pattern})
        # the index workflow names its runs `library-index <tag>`; the gate reads the tag from that
        self.assertTrue(self.index["run-name"].startswith("library-index "))
        self.assertIn("${RUN_TITLE#library-index }", gate)
        self.assertEqual(self.gate["steps"][0]["env"]["RUN_CONCLUSION"], "${{ github.event.workflow_run.conclusion }}")

    def test_a_mistyped_manual_tag_fails_instead_of_skipping(self):
        self.assertIn("::error::release_tag '$TAG' is not a database release tag", run_text(self.gate))

    @unittest.skipIf(sys.platform == "win32" or not shutil.which("bash"), "needs a Linux bash")
    def test_a_failed_index_build_fails_the_gate_and_a_cancelled_one_skips_it(self):
        def gate(conclusion):
            return self.run_gate(RUN_CONCLUSION=conclusion)

        for conclusion in ("failure", "timed_out"):
            code, log, _ = gate(conclusion)
            self.assertEqual(code, 1, conclusion)
            self.assertIn(f"::error::The index build https://example/run/77 concluded '{conclusion}'", log)
        for conclusion in ("cancelled", "skipped"):
            code, _, output = gate(conclusion)
            self.assertEqual(code, 0, conclusion)
            self.assertIn("proceed=false", output)
        self.assertEqual(self.gate["steps"][0]["env"]["RUN_URL"], "${{ github.event.workflow_run.html_url }}")

    @unittest.skipIf(sys.platform == "win32" or not shutil.which("bash"), "needs a Linux bash")
    def test_an_index_dry_run_ends_the_gate_quietly_whatever_its_conclusion(self):
        def gate(title, conclusion):
            return self.run_gate(RUN_TITLE=title, RUN_CONCLUSION=conclusion)

        for title, conclusion in itertools.product((f"library-index dry-run {TAG}", "library-index dry-run"),
                                                   ("failure", "timed_out", "success")):   # without a tag GitHub may trim the title
            with self.subTest(title=title, conclusion=conclusion):
                code, log, output = gate(title, conclusion)
                self.assertEqual((code, output), (0, "proceed=false\n"), log)   # the alert job reads a failed gate
                self.assertNotIn("::error::", log)
        # a real build that failed still fails the gate, a title of its own kind or an empty tag alike
        for title in (f"library-index {TAG}", "library-index ", "library-index dry-run-like"):
            for conclusion in ("failure", "timed_out"):
                with self.subTest(title=title, conclusion=conclusion):
                    self.assertEqual(gate(title, conclusion)[0], 1)

    @unittest.skipIf(sys.platform == "win32" or not shutil.which("bash"), "needs a Linux bash")
    def test_only_an_index_run_for_the_released_application_is_embedded(self):
        def gate(record, title=f"library-index {TAG}"):
            return self.run_gate(record=record, RUN_TITLE=title, PUBLISH="")

        released = {"schemaVersion": 1, "libraryReleaseTag": TAG, "channel": "released", "action": "build",
                    "otzaria": {"sha": "4" * 40, "releaseTag": "0.9.98.3+809"}}
        code, log, output = gate(released)
        self.assertEqual(code, 0, log)
        self.assertIn("proceed=true", output)
        self.assertIn(f"release_tag={TAG}", output)
        # A candidate index (another revision, in its schema's slot) leaves the released one in place.
        code, log, output = gate(dict(released, channel="candidate"))
        self.assertEqual(code, 0, log)
        self.assertIn("proceed=false", output)
        self.assertIn("nothing to embed", log)
        # An index run of an empty release_tag names its release only in the record.
        code, _, output = gate(released, title="library-index ")
        self.assertIn(f"release_tag={TAG}", output)
        code, log, _ = gate(None, title="library-index ")
        self.assertEqual(code, 1)
        self.assertIn("left no record", log)
        # An older run without a record is read from its title, as before.
        code, _, output = gate(None)
        self.assertEqual(code, 0)
        self.assertIn(f"release_tag={TAG}", output)
        self.assertEqual(self.gate["permissions"], {"contents": "read", "actions": "read"})
        self.assertEqual(self.gate["steps"][0]["env"]["RUN_ID"], "${{ github.event.workflow_run.id }}")
        self.assertEqual(self.gate["steps"][0]["env"]["RUN_ATTEMPT"], "${{ github.event.workflow_run.run_attempt }}")

    @unittest.skipIf(sys.platform == "win32" or not shutil.which("jq"), "needs a Linux bash and jq")
    def test_the_vectors_read_the_triggering_attempt_and_can_reuse_a_successful_gate(self):
        released = {"libraryReleaseTag": TAG, "channel": "released", "action": "build"}
        old_engine = dict(released, action="old-engine")
        candidate = dict(released, channel="candidate")
        for records in ({3: candidate, 2: released, 1: old_engine},
                        {4: candidate, 1: released}, {0: released}):
            with self.subTest(records=records):
                code, log, output = self.run_gate(records=records, RUN_ATTEMPT="2", PUBLISH="")
                self.assertEqual(code, 0, log)
                self.assertIn("proceed=true", output)
        code, log, _ = self.run_gate(records={1: old_engine, 3: old_engine}, RUN_ATTEMPT="2",
                                     RUN_CONCLUSION="failure")
        self.assertEqual(code, 1)
        self.assertIn("concluded 'failure'", log)

    @unittest.skipIf(sys.platform == "win32" or not shutil.which("jq"), "needs a Linux bash and jq")
    def test_an_application_with_the_old_engine_is_a_no_op_after_the_index_run_and_refused_by_hand(self):
        # the index run built nothing for it, red (refused) or green (a no-op)
        record = {"schemaVersion": 1, "libraryReleaseTag": TAG, "channel": "released", "action": "old-engine"}
        for conclusion in ("success", "failure"):
            with self.subTest(conclusion=conclusion):
                code, log, output = self.run_gate(record=record, RUN_CONCLUSION=conclusion)
                self.assertEqual((code, output), (0, "proceed=false\n"), log)
                self.assertIn("still carries the old search engine", log)
                self.assertNotIn("::error::", log)
        # the index stored for the release is that application's
        for index_format in ("otzaria-search-index", {"schemaVersion": 1, "libraryReleaseTag": TAG}):
            with self.subTest(index_format=index_format):
                code, log, output = self.run_gate(index_format)
                self.assertEqual((code, output), (0, "proceed=false\n"), log)
                self.assertIn(f"::notice::The stored index of {TAG} is of an application with the old search engine", log)
                for mode in ("dry-run", "auto", "base"):
                    code, log, output = self.run_manual_gate(mode, provenance=index_format)
                    self.assertEqual((code, output), (1, ""), log)
                    self.assertIn(f"::error::The stored index of {TAG} is of an application with the old search engine", log)

    @unittest.skipIf(sys.platform == "win32" or not shutil.which("jq"), "needs a Linux bash and jq")
    def test_a_release_with_no_stored_index_fails_the_gate(self):
        for code, log, output in (self.run_gate(None), self.run_manual_gate(provenance=None)):
            self.assertEqual((code, output), (1, ""), log)
            self.assertIn(f"::error::{TAG} holds no stored index provenance", log)

    def test_publishing_is_opt_in(self):
        gate = run_text(self.gate)
        self.assertIn("MODE=dry-run", gate)
        self.assertIn('[ "$PUBLISH" != true ] || MODE=auto', gate)
        self.assertEqual(self.gate["steps"][0]["env"]["PUBLISH"], "${{ vars.LIBRARY_VECTORS_PUBLISH }}")

    @unittest.skipIf(sys.platform == "win32" or not shutil.which("bash"), "needs a Linux bash")
    def test_release_names_never_replace_authoritative_driver_verification(self):
        # Metadata classification cannot authenticate full identities or data assets.
        # Every valid trigger reaches the driver's authoritative pre-input inspection;
        # a complete driver-level no-op is covered by a stateful integration test.
        (_, prefix), = CONFIGURED_FAMILIES
        for releases, said in (({}, f"{prefix}-{TAG} (missing)"), ({f"{prefix}-{TAG}": "draft"}, f"{prefix}-{TAG} (draft)"),
                               ({f"{prefix}-{TAG}": "published"}, "Every required tag exists"),
                               ({f"{prefix}-{TAG}": "published", f"{prefix}-delta-{TAG}": "draft"}, f"{prefix}-delta-{TAG} (draft)")):
            with self.subTest(releases=releases):
                code, log, output = self.run_gate(releases=releases)
                self.assertEqual(code, 0, log)
                self.assertIn(said, log)
                self.assertIn("proceed=true",output)
                self.assertIn("mode=auto",output)
                self.assertNotIn("delete any draft",log)

    @unittest.skipIf(sys.platform == "win32" or not shutil.which("jq"), "needs a Linux bash and jq")
    def test_a_release_left_without_vectors_opens_one_issue_naming_the_cause(self):
        alert = self.doc["jobs"]["alert"]
        self.assertEqual(alert["needs"], ["gate", "vectors"])
        self.assertEqual(alert["permissions"], {"actions": "read", "checks": "read", "contents": "read", "issues": "write"})
        # A dry run, one family alone, a cancelled run or a mistyped tag says nothing about the release.
        for guard in ("always()", "needs.gate.outputs.mode != 'dry-run'", "contains(fromJSON('[\"\",\"all\"]'), inputs.family || '')",
                      "contains(fromJSON('[\"success\",\"failure\"]'), needs.vectors.result)",
                      "needs.gate.result == 'failure' && github.event_name == 'workflow_run'"):
            self.assertIn(guard, alert["if"])
        jobs = {"jobs": [{"id": 70, "check_run_url": "https://api.github.com/repos/o/r/check-runs/7", "conclusion": "failure"},
                         {"id": 80, "check_run_url": "https://api.github.com/repos/o/r/check-runs/8", "conclusion": "success"}]}
        notes = [{"annotation_level": "failure", "message": "Process completed with exit code 1."},
                 {"annotation_level": "failure", "message": "only 23 GiB free on Windows host /mnt/c\nmore"},
                 {"annotation_level": "warning", "message": "Node.js 20 is deprecated"}]

        def body(result, tag=TAG):
            with tempfile.TemporaryDirectory() as d:
                root = Path(d)
                (root / "jobs").write_text(json.dumps(jobs)); (root / "notes").write_text(json.dumps(notes))
                (root / "gh").write_text(textwrap.dedent("""\
                    #!/usr/bin/env bash
                    case "$*" in
                      *releases/latest*) echo "$LATEST" ;;
                      *attempts/2/jobs*) jq -r "${@: -1}" "$ROOT/jobs" ;;
                      *check-runs/7/annotations*) jq -r "${@: -1}" "$ROOT/notes" ;;
                      "issue list"*) echo '[{"number":5,"title":"לספרייה שפורסמה חסרים וקטורים"}]' ;;
                      "issue edit"*) cat "${@: -1}" ;;
                      "issue close"*) echo closed ;;
                      *) echo "unexpected: $*" >&2; exit 1 ;;
                    esac
                    """), encoding="utf-8")
                (root / "gh").chmod(0o755)
                env = {**os.environ, "PATH": f"{root}:{os.environ['PATH']}", "ROOT": str(root), "RUNNER_TEMP": str(root),
                       "GITHUB_SERVER_URL": "https://github.com", "GITHUB_REPOSITORY": "o/r", "GITHUB_RUN_ID": "9",
                       "GITHUB_RUN_ATTEMPT": "2", "VECTORS": result, "TAG": tag, "LATEST": TAG}
                p = subprocess.run(["bash", "-c", run_text(alert)], env=env, capture_output=True, text=True,
                                   cwd=Path(__file__).parents[3])
                self.assertEqual(p.returncode, 0, p.stderr)
                return p.stdout

        failed = body("failure")
        self.assertIn(TAG, failed)
        self.assertIn("https://github.com/o/r/actions/runs/9", failed)
        self.assertIn("- only 23 GiB free on Windows host /mnt/c\n", failed)
        self.assertNotIn("Process completed", failed)
        self.assertNotIn("Node.js", failed)
        self.assertIn("- only 23 GiB", body("skipped", ""), "a failed gate names no tag")
        self.assertEqual(body("success"), "closed\n")
        self.assertIn("Ignoring vectors alert", body("success", "v1-20260101000000"))
        self.assertNotIn("closed", body("success", "v1-20260101000000"))
        self.assertIn("Ignoring vectors alert", body("failure", "v1-20260101000000"))

    def test_the_gate_never_runs_on_the_local_runner(self):
        self.assertEqual(self.gate["runs-on"], "ubuntu-latest")
        self.assertFalse(any("uses" in step for step in self.gate["steps"]))
        self.assertEqual(self.gate["timeout-minutes"], 5)
        self.assertIn("set -euo pipefail", run_text(self.gate))

    def test_a_manual_run_builds_every_family_or_one_alone(self):
        family = self.doc[True]["workflow_dispatch"]["inputs"]["family"]
        self.assertEqual(family["options"], ["all"] + [name for name, _ in CONFIGURED_FAMILIES])
        self.assertEqual(family["default"], "all")
        # a run the index workflow triggers has no inputs: every family
        self.assertEqual(self.job["env"]["FAMILY"], "${{ inputs.family }}")
        self.assertIn('--family "${FAMILY:-all}"', run_text(self.job))

    def test_the_heavy_job_runs_only_behind_the_gate_on_the_build_machine(self):
        self.assertEqual(self.job["needs"], "gate")
        self.assertEqual(self.job["if"], "needs.gate.outputs.proceed == 'true'")
        self.assertIn("otzaria-db", self.job["runs-on"])          # the index workflow's local runner
        self.assertIn('LABELS=\'["otzaria-db"]\'', run_text(self.index["jobs"]["gate"]))
        self.assertIn("amd-gpu", self.job["runs-on"])
        self.assertIn("self-hosted", self.job["runs-on"])

    def test_one_build_at_a_time_and_never_cancelled(self):
        self.assertNotIn("concurrency",self.doc)
        c = self.job["concurrency"]
        self.assertEqual(c["cancel-in-progress"], False)
        self.assertEqual(c["queue"], "max")
        self.assertNotEqual(c["group"], self.index["concurrency"]["group"])

    def test_every_job_is_bounded(self):
        for name, job in self.doc["jobs"].items():
            self.assertIsInstance(job.get("timeout-minutes"), int, name)

    def test_the_workflow_is_thin_and_the_driver_does_the_work(self):
        runs = [s for s in self.job["steps"] if "run" in s]
        self.assertEqual(len(runs), 4)
        self.assertIn("released_families.py", runs[0]["run"])
        runs = runs[1:]
        # a changed pin is built on the machine before the driver's preflight checks it
        self.assertIn("bash .github/scripts/vectors/bootstrap_runner.sh", runs[0]["run"])
        self.assertIn("bash .github/scripts/vectors/build_library_vectors.sh", runs[1]["run"])
        self.assertEqual(runs[2]["if"],"always()")
        self.assertIn("metrics_summary.py",runs[2]["run"])
        self.assertTrue(DRIVER.exists() and os.access(DRIVER, os.X_OK))

    def test_untrusted_values_never_reach_the_shell_as_expressions(self):
        for name, job in self.doc["jobs"].items():
            for step in job.get("steps") or []:
                self.assertNotIn("${{", step.get("run", ""), f"{name}: an expression inside run")

    def test_the_tokens_come_from_secrets_through_the_environment(self):
        env = self.job["env"]
        self.assertEqual(env["GH_TOKEN"], "${{ secrets.PIPELINE_TOKEN }}")
        self.assertEqual(env["OTZARIA_HF_TOKEN"], "${{ secrets.OTZARIA_HF_TOKEN }}")

    @unittest.skipIf(sys.platform == "win32" or not shutil.which("bash"), "needs a Linux bash")
    def test_the_families_built_are_those_the_released_index_requires(self):
        step = next(s for s in self.job["steps"] if s.get("name") == "Select the families the released application requires")
        (family, prefix), = CONFIGURED_FAMILIES
        for index_format, built in (("otzaria_search", True), ("otzaria-search-index", False)):
            with self.subTest(index_format), tempfile.TemporaryDirectory() as d:
                release = Path(d) / "assets" / TAG
                release.mkdir(parents=True)
                (release / "otzaria-library-index.provenance.json").write_text(json.dumps({
                    "channel": "released", "indexFormat": index_format, "requiredSemanticModels": [family],
                    "semanticModels": {family: {"releasePrefix": prefix + "-"}}}))
                (Path(d) / "gh").write_text(STUB_GH)
                (Path(d) / "gh").chmod(0o755)
                env = {**os.environ, "PATH": d + os.pathsep + os.environ["PATH"], "CALLS": f"{d}/calls", "UPLOADED": f"{d}/uploaded",
                       "ASSETS": f"{d}/assets", "GITHUB_ENV": f"{d}/env", "RUNNER_TEMP": d, "RELEASE_TAG": TAG, "GITHUB_REPOSITORY": "o/r"}
                p = subprocess.run(["bash", "-c", step["run"]], cwd=SCRIPTS.parent.parent, env=env, capture_output=True, text=True)
                self.assertEqual(p.returncode == 0, built, p.stdout + p.stderr)
                if built:
                    self.assertEqual(Path(d, "env").read_text(), f"OTZARIA_RELEASED_FAMILY_CONFIGS={PIN['FAMILY_CONFIGS'].strip(chr(34))}\n")
                else:
                    self.assertIn("old search engine", p.stdout + p.stderr)
                    self.assertFalse(Path(d, "env").exists())

    def test_an_index_dry_run_is_named_by_a_dry_run_alone(self):
        self.assertEqual(self.gate["steps"][0]["env"]["INPUT_INDEX_RUN"], "${{ inputs.index_run }}")
        self.assertEqual(self.job["env"]["OTZARIA_INDEX_RUN"], "${{ inputs.index_run }}")
        for mode, index_run, code in (("dry-run", "123", 0), ("auto", "123", 1), ("base", "123", 1), ("base", "", 0)):
            with self.subTest(mode=mode, index_run=index_run):
                # the stored index is not read: the dry run's is, where the vectors are built
                got, log, output = self.run_manual_gate(mode, index_run, None if index_run else "otzaria_search")
                self.assertEqual((got, bool(output)), (code, code == 0), log)

    def test_a_prerelease_stays_out_of_the_release_manifest_and_the_history(self):
        # Why vectors are prereleases: every published release that is not one starts
        # update-release-manifest.yml, which lists it in the database history it commits.
        doc = yaml.safe_load(RELEASE_MANIFEST.read_text(encoding="utf-8"))
        self.assertEqual(doc[True]["release"]["types"], ["published"])
        (job,) = doc["jobs"].values()
        self.assertIn("github.event.release.prerelease == false", job["if"])
        self.assertIn("select((.draft|not) and (.prerelease|not) and (.tag_name | test(", run_text(job))
        if not shutil.which("jq"):
            self.skipTest("jq unavailable")
        query = re.search(r"--jq '([^']*tag_name[^']*)'", run_text(job)).group(1)
        releases = [{"tag_name": tag, "draft": draft, "prerelease": prerelease}
                    for tag, draft, prerelease in [(TAG, False, False),
                                                  ("v31-20261001120000", True, False),
                                                  ("v32-20261002120000", False, True),
                                                  ("vectors-daas-p256-keyed-" + TAG, False, True)]]
        result = subprocess.run(["jq", "-r", query], input=json.dumps(releases),
                                text=True, capture_output=True, check=True)
        self.assertEqual([json.loads(line)["tagName"] for line in result.stdout.splitlines()], [TAG])


class Pins(unittest.TestCase):
    def test_a_family_never_takes_a_prefix_applications_read_segments_under(self):
        segments = ("vectors-qa491", "vectors-qa491-windows", "vectors-pardesqa491-windows", "vectors-daas-p256-windows")
        for _, prefix in CONFIGURED_FAMILIES:
            self.assertRegex(prefix, r"^vectors-[a-z0-9][a-z0-9-]*$")
            self.assertFalse([s for s in segments if f"{prefix}-{TAG}".startswith(f"{s}-")
                              or f"{s}-{TAG}".startswith(f"{prefix}-")])

    def test_each_family_has_a_whole_profile_of_its_own(self):
        script = '''HERE=$1; . "$HERE/pins.env"; . "$HERE/model_profiles.sh"
select_model_profile daas-p256-e4l8-v2 || exit 1
for key in "${MODEL_PIN_KEYS[@]}"; do echo "$key=${!key}"; done
select_model_profile meivin-qa491-onnx; echo "none: $? ${PASSAGE_PACKAGE_CHECKSUM:-}"
'''
        p = subprocess.run(["bash", "-c", script, "profiles", str(HERE)], capture_output=True, text=True, check=True)
        *values, none = p.stdout.splitlines()
        self.assertEqual(dict(v.split("=", 1) for v in values).items() - DAAS_PIN.items(), set())
        self.assertEqual(none, "none: 64 ")   # and the last family's pins are not left behind
        self.assertIn("for meivin-qa491-onnx", p.stderr)

    def test_the_sidecar_and_the_models_are_pinned(self):
        self.assertEqual(PIN["SIDECAR_REPO"], "Otzaria/SeforimSemanticSearch")
        self.assertRegex(PIN["SIDECAR_REV"], r"^[0-9a-f]{40}$")
        for key in ("PASSAGE_PACKAGE_CHECKSUM", "QUERY_PACKAGE_CHECKSUM"):
            self.assertRegex(DAAS_PIN[key], r"^[0-9a-f]{64}$")
        self.assertEqual((DAAS_PIN["MODEL_REPO"], DAAS_PIN["MODEL_REVISION"]), ("github:Otzaria/SeforimSemanticSearch", "model-daas-p256-e4l8-v2"))
        self.assertEqual((DAAS_PIN["PASSAGE_QUANTIZATION"], DAAS_PIN["MODEL_GRAPH"], DAAS_PIN["QUERY_GRAPH"]), ("fp32", "document.fp32.onnx", "model.onnx"))

    def test_every_pinned_rotation_is_committed_at_its_digest(self):
        for entry in PIN["ROTATIONS"].strip('"').split():
            family, digest = entry.split("=")
            self.assertEqual(hashlib.sha256((HERE / "rotation" / f"{family}.bin").read_bytes()).hexdigest(), digest)

    def test_the_pinned_families(self):
        self.assertEqual(CONFIGURED_FAMILIES, [("daas-p256-e4l8-v2", "vectors-daas-p256-keyed")])

    def test_a_plan_the_gpu_worker_gets_can_always_be_certified(self):
        # the GPU worker's parity certificate needs 1,000 samples, 41 of them golden: a plan of fewer
        # than 959 texts can never have one, so everything below CPU_EMBED_MAX goes to the CPU
        self.assertGreaterEqual(int(PIN["CPU_EMBED_MAX"]), 1000)
        self.assertGreaterEqual(int(PIN["CPU_PROCESSES"]), 1)
        self.assertGreaterEqual(int(PIN["CPU_THREADS"]), 1)

    def test_the_sidecar_cli_is_built_able_to_embed(self):
        # embed-shard needs a real inference backend; a default build of the sidecar has none
        line = next(l for l in BOOTSTRAP.read_text().splitlines() if l.startswith("build_bin otzaria-semantic-search "))
        self.assertIn("--features onnx-backend", line)


# The release as the API returns it, for the stub gh and the stub curl: its assets, with no
# digest under NO_DIGEST and no published_at under NO_PUBLISHED_AT.
RELEASE_JSON = r"""
release_json() {
  local f digest
  for f in "$ASSETS/$1"/*; do
    digest=""; [ -n "${NO_DIGEST:-}" ] || digest="sha256:$(sha256sum < "$f" | cut -d' ' -f1)"
    jq -n --arg name "$(basename "$f")" --argjson size "$(stat -c %s "$f")" --arg digest "$digest" \
      '{name: $name, size: $size, digest: (if $digest == "" then null else $digest end)}'
  done | jq -s --arg tag "$1" --arg at "${NO_PUBLISHED_AT:+none}" \
    '{tag_name: $tag, assets: .} + (if $at == "" then {published_at: "2026-09-30T21:38:29Z"} else {} end)'
}
"""

STUB_GH = "#!/usr/bin/env bash\nexec " + shlex.quote(sys.executable) + " " + shlex.quote(str(HERE / "test_vectors_fake_gh.py")) + ' "$@"\n'

# The anonymous path (gh unauthenticated), as GitHub and curl answer it: an asset URL is a 302
# only -L follows; an HTTP error (CURL_FAIL=api: the API's) exits 22 under -f, else saves its body.
STUB_CURL = r"""#!/usr/bin/env bash
""" + RELEASE_JSON + r"""echo "curl $*" >> "$CALLS"
out=/dev/stdout; url=""; opts=""
while [ $# -gt 0 ]; do case "$1" in -o) out=$2; shift 2;; --retry|--retry-delay) shift 2;; --*) shift;;
  -*) opts=$opts${1#-}; shift;; *) url=$1; shift;; esac; done
has() { case "$opts" in *"$1"*) return 0;; esac; return 1; }
http_error() {
  if has f; then { has S || ! has s; } && echo "curl: (22) The requested URL returned error: 404" >&2; exit 22; fi
  echo '{"message":"Not Found","status":"404"}' > "$out"
}
case "$url" in
  https://api.github.com/repos/*/releases/tags/*)
    if [ "${CURL_FAIL:-}" = api ]; then http_error; else release_json "${url##*/}" > "$out"; fi ;;
  https://github.com/*/releases/download/*)
    asset="$ASSETS/${url#*/releases/download/}"
    if [ ! -f "$asset" ]; then http_error
    elif has L; then cp "$asset" "$out"
    else : > "$out"; fi ;;
  *) echo "stub curl: $url" >&2; exit 90 ;;
esac
"""

# The engine's build-plan: the driver's probe of the recipe, the key file, and the plan under the
# identity plan_identity.py computes.
STUB_BUILD_PLAN = r"""#!/usr/bin/env bash
arg() { local wanted=$1; shift; while [ $# -gt 0 ]; do [ "$1" != "$wanted" ] || { echo "$2"; return; }; shift; done; }
if [ "$1" = --keys-only ]; then
  echo "build-plan $*" >> "$CALLS"
  [ -z "${FAIL_KEYS:-}" ] || exit 7
  echo keys > "$(arg --keys "$@")"; exit
fi
out=$(arg --out "$@"); model=$(arg --model "$@"); warehouse=$(arg --warehouse "$@"); db=$(arg --seforim-db "$@")
# the recipe is checked before anything is opened: past it, the probe has no warehouse
[ -z "${UNKNOWN_RECIPE:-}" ] || { echo "Error: the model's chunking_identity is 1" >&2; exit 1; }
[[ "$out" != */.none ]] || { echo "Error: could not open the warehouse: $warehouse" >&2; exit 1; }
echo "build-plan $*" >> "$CALLS"
echo "plan-work $(cd "${out%/*}/.." && ls -A | tr '\n' ' ')" >> "$CALLS"
[ -s "$db" ] || { echo "Error: could not open the library database: $db" >&2; exit 1; }
if [ -n "$warehouse" ] && [ ! -f "$warehouse/warehouse.json" ]; then echo "Error: could not open the warehouse: $warehouse" >&2; exit 1; fi
previous=$(arg --previous-ledger "$@"); prev_version=null   # the only ledger in its directory
if [ -n "$previous" ]; then
  prev_version=$(jq -e .library_version "$previous"/ledger-v*.manifest.json) || { echo "Error: could not open the previous ledger: $previous" >&2; exit 1; }
fi
# it trusts the warehouse's index unverified: a bad one (index.fault) hides about half the library's vectors
[ -z "$warehouse" ] || [ ! -f "$warehouse/index.fault" ] || TO_EMBED=3173793
mkdir -p "$out"
: > "$out/embed.jsonl"
cp "$model" "$out/model.json"   # what the stub assemble computes the identity from
jq --argjson n "${TO_EMBED:-0}" '{format:"otzaria-embed-plan",version:2,records:$n,plan_sha256:("a"*64),passage_package:(.query_packages[] | select(.quantization == "fp32"))}' \
  "$model" > "$out/embed-manifest.json"
"$REAL_PYTHON" "$SCRIPTS/plan_identity.py" --model "$model" --passage-quantization "$(arg --passage-quantization "$@")" \
  | jq --arg tag "${PLAN_TAG:-v30-20260930165019}" --argjson prev "$prev_version" --arg other "${ANOTHER_IDENTITY:-}" \
  '{format:"otzaria-vector-plan",version:1,identity:.identity,library_release_tag:$tag,
    previous:(if $prev == null then null else {library_version:$prev} end),parity:{checked:0,mismatches:0},counts:{records:9}}
    | if $other == "" then . else .identity.text.line_text_version = 5 end' > "$out/plan-manifest.json"
printf 'records\n' > "$out/records.bin"
printf '[]\n' > "$out/books.json"
: > "$out/tombstones.bin"
"""

STUB_KEY_DELTA = r"""#!/usr/bin/env bash
echo "key-delta $*" >> "$CALLS"
case "$1" in
  simulate-device) set=$2; [ ! -e "$set" ] || exit 9; shift 2
    for r in "$@"; do [ -f "$r/release.json" ] && [ -f "$r/segment.oxv" ] || exit 8; done; mkdir "$set" ;;
  extras) out=""; set=""
    while [ $# -gt 0 ]; do [ "$1" != --out ] || out=$2; [ "$1" != --set ] || set=$2; shift; done
    [ -d "$set" ] || exit 6; echo extras > "$out" ;;
  extras-delta) echo delta > "$4" ;;
  delta|apply) cp "$3" "$4" ;;
esac
"""

# The sidecar's IVF tools, by the file they are installed as.
STUB_IVF_TOOLS = {"build_ivf.py": """
import sys, uuid
from pathlib import Path
a = sys.argv[1:]
assert '--warehouse' in a and ('--no-residual' in a) != ('--base-index' in a), a
seg = Path(a[a.index('--segment') + 1])
for ext in ('.ivf.faiss', '.ivf.json'): seg.with_suffix(ext).write_text('{"build": "%s"}' % uuid.uuid4())
""", "retrain_ivf.py": """
import os, sys
from pathlib import Path
a = sys.argv[1:]
if a[0] == 'release':
    assert '--keys' in a and Path(a[a.index('--extras') + 1]).is_file(), a
    out = Path(a[a.index('--out-dir') + 1]); out.mkdir()
    v = int(Path(a[a.index('--keys') + 1]).stem[1:]); rid = 'ab' * 16
    for ext in ('retrain.json', 'centroids.f32', 'assign.u16', 'quantizer.ivf.faiss'): (out / f'{rid}.{ext}').write_text(ext)
    (out / f'{rid}.quantizer.ivf.json').write_text('{"segment": {"to_library_version": %d}}' % v)
print('{"retrain": %s}' % ('true' if os.environ.get('RETRAIN') else 'false'))
"""}

STUB_CLI = r"""#!/usr/bin/env bash
echo "cli $*" >> "$CALLS"
sub=$1; shift
out=""; files=(); verify=""; warehouse=""; create=""; model=""; shards=(); repair=""; plan=""
kind=""; previous=""; prevver=""; keep=""; codec=""; rotation=""; threshold=""; report=""; release=""
while [ $# -gt 0 ]; do case "$1" in
  --codec) codec=$2; shift 2;; --rotation) rotation=$2; shift 2;; --alias-threshold) threshold=$2; shift 2;;
  --kind) kind=$2; shift 2;; --previous) previous=$2; shift 2;; --previous-version) prevver=$2; shift 2;; --keep-epoch) keep=1; shift;;
  --out) out=$2; shift 2;; --plan) plan=$2; shift 2;; --files) files+=("$2"); shift 2;; --verify) verify=1; shift;;
  --report) report=$2; shift 2;;
  --release) release=$2; shift 2;; --index) index=$2; shift 2;;
  --warehouse) warehouse=$2; shift 2;; --create) create=1; shift;; --model) model=$2; shift 2;;
  --shards) shards+=("$2"); shift 2;; --processes) processes=$2; shift 2;; --repair) repair=1; shift;; *) shift;; esac; done
# as the sidecar does: --create makes a missing warehouse for --model; everything else needs one
need_warehouse() { [ -f "$warehouse/warehouse.json" ] || { echo "Could not open the warehouse $warehouse" >&2; exit 1; }; }
# and verifies it first: data.fault stands for a batch that fails its digests (never repaired),
# index.fault for an index that is not keys.bin's (rebuilt by an add or by --repair)
verified() {  # <repairs, or "">
  need_warehouse; rebuilt=""
  if [ -f "$warehouse/data.fault" ]; then
    echo "The warehouse failed its check: warehouse $warehouse: batch 2: vectors.f32 does not hash to its digest; data that fails its digest is not repaired: restore the warehouse from a copy, or move it aside and the next build embeds every text again" >&2; exit 1
  fi
  [ -f "$warehouse/index.fault" ] || return 0
  [ -n "$1" ] || { echo "The warehouse failed its check: warehouse $warehouse: index.bin is not the index of keys.bin; the keys are sound, so adding to the warehouse, or warehouse-verify --repair, rebuilds the index from them" >&2; exit 1; }
  rm "$warehouse/index.fault"; rebuilt=1
}
case "$sub" in
  estimate)
    # Synthetic 2-dimensional vectors keep large logical record-count tests
    # cheap. Follow schema v1's actual conservative sizing relationships; this
    # forecasts the fixture's counts without allocating forecast-sized files.
    result=$("${REAL_PYTHON:-python3}" - "$plan" "$codec" <<'PY'
import json,sys
from pathlib import Path
plan,codec=sys.argv[1:]
records=json.loads((Path(plan)/'embed-manifest.json').read_text())['records']
dimension=2; slots=max(9,records)
# The 9-record assembled fixture is the minimum. Larger logical plans include
# one occurrence per slot, one synthetic book and a 16-byte book name.
metadata=slots*(12+2*32+12)+48+16
payload=slots*(dimension*4+32+4+4+1)+metadata
base=4096+payload+32*4095+4*((payload+(1<<20)-1)//(1<<20)+32)
ledger=slots*128+128+16+4096
shards=records*(dimension*4+32)
print(json.dumps({'schema_version':1,'codec':codec or 'i8-sym-vec','dimension':dimension,
    'slots_lower':slots,'slots_upper':slots,'base_lower_bytes':4096+slots*(dimension+32+4+4),
    'base_upper_bytes':base,'max_base_bytes':1<<30,'verdict':'fits_upper_bound',
    'vectors_to_embed':records,'shard_bytes':shards,'warehouse_append_bytes':shards+records*40,
    'assembly_additional_upper_bytes':3*base+2*ledger}))
PY
)
    [ -z "$report" ] || echo "$result" > "$report"
    echo "$result" ;;
  warehouse-verify)
    verified "$repair"
    echo "Verified:        9 record(s) in 2 batch(es), 9216 bytes re-hashed"
    [ -z "$rebuilt" ] || echo "Index rebuilt:   index.bin is not the index of keys.bin"
    echo "Took:            0.0 s" ;;
  fit-rotation)
    need_warehouse
    echo "rotation fitted on $warehouse" > "$out"
    echo "=== Fitted rot192-i8i4 ==="
    echo "Epoch SHA-256:   ${FIT_PRINTS:-$(sha256sum < "$out" | cut -d' ' -f1)}" ;;
  embed-shard)
    # as the sidecar does: one shard in --out, or with --processes P one per process in shard-NNN
    echo "cli-env OTZARIA_ONNX_RUNTIME=${OTZARIA_ONNX_RUNTIME:-}" >> "$CALLS"
    p=${processes:-1}; [ "$p" -le "${TO_EMBED:-1}" ] || p=${TO_EMBED:-1}
    for i in $(seq 0 $((p - 1))); do
      d=$out; [ "${processes:-1}" -le 1 ] || d=$out/$(printf 'shard-%03d' "$i")
      mkdir -p "$d"; for f in vectors.f32 keys.bin shard-manifest.json; do : > "$d/$f"; done
    done ;;
  warehouse-add)
    if [ -n "$create" ] && [ ! -f "$warehouse/warehouse.json" ]; then
      [ -f "$model" ] || { echo "--create needs --model" >&2; exit 1; }
      mkdir -p "$warehouse"; echo '{"format":"otzaria-vector-warehouse","version":1,"identity":{},"records":0,"batches":[]}' > "$warehouse/warehouse.json"
    fi
    found=$(for s in "${shards[@]}"; do find "$s" -name shard-manifest.json; done | wc -l)
    [ "$found" -gt 0 ] || { echo "Nothing to add: no shard-manifest.json under --shards" >&2; exit 1; }
    verified 1 ;;
  assemble)
    verified ""
    # as the sidecar does: a delta, or a base that keeps the epoch, needs the previous ledger, and
    # its G8 assembles again with it; a delta's plan was split against that ledger
    if [ -n "$previous" ]; then
      jq -e --argjson v "${prevver:-0}" '.library_version == $v' "$previous/ledger-v${prevver}.manifest.json" >/dev/null \
        || { echo "Could not open the previous ledger" >&2; exit 1; }
    fi
    if [ -n "$verify" ] && [ -z "$kind" ]; then
      if [ -z "$previous" ] && jq -e '.kind == "delta" or .keptEpoch' "$out/release.json" >/dev/null; then
        echo '{"gates":[{"gate":"G8","passed":false}]}' > "$out/gates.json"; exit 2
      fi
      # G7_FAIL: a delta past its share of its base, and no other gate failed
      if [ -n "${G7_FAIL:-}" ] && jq -e '.kind == "delta"' "$out/release.json" >/dev/null; then
        echo '{"gates":[{"gate":"G1","passed":true},{"gate":"G7","passed":false,"detail":"publish a base"}]}' > "$out/gates.json"; exit 2
      fi
      echo '{"gates":"stub"}' > "$out/gates.json"
      if jq -e '.kind == "delta"' "$out/release.json" >/dev/null; then exit "${DELTA_VERIFY_EXIT:-${VERIFY_EXIT:-0}}"; fi
      exit "${VERIFY_EXIT:-0}"
    fi
    [ "$kind" != delta ] || [ -z "${DELTA_ASSEMBLY_FAILS:-}" ] || { echo "Assembly failed: the ledger of v29 is for identity 0" >&2; exit 1; }
    if [ "$kind" = delta ] || [ -n "$keep" ]; then
      [ -n "$previous" ] || { echo "Assembly failed: a delta is assembled against the previous ledger" >&2; exit 1; }
    fi
    if [ "$kind" = delta ]; then
      [ "$(jq -r '.previous.library_version' "$plan/plan-manifest.json")" = "$prevver" ] || { echo "Assembly failed: the plan was split against another ledger" >&2; exit 1; }
    fi
    # the epoch: the previous ledger's for a delta or --keep-epoch, else --codec's (a rotation for rot192-i8i4)
    if [ "$kind" = delta ] || [ -n "$keep" ]; then
      epoch=$(jq -c .codec "$previous/ledger-v${prevver}.manifest.json")
      chain=$(jq -r '.alias_threshold // ""' "$previous/ledger-v${prevver}.manifest.json")
      if [ "$kind" = delta ] && [ -n "$threshold" ] && [ "$threshold" != "$chain" ]; then echo "Assembly failed: a new threshold starts with a base" >&2; exit 1; fi
      [ "$kind" != delta ] || threshold=$chain
    elif [ "${codec:-i8-sym-vec}" = rot192-i8i4 ]; then
      [ -f "$rotation" ] || { echo "--codec rot192-i8i4 needs --rotation" >&2; exit 1; }
      epoch=$(jq -cn --arg sha "$(sha256sum < "$rotation" | cut -d' ' -f1)" '{name: "rot192-i8i4", params_sha256: $sha}')
    else
      [ -z "$rotation" ] || { echo "--rotation is for --codec rot192-i8i4" >&2; exit 1; }
      epoch=$(jq -cn --arg name "${codec:-i8-sym-vec}" '{name: $name, params_sha256: ("stub-" + $name)}')
    fi
    if [ -n "$threshold" ] && [ "$(echo "$epoch" | jq -r .name)" != rot192-i8i4 ]; then
      echo "Assembly failed: a short line shares a neighbour's vector only in segment format 3 (rot192-i8i4)" >&2; exit 1
    fi
    mkdir -p "$out"; head -c 3000 /dev/urandom > "$out/segment.oxv"
    # the family's identity in the epoch's codec
    identity=$("$REAL_PYTHON" "$SCRIPTS/plan_identity.py" --model "$plan/model.json" --passage-quantization fp32 --codec "$(echo "$epoch" | jq -r .name)")
    [ -z "${RELEASE_IDENTITY:-}" ] || identity=$RELEASE_IDENTITY
    jq -n --arg kind "${kind:-base}" --argjson from "${prevver:-0}" \
      --argjson identity "$identity" --arg params "$(echo "$epoch" | jq -r .params_sha256)" \
      --arg package "$(jq -r .passage_package.checksum "$plan/embed-manifest.json")" \
      --arg segment "$(sha256sum < "$out/segment.oxv" | cut -d' ' -f1)" --argjson keep "${keep:-false}" \
      '{format:"otzaria-vectors-release",formatVersion:1,identity:$identity.identity,identityDigest:$identity.identityDigest,kind:$kind,
        fromLibraryVersion:(if $kind == "delta" then $from else 0 end),toLibraryVersion:30,libraryReleaseTag:"v30-20260930165019",
        segmentId:($segment[0:32]),packageDigest:$package,codecParamsSha256:(if ($params|length)==64 then $params else ("c"*64) end),
        provenance:{passage_package:{checksum:$package}},segment:{sha256:$segment,size:3000},counts:{slots:9,tombstones:0,foreign:0}}
        + (if $keep == 1 then {keptEpoch:true} else {} end)' > "$out/release.json"
    for f in ledger-v30.keys pairs-v30.bin; do echo "$f" > "$out/$f"; done
    jq -n --arg package "$(jq -r .passage_package.checksum "$plan/embed-manifest.json")" --argjson since "$([ "$kind" = delta ] && echo 777 || echo 0)" --argjson codec "$epoch" --arg threshold "$threshold" \
      '{library_version: 30, passage_package: {checksum: $package}, deltas_since_base: $since,
        codec: $codec, alias_threshold: (if $threshold == "" then null else ($threshold | tonumber) end)}' \
      > "$out/ledger-v30.manifest.json"
    if [ "$(jq -r .chunking_identity "$plan/model.json")" = 320260894818558297 ]; then
      echo 'windowed occurrence metadata' > "$out/occurrences-v30.bin"
    fi
    if [ -n "$verify" ]; then
      if [ -n "${G7_FAIL:-}" ] && [ "$kind" = delta ]; then
        echo '{"gates":[{"gate":"G1","passed":true},{"gate":"G7","passed":false,"detail":"publish a base"}]}' > "$out/gates.json"; exit 2
      fi
      jq -n --arg id "$(jq -r .segmentId "$out/release.json")" \
        '{segmentId:$id,gates:["G1","G5","G7","G8","G9","G10"]|map({gate:.,passed:true,status:"passed"})}' > "$out/gates.json"
      if [ "$kind" = delta ]; then exit "${DELTA_VERIFY_EXIT:-${VERIFY_EXIT:-0}}"; fi
      exit "${VERIFY_EXIT:-0}"
    fi ;;
  release-files)
    for f in "${files[@]}"; do [ -f "$f" ] || { echo "Could not read release file $f" >&2; exit 1; }; done
    jq -cn --args '$ARGS.positional' "${files[@]}" >> "$RELEASE_FILE_ARGS"
    "${REAL_PYTHON:-python3}" - "$release" "$out" "${files[@]}" <<'PY'
import hashlib,json,sys
from pathlib import Path
release,out,*files=sys.argv[1:]
document=json.loads(Path(release).read_text())
data=document['ivf']['index'] if 'ivf' in document else document['segment']   # as release-files names the packed file
document['files']=[{'file':Path(p).name,'compression':'zstd','size':Path(p).stat().st_size,
    'sha256':hashlib.sha256(Path(p).read_bytes()).hexdigest(),
    'uncompressedSha256':data['sha256'],'uncompressedSize':data['size']} for p in files]
Path(out).write_text(json.dumps(document,sort_keys=True))
PY
    echo "=== stem ==="; echo "Manifest SHA-256 $(sha256sum < "$out" | cut -d' ' -f1)" ;;
  release-ivf) jq --arg sha "$(sha256sum < "$index" | cut -d' ' -f1)" --argjson size "$(stat -c %s "$index")" \
      '. + {ivf: {index: {size: $size, sha256: $sha}, nlist: 8}}' "$release" > "$out" ;;
  *) echo "stub cli: $sub" >&2; exit 90 ;;
esac
"""

STUB_PY = r"""#!/usr/bin/env bash
echo "py $*" >> "$CALLS"
script=$1; shift
case "$script" in */build_ivf.py|*/retrain_ivf.py) exec "${REAL_PYTHON:-python3}" "$script" "$@";; esac
case "$script" in */ivf_check.py) echo '{"self_hit_rate": 1.0}'; exit 0;; esac
# keyed_gates.py exits 1 for a gate that failed, and 2 for inputs that do not read. A set of GATES_FAIL_FROM
# releases or more fails, as every set of GATES_FAIL_FOR's family does; one of GATES_ERROR releases ends with GATES_EXIT.
if [[ "$script" = */keyed_gates.py ]]; then
  report=""; releases=0; last=""; work=""; family=""
  for ((i=1; i<=$#; i++)); do j=$((i+1)); k=$((i+2))
    case "${!i}" in --report) report=${!j};; --work) work=${!j};; --model-identity) family=${!j};;
      --release) releases=$((releases+1)); last=${!j}; [ -f "${!k}" ] || exit 2;;
      --keys|--extras|--extras-delta|--retrain|--query-model|--seforim-db) [ -f "${!j}" ] || exit 2;; esac
  done
  echo "gates-env TMPDIR=${TMPDIR:-}" >> "$CALLS"
  [ "$releases" != "${GATES_ERROR:-}" ] || exit "${GATES_EXIT:-2}"
  mkdir -p "$work"
  passed=true; [ "$releases" -lt "${GATES_FAIL_FROM:-99}" ] || passed=false
  [[ "$family" != */"${GATES_FAIL_FOR:-none}"/* ]] || passed=false
  jq -n --argjson passed $passed --argjson segments $releases --slurpfile m "$last" '{tool: "keyed_gates", reportVersion: 1, passed: $passed, skipped: [],
    set: {identityDigest: $m[0].identityDigest, libraryVersion: 30, libraryReleaseTag: $m[0].libraryReleaseTag, segments: $segments, slotsDead: 0, slotsLive: 9},
    gates: [{gate: "G3", status: "passed"}, {gate: "G4", status: "passed"}, {gate: "G6", status: (if $passed then "passed" else "failed" end),
      metrics: {queries: 2000, recallAt10: 0.991, recallAt50: 0.987, minRecallAt10: 0.98, minRecallAt50: 0.98}}]}' > "$report"
  [ $passed = true ]; exit
fi
case "$script" in */worker_policy.py|*/shard_jobs.py|*/embed_worker.py)
  # Logical large-corpus orchestration only. Real cryptographic shard/job and
  # interruption recovery is covered with actual small records in worker tests.
  exec "${REAL_PYTHON:-python3}" - "$script" "$@" <<'PY'
import hashlib,json,os,sys
from pathlib import Path
script,*args=sys.argv[1:]
def flag(name,default=None):
    return args[args.index(name)+1] if name in args else default
plan=Path(flag('--plan'))
manifest=json.loads((plan/'embed-manifest.json').read_text())
if script.endswith('worker_policy.py'):
    backend='cpu' if manifest['records']<int(flag('--cpu-limit','50000')) else 'gpu'
    print(json.dumps({'backend':backend,'measured':False,'reason':'test fixture threshold'}))
elif script.endswith('shard_jobs.py'):
    root=Path(flag('--shards')); root.mkdir(parents=True,exist_ok=True)
    window=int(flag('--window')); pilot=int(flag('--pilot-records','0')); jobs=[]; completed=0; intervals=[]
    for path in sorted(root.glob('*/shard-manifest.json')):
        value=json.loads(path.read_text())
        if value.get('plan_sha256')!=manifest['plan_sha256']: raise SystemExit('fixture shard belongs to another plan')
        for filename in ('vectors.f32','keys.bin'):
            if not (path.parent/filename).is_file(): raise SystemExit('fixture committed shard file missing')
        start=value['skip']; end=start+value['records']; intervals.append((start,end)); completed+=value['records']
    at=0; number=0
    for start,end in sorted(intervals)+[(manifest['records'],manifest['records'])]:
        if start<at: raise SystemExit('overlapping fixture shard intervals')
        while at<start:
            while (root/f's{number:03d}').exists(): number+=1
            take=min(window,start-at) if start!=manifest['records'] else window
            if pilot and completed==0 and at==0: take=min(take,pilot)
            jobs.append({'out':str(root/f's{number:03d}'),'skip':at,'take':take})
            at+=min(take,start-at); number+=1
        at=end
    result={'format':'otzaria-embed-jobs','version':1,'plan_sha256':manifest['plan_sha256'],
            'completed_records':completed,'jobs':jobs,'space_checks':[],'verified_shards':len(intervals),
            'preserved_partial_directories':[]}
    Path(flag('--out')).write_text(json.dumps(result)); print(json.dumps(result))
else:
    jobs_file=flag('--shard-jobs')
    queue=json.loads(Path(jobs_file).read_text()) if jobs_file else None
    jobs=queue['jobs'] if queue else [{'out':flag('--out'),'skip':int(flag('--skip','0')),'take':int(flag('--take',str(manifest['records'])))}]
    for number,job in enumerate(jobs):
        with open(os.environ['CALLS'],'a') as log: log.write(f"fixture-inference {job['skip']} {job['take']}\n")
        path=Path(job['out']); path.mkdir(parents=True,exist_ok=True)
        for name in ('vectors.f32','keys.bin'): (path/name).write_bytes(b'fixture')
        value={**job,'records':min(job['take'],manifest['records']-job['skip']),'plan_sha256':manifest['plan_sha256']}
        (path/'shard-manifest.json').write_text(json.dumps(value))
        if os.environ.get('WORKER_FAIL_AFTER_SHARD')==str(number+1): raise SystemExit(73)
    metrics=flag('--timings-json')
    if metrics: Path(metrics).write_text(json.dumps({'completed_shards':len(jobs)}))
PY
  ;;
esac
out=""; cache=""; checksum=""; graph=""
while [ $# -gt 0 ]; do case "$1" in --out) out=$2; shift 2;; --cache) cache=$2; shift 2;;
  --checksum) checksum=$2; shift 2;; --graph) graph=$2; shift 2;; *) shift;; esac; done
case "$script" in
  */model_package.py)   # fetch: the verified package's directory on stdout
    mkdir -p "$cache/$checksum"; : > "$cache/$checksum/$graph"; echo "$cache/$checksum" ;;
  *)                    # the GPU worker: a shard in --out
    mkdir -p "$out"; for f in vectors.f32 keys.bin shard-manifest.json; do : > "$out/$f"; done ;;
esac
"""

STUB_ZSTD = r"""#!/usr/bin/env bash
echo "zstd $*" >> "$CALLS"
# ZSTD_FAIL fails the database's streaming decode.
if [ "$1" = "-dc" ]; then case " $* " in *" --memory=2048MB "*) [ -z "${ZSTD_FAIL:-}" ] || exit 1 ;; esac; cat; exit 0; fi
in=""; out=""; while [ $# -gt 0 ]; do case "$1" in -o) out=$2; shift 2;; -*) shift;; *) in=$1; shift;; esac; done
if [ -n "$out" ]; then cp "$in" "$out"
elif [ -n "$in" ]; then cat "$in"
else cat; fi
"""

# df -Pk answering DF_FREE_KB's values in turn (DF_COUNT counts the calls)
STUB_DF = r"""#!/usr/bin/env bash
if [ -n "${VECTORS_HOST_FREE_PATH:-}" ] && [ "${!#}" = "$VECTORS_HOST_FREE_PATH" ]; then
  echo "Filesystem 1024-blocks Used Available Capacity Mounted on"
  echo "host 999999999 1 ${HOST_FREE_KB:-999999999} 1% $VECTORS_HOST_FREE_PATH"; exit 0
fi
n=$(cat "$DF_COUNT" 2>/dev/null || echo 0); n=$((n + 1)); echo "$n" > "$DF_COUNT"
set -- $DF_FREE_KB; shift $((n - 1)) 2>/dev/null || set --
echo "Filesystem 1024-blocks Used Available Capacity Mounted on"
echo "stub 1 1 ${1:-0} 1% /"
"""


@unittest.skipUnless(linux_tools(), "needs bash, jq, sha256sum, split, flock, tar and GNU stat")
class Driver(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        r = Path(self.tmp.name)
        self.root, self.calls = r, r / "calls.log"
        (r / "bin").mkdir()
        (r / "net").mkdir()   # on PATH, so no test reaches the network
        for path, body in ((r / "bin" / "gh", STUB_GH), (r / "bin" / "build-plan", STUB_BUILD_PLAN), (r / "bin" / "cli", STUB_CLI),
                           (r / "bin" / "key-delta", STUB_KEY_DELTA), (r / "bin" / "py", STUB_PY), (r / "bin" / "zstd", STUB_ZSTD),
                           (r / "net" / "curl", STUB_CURL)):
            path.write_text(body)
            path.chmod(path.stat().st_mode | stat.S_IEXEC)
        self.ivf_tools = r / "ivf"
        self.ivf_tools.mkdir()
        for name, body in STUB_IVF_TOOLS.items():
            (self.ivf_tools / name).write_text(body)
        (r / "bundled").write_text("stub\n")
        # a release: its full DB, and the provenance of its index, which is held to the DB's digest
        assets = r / "assets" / TAG
        assets.mkdir(parents=True)
        db = b"a stand-in for the release's full database"
        self.db_bytes = db
        (assets / "seforim-schema6.db.zst").write_bytes(db)
        self.db_sha = hashlib.sha256(db).hexdigest()
        self.provenance = assets / "otzaria-library-index.provenance.json"
        self.write_provenance()
        self.state = r / "state"
        (self.state / "bin").mkdir(parents=True)
        for name, model in MODELS.items():
            family = self.state / "bin" / "families" / name
            family.mkdir(parents=True)
            (family / "model.json").write_text(json.dumps(model))
            (family / "chunking.json").write_text(json.dumps({"chunking_version": 2}))
        # a runner that has built before: the warehouse of each passage package
        self.warehouse = self.state / "warehouse" / "fp32-4a4a2ae8"
        self.warehouse_manifest = json.dumps({"format": "otzaria-vector-warehouse", "version": 1,
                                               "identity": {}, "records": 0, "batches": []})
        for warehouse in (self.warehouse, self.state / "warehouse" / "fp32-42ef8fd6"):
            warehouse.mkdir(parents=True)
            (warehouse / "warehouse.json").write_text(self.warehouse_manifest)
        self.ort = self.state / "venv/lib/python3.12/site-packages/onnxruntime/capi/libonnxruntime.so.1.28.0"
        self.ort.parent.mkdir(parents=True)
        self.ort.write_bytes(b"")

    def tearDown(self):
        self.tmp.cleanup()

    def write_provenance(self, **changes):
        """The index provenance (build-library-index.yml), of an application that requires every family; a change to None drops the field."""
        prefixes = dict(FAMILIES + CONFIGURED_FAMILIES)
        prov = {"schemaVersion": 1, "libraryReleaseTag": TAG, "channel": "released", "seforimDbZstSha256": self.db_sha,
                "indexFormat": "otzaria_search", "indexSchemaVersion": "tantivy23", "lineTextVersion": 4,
                "indexArchive": "otzaria-library-index.tar.zst", "indexArchiveSha256": "9" * 64,
                "indexUncompressedBytes": 1, "seforimDbUncompressedBytes": len(self.db_bytes),
                "catalogueBooks": 7803, "indexSegments": 11, "searchEngineVersion": "0.3.4",
                "requiredSemanticModels": list(MODELS),
                "semanticModels": {name: {"familyId": model["family_id"], "chunkingIdentity": str(model["chunking_identity"]),
                                          "releasePrefix": prefixes[name] + "-"} for name, model in MODELS.items()},
                "otzaria": {"repository": "Otzaria/otzaria", "ref": "dev", "sha": "d" * 40, "runId": None},
                "builtBy": {"repository": "Otzaria/SeforimLibrary", "runId": "36780724734"},
                "builtAt": "2026-09-30T22:37:59Z"}
        for key, value in changes.items():
            if value is None:
                prov.pop(key)
            else:
                prov[key] = value
        self.provenance.write_text(json.dumps(prov))

    def run_driver(self, mode="dry-run", tag=TAG, args=(), driver=None, all_families=False, **env):
        driver = driver or self.unpinned_driver()
        if "--family" not in args and not all_families:
            args = (*args, "--family", FIRST, "--family", WINDOWS)
        e = dict(os.environ, CALLS=str(self.calls), ASSETS=str(self.root / "assets"), UPLOADED=str(self.root / "uploaded.tsv"),
                 RELEASE_FILE_ARGS=str(self.root / "release-file-args.json"),
                 OTZARIA_SEMANTIC_CLI=str(self.root / "bin" / "cli"), BUILD_PLAN=str(self.root / "bin" / "build-plan"),
                 VECTOR_PYTHON=str(self.root / "bin" / "py"), GH=str(self.root / "bin" / "gh"), ZSTD=str(self.root / "bin" / "zstd"),
                 KEY_DELTA=str(self.root / "bin" / "key-delta"), IVF_TOOLS=str(self.ivf_tools),
                 BUNDLED_FAMILIES=str(self.root / "bundled"), REAL_PYTHON=sys.executable, SCRIPTS=str(HERE),
                 VECTORS_CAPACITY_RESERVE_GIB="0", VECTORS_OVERLAP_UPLOADS="false",
                 VECTORS_PILOT_RECORDS="0",
                 OTZARIA_HF_TOKEN="hf_s3cr3t", GITHUB_ACTIONS="", INPUT_CACHE_DIR=str(self.root / "input-cache"),
                 PATH=str(self.root / "net") + os.pathsep + os.environ["PATH"])
        e.update({k: str(v) for k, v in env.items()})
        p = subprocess.run(["bash", str(driver), "--tag", tag, "--mode", mode, "--state", str(self.state), "--repo", "o/r",
                            *args], capture_output=True, text=True, env=e)
        calls = self.calls.read_text().splitlines() if self.calls.exists() else []
        self.assertNotIn("hf_s3cr3t", p.stdout + p.stderr)
        return p, calls

    def index_of(self, calls, needle):
        return next(i for i, c in enumerate(calls) if needle in c)

    def reset_execution(self, *, ledger=False):
        """Start an independent scenario explicitly; ordinary run_driver preserves recovery state."""
        shutil.rmtree(self.state / "work", ignore_errors=True)
        shutil.rmtree(self.root / "uploaded.tsv.d", ignore_errors=True)
        if ledger:
            for kept in ("ledger", "ledger-keyed", "keys", "ivf"):
                shutil.rmtree(self.state / kept, ignore_errors=True)
        for path in [self.calls, self.root / "uploaded.tsv", self.root / "release-file-args.json",
                     *self.root.glob("uploaded.tsv.notes.*")]:
            path.unlink(missing_ok=True)

    def model(self, name):
        return self.state / "bin" / "families" / name / "model.json"

    def install_host_df_stub(self):
        df = self.root / "net/df"
        df.write_text(STUB_DF); df.chmod(0o755)
        return {"DF_COUNT": str(self.root / "df-count"), "DF_FREE_KB": " ".join(["999999999"] * 20)}

    def test_low_windows_host_space_preserves_retained_work_before_any_download(self):
        df_env = self.install_host_df_stub()
        work = self.state / "work" / TAG
        kept = work / WINDOWS / "shards/s000/vectors.f32"
        kept.parent.mkdir(parents=True); kept.write_bytes(b"retained completed work")
        p, calls = self.run_driver(mode="base", args=("--family", WINDOWS),
                                   VECTORS_HOST_FREE_PATH=str(self.root), VECTORS_CAPACITY_RESERVE_GIB=1, HOST_FREE_KB=0, **df_env)
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("Windows host", p.stdout)
        self.assertEqual(kept.read_bytes(), b"retained completed work")
        self.assertFalse(any("release download" in c or "embed_worker.py" in c for c in calls))

    def test_a_build_accepts_sufficient_physical_host_space(self):
        df_env = self.install_host_df_stub()
        p, calls = self.run_driver(TO_EMBED=65537, args=("--family", WINDOWS),
                                   VECTORS_HOST_FREE_PATH=str(self.root), VECTORS_CAPACITY_RESERVE_GIB=1, HOST_FREE_KB=999999999, **df_env)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(len([c for c in calls if "embed_worker.py" in c]), 1)

    def test_a_25_gib_host_admits_a_build_whose_computed_needs_fit(self):
        # Inputs, family and each shard need their computed bytes plus a 2 GiB reserve, not a fixed 40 GiB.
        df_env = self.install_host_df_stub()
        df_env["DF_FREE_KB"] = " ".join([str(25 * 1024 * 1024)] * 20)
        p, calls = self.run_driver(TO_EMBED=65537, args=("--family", WINDOWS),
                                   VECTORS_HOST_FREE_PATH=str(self.root), VECTORS_CAPACITY_RESERVE_GIB=2,
                                   HOST_FREE_KB=25 * 1024 * 1024, **df_env)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(len([c for c in calls if "embed_worker.py" in c]), 1)
        jobs = [c for c in calls if "shard_jobs.py" in c]
        self.assertTrue(jobs)
        self.assertTrue(all("--min-free-gb 3 " in c and "--host-min-free-gb 3" in c for c in jobs), jobs)
        self.assertIn("shard space: each shard needs", p.stdout)

    def test_a_database_larger_than_the_host_fails_with_its_computed_need_before_its_download(self):
        self.write_provenance(seforimDbUncompressedBytes=30 * 1024 ** 3)
        df_env = self.install_host_df_stub()
        p, calls = self.run_driver(VECTORS_HOST_FREE_PATH=str(self.root), VECTORS_CAPACITY_RESERVE_GIB=2,
                                   HOST_FREE_KB=25 * 1024 * 1024, **df_env)
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertIn(f"::error::only 25.0 GiB free on Windows host {self.root}; the download of {TAG}'s database "
                      "needs 30.0 GiB plus the 2.0 GiB reserve; retained work is preserved", p.stdout)
        self.assertFalse([c for c in calls if "--pattern seforim-schema6.db.zst " in c + " "], calls)

    def test_inputs_without_their_uncompressed_sizes_are_refused(self):
        self.write_provenance(seforimDbUncompressedBytes=None)
        p, calls = self.run_driver()
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertIn("states no seforimDbUncompressedBytes", p.stdout)
        self.assertFalse([c for c in calls if "--pattern seforim-schema6.db.zst " in c + " "])

    def test_the_retired_absolute_floor_is_refused(self):
        p, calls = self.run_driver(VECTORS_MIN_FREE_GB=40)
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertIn("VECTORS_MIN_FREE_GB is retired", p.stdout)
        self.assertFalse([c for c in calls if "release download" in c])

    def test_a_rerun_reuses_every_verified_stage(self):
        args = ("--family", FIRST)
        p, _ = self.run_driver(TO_EMBED=0, args=args)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        manifest = self.state / "work" / TAG / FIRST / "plan/plan-manifest.json"
        before = manifest.read_bytes(), manifest.stat().st_mtime_ns
        self.calls.unlink()
        p, calls = self.run_driver(TO_EMBED=0, args=args)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual((manifest.read_bytes(), manifest.stat().st_mtime_ns), before)
        self.assertIn("checkpoint: " + FIRST + ":plan verified; reuse", p.stdout)
        self.assertFalse(any((planned(c))
                             or "embed_worker.py" in c or "cli assemble" in c
                             or "keyed_gates.py" in c for c in calls))

    def test_interrupted_atomic_shard_resumes_only_missing_ranges_with_a_different_window(self):
        driver=self.unpinned_driver()
        pins=driver.parent/"pins.env"
        pins.write_text(re.sub(r"^CPU_EMBED_MAX=.*$","CPU_EMBED_MAX=0",pins.read_text(),flags=re.M))
        args=("--family",FIRST)
        p,calls=self.run_driver(driver=driver,TO_EMBED=10,args=args,
                                VECTORS_SHARD_RECORDS=4,WORKER_FAIL_AFTER_SHARD=1)
        self.assertNotEqual(p.returncode,0,p.stdout+p.stderr)
        fw=self.state/"work"/TAG/FIRST
        committed=fw/"shards/s000"
        before={f.name:(f.read_bytes(),f.stat().st_mtime_ns) for f in committed.iterdir()}
        plan=(fw/"plan/plan-manifest.json").read_bytes()
        self.assertFalse(any("warehouse-add" in c or "cli assemble" in c or "release create" in c for c in calls))
        self.calls.unlink()
        p,calls=self.run_driver(driver=driver,TO_EMBED=10,args=args,VECTORS_SHARD_RECORDS=3)
        self.assertEqual(p.returncode,0,p.stdout+p.stderr)
        self.assertEqual({f.name:(f.read_bytes(),f.stat().st_mtime_ns) for f in committed.iterdir()},before)
        self.assertEqual((fw/"plan/plan-manifest.json").read_bytes(),plan)
        jobs=json.loads((fw/"shard-jobs.json").read_text())
        self.assertEqual(jobs["completed_records"],4)
        self.assertEqual([(j["skip"],j["take"]) for j in jobs["jobs"]],[(4,3),(7,3)])
        self.assertEqual(len([c for c in calls if "embed_worker.py" in c]),1)
        self.assertFalse(any(planned(c) for c in calls))
        self.assertEqual(len([c for c in calls if "cli warehouse-add" in c]),1)
        self.assertTrue(json.loads((fw/"release/validation.json").read_text())["passed"])

    def test_cold_run_capacity_admits_peak_and_stops_shortage_before_inference(self):
        # Exercise the real preflight with space below the largest stage and
        # space above it but below the full-run forecast. Other admission checks
        # still probe the real test filesystem.
        control=self.root/"bin/control-python"
        control.write_text("#!"+sys.executable+"\n"+r'''
import os,runpy,shutil,sys
from pathlib import Path
args=sys.argv[1:]
if args and Path(args[0]).name=='capacity.py' and '--stage' in args and args[args.index('--stage')+1]=='preflight':
    with open(os.environ['CALLS'],'a') as log: log.write('capacity preflight\n')
    original=shutil.disk_usage
    shutil.disk_usage=lambda path: original(path)._replace(free=int(os.environ['PREFLIGHT_FREE_BYTES']))
    sys.argv=args; sys.path.insert(0,str(Path(args[0]).parent))
    runpy.run_path(args[0],run_name='__main__')
else:
    os.execv(sys.executable,[sys.executable,*args])
''')
        control.chmod(0o755)
        for free_bytes, passed in ((1024*1024, False), (64*1024*1024, True)):
            with self.subTest(free_bytes=free_bytes):
                self.reset_execution(ledger=True)
                p,calls=self.run_driver(mode="base",TO_EMBED=5,args=("--family",FIRST),
                                        VECTORS_CONTROL_PYTHON=control,PREFLIGHT_FREE_BYTES=free_bytes)
                self.assertEqual(p.returncode==0,passed,p.stdout+p.stderr)
                fw=self.state/"work"/TAG/FIRST
                estimate=json.loads((fw/"estimate.json").read_text())
                self.assertEqual((estimate["schema_version"],estimate["vectors_to_embed"],estimate["dimension"]),(1,5,2))
                report=json.loads((fw/"capacity-preflight.json").read_text())
                self.assertEqual(report["stage"],"preflight")
                self.assertEqual(report["passed"],passed)
                self.assertEqual(report["additional_bytes"],sum(report["admission"].values()))
                self.assertLess(report["additional_bytes"],report["budgets"]["work_bytes"]+report["budgets"]["state_bytes"])
                self.assertTrue(report["checks"])
                self.assertTrue(all(c["free_bytes"]==free_bytes and c["passed"]==passed for c in report["checks"]))
                self.assertLess(self.index_of(calls,"cli estimate"),self.index_of(calls,"capacity preflight"))
                if passed:
                    self.assertLess(report["additional_bytes"],free_bytes)
                    self.assertLess(free_bytes,report["budgets"]["work_bytes"]+report["budgets"]["state_bytes"])
                    self.assertTrue(any("cli assemble" in c for c in calls))
                    self.assertTrue(any("gh release create" in c for c in calls))
                else:
                    self.assertGreater(report["additional_bytes"],free_bytes)
                    self.assertFalse(any("embed_worker.py" in c or "cli embed-shard" in c or "cli warehouse-add" in c
                                         or "cli assemble" in c or "gh release create" in c for c in calls))
                    self.assertFalse(list((fw/"shards").iterdir()))

    def test_interrupted_draft_publication_reuses_verified_work_and_matching_assets(self):
        args=("--family",FIRST)
        p,calls=self.run_driver(mode="base",TO_EMBED=0,args=args,FAIL_UPLOAD="validation.json")
        self.assertNotEqual(p.returncode,0,p.stdout+p.stderr)
        remote=self.root/"uploaded.tsv.d"/("vectors-"+TAG)
        self.assertTrue(json.loads((remote/".release.json").read_text())["draft"])
        data=remote/(self.stem(FIRST)+".ivf.faiss.zst")
        before=data.read_bytes(),data.stat().st_mtime_ns
        self.assertFalse((self.state/"ledger-keyed"/self.id8(FIRST)).exists())
        self.calls.unlink()
        p,calls=self.run_driver(mode="base",TO_EMBED=0,args=args)
        self.assertEqual(p.returncode,0,p.stdout+p.stderr)
        self.assertEqual((data.read_bytes(),data.stat().st_mtime_ns),before)
        self.assertFalse(json.loads((remote/".release.json").read_text())["draft"])
        self.assertFalse(any("cli assemble" in c or "keyed_gates.py" in c or
                             (planned(c)) for c in calls))
        uploads=[Path(c.split()[4]).name for c in calls if c.startswith("gh release upload ")]
        self.assertEqual(uploads,["validation.json",self.stem(FIRST)+".manifest.json"])
        self.assertTrue((self.state/"ledger-keyed"/self.id8(FIRST)/"published.json").is_file())

    def test_a_completed_release_is_verified_before_any_input_download_or_compute(self):
        args=("--family",FIRST)
        p,_=self.run_driver(mode="base",TO_EMBED=0,args=args)
        self.assertEqual(p.returncode,0,p.stdout+p.stderr)
        self.calls.unlink()
        p,calls=self.run_driver(mode="base",TO_EMBED=0,args=args)
        self.assertEqual(p.returncode,0,p.stdout+p.stderr)
        self.assertIn("all requested families already verified and published",p.stdout)
        self.assertFalse(any("cli " in c or "model_package.py" in c or "embed_worker.py" in c or
                             "keyed_gates.py" in c or (planned(c))
                             or (f"gh release download {TAG} " in c and input_download(c)) or "gh release upload" in c for c in calls))
        # The skip key read the released application's identity, and nothing else.
        self.assertEqual([c for c in calls if f"gh release download {TAG} " in c],
                         [c for c in calls if c.endswith(PROVENANCE_PEEK)])

    def test_upload_overlaps_next_family_compute_but_publication_order_remains_serial(self):
        next_plan=self.state/"work"/TAG/WINDOWS/"plan/plan-manifest.json"
        p,calls=self.run_driver(mode="base",TO_EMBED=0,VECTORS_THREADS=8,VECTORS_OVERLAP_UPLOADS="true",
            UPLOAD_WAIT_TAG="vectors-"+TAG,UPLOAD_WAIT_FOR=next_plan)
        self.assertEqual(p.returncode,0,p.stdout+p.stderr)
        plan=next(i for i,c in enumerate(calls) if planned(c) and str(next_plan.parent) in c)
        first=self.index_of(calls,"gh release edit vectors-"+TAG+" ")
        second=self.index_of(calls,"gh release create vectors-windows-"+TAG+" ")
        self.assertLess(plan,first)
        self.assertLess(first,second)
        capacity=json.loads((next_plan.parent.parent/"capacity-assemble.json").read_text())
        self.assertGreater(capacity["pending_publisher_reserve"],0)

    def failing_later_family(self, **env):
        """The first family's upload is held until the later one's validation has failed."""
        report = self.state / "work" / TAG / WINDOWS / "release" / "validation.json"
        return {**dict(mode="base", TO_EMBED=0, VECTORS_THREADS=8, VECTORS_OVERLAP_UPLOADS="true", GATES_FAIL_FOR=WINDOWS,
                       UPLOAD_WAIT_TAG="vectors-" + TAG, UPLOAD_WAIT_FOR=report, UPLOAD_WAIT_SECONDS=120), **env}

    def test_a_later_family_that_fails_lets_the_running_upload_of_the_first_finish(self):
        p, calls = self.run_driver(**self.failing_later_family())
        self.assertEqual(p.returncode, 2, p.stdout + p.stderr)
        release = self.root / "uploaded.tsv.d" / ("vectors-" + TAG) / ".release.json"
        self.assertFalse(json.loads(release.read_text())["draft"], p.stdout + p.stderr)
        self.assertTrue((self.state / "ledger-keyed" / self.id8(FIRST) / "published.json").is_file())
        self.assertTrue((self.state / "work" / TAG / FIRST / "completed.json").is_file())
        self.assertIn(f"the family {WINDOWS} failed; vectors-{TAG} stay published", p.stdout)
        self.assertFalse([c for c in calls if f"release create vectors-windows-{TAG}" in c])

    def test_a_later_family_that_fails_reports_a_failed_upload_too_and_keeps_its_own_exit_status(self):
        p, _ = self.run_driver(**self.failing_later_family(FAIL_UPLOAD="validation.json"))
        self.assertEqual(p.returncode, 2, p.stdout + p.stderr)
        self.assertIn(f"::error::publisher for vectors-{TAG} stopped (exit 1)", p.stdout)
        self.assertNotIn("stay published", p.stdout)
        self.assertFalse((self.state / "ledger-keyed" / self.id8(FIRST)).exists())

    def test_a_cancellation_still_stops_the_upload_a_failed_later_family_waits_for(self):
        output = self.root / "output.log"
        started = []

        def start(command, **options):
            # The driver as the workflow runs it: a process group of its own, signalled as a whole.
            options.pop("capture_output")
            with output.open("w") as stream:
                child = subprocess.Popen(command, stdout=stream, stderr=subprocess.STDOUT, start_new_session=True, **options)
            started.append(child)
            deadline = time.monotonic() + 120
            while child.poll() is None and "waiting for the publication of" not in output.read_text() and time.monotonic() < deadline:
                time.sleep(0.05)
            waited = child.poll() is None
            if waited:
                os.killpg(child.pid, signal.SIGTERM)
            code = child.wait(timeout=60)
            return subprocess.CompletedProcess(command, code, output.read_text(), "" if waited else "never waited")

        never = self.root / "never"
        with mock.patch.object(subprocess, "run", start):
            env = self.failing_later_family(UPLOAD_WAIT_FOR=never)
            p, calls = self.run_driver(**env)
        self.assertEqual((p.returncode, p.stderr), (130, ""), p.stdout)
        self.assertFalse([c for c in calls if c.startswith("gh release edit ")])

    def test_a_failed_later_family_cannot_be_collected_using_an_earlier_completion_marker(self):
        p,_=self.run_driver(mode="base",TO_EMBED=0,args=("--family",FIRST))
        self.assertEqual(p.returncode,0,p.stdout+p.stderr)
        work=self.state/"work"/TAG
        self.assertTrue((work/"run-completed.json").is_file())
        p,_=self.run_driver(mode="base",TO_EMBED=int(PIN["CPU_EMBED_MAX"]),args=("--family",WINDOWS),
                            WORKER_FAIL_AFTER_SHARD=1)
        self.assertNotEqual(p.returncode,0,p.stdout+p.stderr)
        shard=work/WINDOWS/"shards/s000/vectors.f32"
        self.assertTrue(shard.is_file())
        before=shard.read_bytes(),shard.stat().st_mtime_ns
        self.assertFalse((work/"run-completed.json").exists())
        from cache_retention import collect_work
        result=collect_work(self.state/"work",self.state/"work/next-tag",0,keep=0)
        self.assertEqual(result["removed"],[])
        self.assertGreater(result["pending_bytes"],0)
        self.assertEqual((shard.read_bytes(),shard.stat().st_mtime_ns),before)

    def test_failed_recomputation_invalidates_the_old_family_completion_receipt(self):
        p,_=self.run_driver(mode="base",TO_EMBED=0)
        self.assertEqual(p.returncode,0,p.stdout+p.stderr)
        work=self.state/"work"/TAG
        self.assertTrue((work/WINDOWS/"completed.json").is_file())
        p,_=self.run_driver(TO_EMBED=int(PIN["CPU_EMBED_MAX"]),args=("--family",WINDOWS),
                            WORKER_FAIL_AFTER_SHARD=1)
        self.assertNotEqual(p.returncode,0,p.stdout+p.stderr)
        self.assertFalse((work/WINDOWS/"completed.json").exists())
        self.assertFalse((work/"run-completed.json").exists())
        from cache_retention import mark_complete,collect_work
        result=mark_complete(work,TAG,[FIRST])
        self.assertEqual(result,{"complete":False,"retained_pending_families":[WINDOWS]})
        collected=collect_work(self.state/"work",self.state/"work/next-tag",0,keep=0)
        self.assertEqual(collected["removed"],[])
        self.assertTrue((work/WINDOWS/"shards/s000/vectors.f32").is_file())

    def test_a_family_no_released_application_requires_is_built_only_by_name(self):
        required = next(c for c in PIN["FAMILY_CONFIGS"].strip('"').split() if DAAS in c)
        for args, all_families, built in (((), True, [DAAS]), (("--family", "all"), False, [DAAS]), (("--family", FIRST), False, [FIRST])):
            with self.subTest(args=args):
                self.reset_execution(ledger=True)
                p, calls = self.run_driver(mode="base", TO_EMBED=0, args=args, all_families=all_families,
                                           OTZARIA_RELEASED_FAMILY_CONFIGS=required)
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                plans = [c for c in calls if planned(c)]
                self.assertEqual([f"--model {self.model(name)} " in c for name, c in zip(built, plans)], [True], plans)

    def test_daas_large_plan_qualifies_gpu_against_the_document_graph(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=100000, args=("--family", DAAS), driver=DRIVER)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        worker = next(c for c in calls if "--model-kind daasp256" in c and "--shard-jobs" in c)
        for arg in ("--device cuda", "--mode fp32", "--autotune", "--graph document.fp32.onnx",
                    "--token-budget 8192", "--max-batch 64"):
            self.assertIn(arg, worker)
        self.assertNotIn("--device cpu", worker)
        jobs = json.loads((self.state / "work" / TAG / DAAS / "shard-jobs.json").read_text())["jobs"]
        self.assertEqual([(j["skip"], j["take"]) for j in jobs], [(0, 65536), (65536, 65536)])

    def test_the_pinned_family_is_built_automatically_in_its_committed_rotation(self):
        (name, prefix), = CONFIGURED_FAMILIES
        p, calls = self.run_driver(mode="auto", TO_EMBED=5, all_families=True, driver=DRIVER)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        plan, = [c for c in calls if planned(c)]
        self.assertIn(f"--model {self.model(name)} ", plan)
        self.assertIn(f"--warehouse {self.state / 'warehouse/fp32-42ef8fd6'} ", plan)
        worker = next(c for c in calls if "--model-kind daasp256" in c and "--shard-jobs" in c)
        self.assertIn("--exact-cpu", worker)
        self.assertNotIn("--autotune", worker)
        self.assertFalse([c for c in calls if "fit-rotation" in c])
        self.assertIn(f"--rotation {HERE / 'rotation' / (name + '.bin')} ", calls[self.index_of(calls, "cli assemble --kind base")])
        self.assertTrue([c for c in calls if c.startswith(f"gh release edit {prefix}-{TAG} ")])

    def test_a_family_with_no_pin_is_refused_before_planning_embedding_or_download(self):
        for name in ("meivin-qa491-windows-onnx", "pardesqa491-windows-onnx"):
            for extra in ((), ("--family", DAAS)):
                with self.subTest(family=name, extra=extra):
                    self.calls.unlink(missing_ok=True)
                    p, calls = self.run_driver(driver=DRIVER, args=("--family", name, *extra))
                    self.assertEqual(p.returncode, 64, p.stdout + p.stderr)
                    self.assertIn("is not a family of FAMILY_CONFIGS", p.stdout)
                    self.assertEqual(calls, [])

    def digest(self, name):
        """The identity digest of the family's releases."""
        return plan_identity.digest_of(plan_identity.identity_of(json.loads(self.model(name).read_text()), CODECS.get(name, "rot192-i8i4")))

    def id8(self, name):
        return self.digest(name)[:8]

    def stem(self, name):
        return f"otzaria-vectors-{self.id8(name)}-v30-base"

    def test_a_dry_run_builds_and_verifies_and_publishes_and_persists_nothing(self):
        p, calls = self.run_driver(TO_EMBED=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        order = [self.index_of(calls, n) for n in ("--pattern otzaria-library-index.provenance.json", "build-plan --seforim-db",
                                                   "cli assemble --kind base --verify", "cli release-files", "build_ivf.py", "keyed_gates.py")]
        self.assertEqual(order, sorted(order))                 # a dry run validates too
        self.assertFalse([c for c in calls if "embed_worker.py" in c or "embed-shard" in c or "warehouse-add" in c])
        self.assertFalse([c for c in calls if "release create" in c or "release upload" in c or "release edit" in c])
        for kept in ("ledger", "ledger-keyed", "keys", "ivf"):
            self.assertFalse((self.state / kept).exists(), kept)

    def test_a_dry_run_builds_the_whole_keyed_layout_and_publishes_nothing(self):
        p, calls = self.run_driver(TO_EMBED=0, args=("--family", WINDOWS))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(len([c for c in calls if c.startswith("build-plan --keys-only")]), 1)
        builds = [c for c in calls if "build_ivf.py" in c]
        self.assertEqual(len(builds), 1, builds)
        self.assertIn(f"/{WINDOWS}/keyed/base/segment.oxv", builds[0])
        order = [self.index_of(calls, n) for n in ("cli release-files", "build-plan --keys-only", "key-delta verify",
                                                   "build_ivf.py", "cli release-ivf", "ivf_check.py", "retrain_ivf.py check",
                                                   "retrain_ivf.py release", "ivf_check.py --retrain", "keyed_gates.py")]
        self.assertEqual(order, sorted(order))
        files = self.state / "work" / TAG / WINDOWS / "keyed" / "files"
        stem = self.stem(WINDOWS)
        self.assertTrue((files / "keys.olk").is_file() and (files / "keys.oka").is_file())
        simulated = [c for c in calls if c.startswith("key-delta simulate-device ")]
        self.assertEqual(len(simulated), 1, simulated)
        self.assertTrue(simulated[0].endswith(f"/{WINDOWS}/release"), simulated[0])
        self.assertIn(f"--version {int(TAG[1:].split('-')[0])} --out {files}/keys.oka", calls[self.index_of(calls, "key-delta extras --set")])
        self.assertIn(f"--extras {files}/keys.oka", calls[self.index_of(calls, "retrain_ivf.py release")])
        self.assertFalse((files.parent / "set").exists())
        self.assertTrue((files / f"{stem}.manifest.json").is_file())
        self.assertTrue(list(files.glob(f"{stem}.ivf.faiss.zst*")))
        self.assertFalse([c for c in calls if "release create" in c or "release upload" in c])

    def test_a_family_whose_recipe_the_engine_lacks_is_refused_loudly(self):
        p, calls = self.run_driver(TO_EMBED=0, UNKNOWN_RECIPE=1)
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("needs an engine update", p.stdout + p.stderr)
        self.assertEqual(calls, [])

    @staticmethod
    def uploads(calls, tag):
        return [Path(c.split()[4]).name for c in calls if c.startswith(f"gh release upload {tag} ")]

    def test_a_base_is_published_in_the_keyed_layout_and_its_delta_state_is_kept(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=0, args=("--family", WINDOWS))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        # the IVF parts and key files in place of the segment, the gate reports, the manifest last
        stem, tag = self.stem(WINDOWS), f"vectors-windows-{TAG}"
        files = self.state / "work" / TAG / WINDOWS / "keyed" / "files"
        parts = sorted(f.name for f in files.glob(f"{stem}.ivf.faiss.zst*"))
        self.assertTrue(parts)
        self.assertEqual(self.uploads(calls, tag), parts + ["keys.olk", "keys.oka", "gates.json", "validation.json", f"{stem}.manifest.json"])
        self.assertIn("--prerelease=true", calls[self.index_of(calls, f"gh release create {tag} ")])
        manifest = (self.root / "uploaded.tsv.d" / tag / f"{stem}.manifest.json").read_bytes()
        self.assertEqual(manifest, (files / f"{stem}.manifest.json").read_bytes())
        sha = hashlib.sha256(manifest).hexdigest()
        notes = (self.root / f"uploaded.tsv.notes.{tag}").read_text()
        self.assertIn(f"Manifest: `{stem}.manifest.json`, SHA-256 `{sha}`", notes)
        for key in ("keys.olk", "keys.oka"):
            self.assertIn(f"`{key}`, SHA-256 `{hashlib.sha256((files / key).read_bytes()).hexdigest()}`", notes)
        # the ledger names the manifest the release carries; the key file and quantizer of v30 are kept
        published = json.loads((self.state / "ledger-keyed" / self.id8(WINDOWS) / "published.json").read_text())
        self.assertEqual(published["manifest_sha256"], sha)
        self.assertEqual(sorted(f.name for f in (self.state / "keys").iterdir()), ["v30.oka", "v30.olk"])
        self.assertEqual(sorted(f.name for f in (self.state / "ivf" / WINDOWS).iterdir()), ["v30.ivf.faiss", "v30.ivf.json"])

    def keep_delta_state(self, version):
        """What a publish of `version` keeps for the next delta: its key files and quantizer."""
        (self.state / "keys").mkdir(parents=True, exist_ok=True)
        for ext in ("olk", "oka"):
            (self.state / "keys" / f"v{version}.{ext}").write_text(f"keys v{version}")
        ivf = self.state / "ivf" / WINDOWS
        ivf.mkdir(parents=True, exist_ok=True)
        for ext in ("faiss", "json"):
            (ivf / f"v{version}.ivf.{ext}").write_text("{}")

    def test_a_delta_is_published_on_the_quantizer_of_its_chains_base(self):
        ledger = self.write_chain()
        self.keep_delta_state(28)   # no later delta extends it
        p, calls = self.run_auto()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        # the delta and the new base on the chain base's quantizer: a device on either base takes the next delta
        quantizer = f"--base-index {self.state / 'ivf' / WINDOWS / 'v29.ivf.faiss'} "
        builds = [c for c in calls if "build_ivf.py" in c]
        self.assertEqual([("/delta/" in c, quantizer in c + " ") for c in builds], [(True, True), (False, True)], builds)
        self.assertFalse([c for c in builds if "--no-residual" in c])
        files = self.state / "work" / TAG / WINDOWS / "keyed" / "files"
        self.assertTrue([c for c in calls if c.startswith(f"key-delta extras-delta {self.state / 'keys' / 'v29.oka'} {files / 'keys.oka'} ")])
        self.assertTrue([c for c in calls if c.startswith(f"key-delta delta {self.state / 'keys' / 'v29.olk'} ")])
        stem, dtag = f"otzaria-vectors-{self.id8(WINDOWS)}-v29-v30", f"vectors-windows-delta-{TAG}"
        parts = sorted(f.name for f in files.glob(f"{stem}.ivf.faiss.zst*"))
        self.assertTrue(parts)
        self.assertEqual(self.uploads(calls, dtag), parts + ["keys.kdelta", "keys.okadelta", "gates.json", "validation.json", f"{stem}.manifest.json"])
        self.assertIn("--prerelease=true", calls[self.index_of(calls, f"gh release create {dtag} ")])
        manifest = (self.root / "uploaded.tsv.d" / dtag / f"{stem}.manifest.json").read_bytes()
        sha = hashlib.sha256(manifest).hexdigest()
        self.assertIn(f"Manifest: `{stem}.manifest.json`, SHA-256 `{sha}`", (self.root / f"uploaded.tsv.notes.{dtag}").read_text())
        published = json.loads((ledger / "published.json").read_text())
        self.assertEqual((published["kind"], published["delta_tag"], published["delta_manifest_sha256"]), ("delta", dtag, sha))
        # kept: v30's key files; the quantizers of v30 and of the chain's base, v29
        self.assertEqual(sorted(f.name for f in (self.state / "keys").iterdir()), ["v30.oka", "v30.olk"])
        self.assertEqual(sorted(f.name for f in (self.state / "ivf" / WINDOWS).iterdir()),
                         ["v29.ivf.faiss", "v29.ivf.json", "v30.ivf.faiss", "v30.ivf.json"])

    def test_a_cut_off_delta_upload_is_completed_by_the_next_run(self):
        self.write_chain()
        manifest = f"otzaria-vectors-{self.id8(WINDOWS)}-v29-v30.manifest.json"
        self.run_auto(FAIL_UPLOAD=manifest)
        self.assertTrue((self.state / "keys" / "v30.olk").is_file())   # already kept, and the delta still a draft
        self.assertFalse((self.state / "work" / TAG / WINDOWS / "completed.json").exists())
        self.calls.unlink()
        p, calls = self.run_auto()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertTrue([c for c in calls if c.startswith(f"gh release edit vectors-windows-delta-{TAG} ")])
        self.assertTrue((self.state / "work" / TAG / WINDOWS / "completed.json").is_file())

    def test_a_retrain_ships_in_the_delta_and_the_new_base_takes_its_quantizer(self):
        ledger = self.write_chain()
        p, calls = self.run_auto(RETRAIN="1")
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        rid, work = "ab" * 16, self.state / "work" / TAG / WINDOWS / "keyed"
        # made over the v30 set on the chain's quantizer: the chain's segments, then this delta
        made = calls[self.index_of(calls, "py " + str(self.ivf_tools / "retrain_ivf.py") + " release ")]
        self.assertIn(f"--index {self.state / 'ivf' / WINDOWS / 'v29.ivf.faiss'} ", made)
        self.assertIn(f"/{WINDOWS}/delta/segment.oxv --keys ", made)
        # the delta on the chain's quantizer, the base on the retrain's
        builds = [c for c in calls if "build_ivf.py" in c]
        self.assertIn(f"--base-index {self.state / 'ivf' / WINDOWS / 'v29.ivf.faiss'} ", next(c for c in builds if "/delta/" in c) + " ")
        self.assertIn(f"--base-index {work / 'retrain' / (rid + '.quantizer.ivf.faiss')} ", next(c for c in builds if "/keyed/base/" in c) + " ")
        # the retrain's files before the delta's gate reports and manifest; each named in the notes
        stem, dtag = f"otzaria-vectors-{self.id8(WINDOWS)}-v29-v30", f"vectors-windows-delta-{TAG}"
        retrain = [f"{rid}.retrain.json", f"{rid}.centroids.f32", f"{rid}.assign.u16"]
        uploads = self.uploads(calls, dtag)
        self.assertEqual(uploads[-8:], ["keys.kdelta", "keys.okadelta", *retrain, "gates.json", "validation.json", f"{stem}.manifest.json"])
        notes = (self.root / f"uploaded.tsv.notes.{dtag}").read_text()
        for name in retrain:
            self.assertIn(f"`{name}`, SHA-256 `{hashlib.sha256((work / 'files' / name).read_bytes()).hexdigest()}`", notes)
        self.assertFalse([n for n in self.uploads(calls, f"vectors-windows-{TAG}") if rid in n])   # not in the base
        # counted in the delta's download
        size = sum((work / "files" / n).stat().st_size for n in retrain) + sum(
            r["size"] for r in json.loads((work / "files" / f"{stem}.manifest.json").read_text())["files"])
        self.assertIn(f"keyed: the delta downloads {size} B", p.stdout)
        # the chain's quantizer from here on is the retrain's, kept beside the chain base's
        self.assertEqual(sorted(f.name for f in (self.state / "ivf" / WINDOWS).iterdir()),
                         [f"{rid}.quantizer.ivf.faiss", f"{rid}.quantizer.ivf.json",
                          "v29.ivf.faiss", "v29.ivf.json", "v30.ivf.faiss", "v30.ivf.json"])
        self.assertEqual(json.loads((ledger / "published.json").read_text())["kind"], "delta")

    def test_the_next_delta_extends_the_last_retrains_quantizer(self):
        self.write_chain()
        ivf = self.state / "ivf" / WINDOWS
        (ivf / "cd.quantizer.ivf.faiss").write_text("q")
        (ivf / "cd.quantizer.ivf.json").write_text(json.dumps({"segment": {"to_library_version": 29}}))
        (ivf / "ef.quantizer.ivf.faiss").write_text("q")   # an older chain's
        (ivf / "ef.quantizer.ivf.json").write_text(json.dumps({"segment": {"to_library_version": 27}}))
        p, calls = self.run_auto()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        quantizer = f"--base-index {ivf / 'cd.quantizer.ivf.faiss'} "
        builds = [c for c in calls if "build_ivf.py" in c]
        self.assertEqual([quantizer in c + " " for c in builds], [True, True], builds)
        # the lists checked are v29's whole set, not the retrain's empty quantizer
        balance = calls[self.index_of(calls, "py " + str(self.ivf_tools / "retrain_ivf.py") + " check ")]
        self.assertIn(f" check {ivf / 'v29.ivf.faiss'} ", balance)
        self.assertFalse((ivf / "ef.quantizer.ivf.faiss").exists())   # pruned: before the chain's base
        self.assertTrue((ivf / "cd.quantizer.ivf.faiss").exists())

    def test_a_base_alone_is_published_when_no_delta_state_is_kept(self):
        self.write_chain(kept=False)
        p, calls = self.run_auto()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn(f"::warning::vectors-windows: no keyed delta from v29", p.stdout)
        self.assertFalse([c for c in calls if f"vectors-windows-delta-{TAG}" in c and c.startswith(("gh release create", "gh release upload"))])
        self.assertEqual(self.uploads(calls, f"vectors-windows-{TAG}")[-3:], ["gates.json", "validation.json", self.stem(WINDOWS) + ".manifest.json"])
        published = json.loads((self.state / "ledger-keyed" / self.id8(WINDOWS) / "published.json").read_text())
        self.assertEqual((published["kind"], published["to"]), ("base", 30))
        self.assertTrue((self.state / "keys" / "v30.olk").is_file())

    def test_what_the_segment_layout_left_on_the_machine_is_left_alone(self):
        # The ledger of the family's last segment release, under the same identity, and its completed work of this tag.
        segments = self.state / "ledger" / self.id8(WINDOWS)
        segments.mkdir(parents=True)
        (segments / "published.json").write_text(json.dumps({"published": f"vectors-segments-{self.PREV}"}))
        work = self.state / "work" / TAG / WINDOWS
        work.mkdir(parents=True)
        completed = json.dumps({"values": {"tag": f"vectors-segments-{TAG}"}})
        (work / "completed.json").write_text(completed)
        p, calls = self.run_auto()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("no ledger of vectors-windows here", p.stdout)
        changed = {c.split()[3] for c in calls if c.startswith(("gh release create ", "gh release upload ", "gh release edit "))}
        self.assertEqual(changed, {f"vectors-windows-{TAG}"})
        self.assertEqual([f.name for f in segments.iterdir()], ["published.json"])
        self.assertEqual((work / f"completed-vectors-segments-{TAG}.json").read_text(), completed)
        self.assertEqual(json.loads((work / "completed.json").read_text())["values"]["tag"], f"vectors-windows-{TAG}")
        self.assertIn("The keyed layout", (self.root / f"uploaded.tsv.notes.vectors-windows-{TAG}").read_text())

    def test_a_cut_off_upload_resumes_with_the_very_files_its_draft_holds(self):
        run = dict(mode="base", TO_EMBED=0, args=("--family", WINDOWS))
        p, calls = self.run_driver(FAIL_UPLOAD="validation.json", **run)
        self.assertNotEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertFalse([c for c in calls if c.startswith("gh release edit ")])   # still a draft
        self.assertFalse((self.state / "ledger-keyed").exists() or (self.state / "keys").exists())
        first = self.uploads(calls, f"vectors-windows-{TAG}")
        files = self.state / "work" / TAG / WINDOWS / "keyed" / "files"
        built = {f.name: f.read_bytes() for f in files.iterdir()}
        self.calls.unlink()
        p, calls = self.run_driver(**run)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual({f.name: f.read_bytes() for f in files.iterdir()}, built)
        self.assertFalse([c for c in calls if "build_ivf.py" in c])
        again = self.uploads(calls, f"vectors-windows-{TAG}")
        self.assertEqual(again, ["validation.json", self.stem(WINDOWS) + ".manifest.json"])
        self.assertIn("keys.olk", first)
        self.assertTrue([c for c in calls if c.startswith(f"gh release edit vectors-windows-{TAG} ")])

    def test_a_published_release_rebuilt_differently_keeps_no_quantizer_for_a_delta(self):
        run = dict(mode="base", TO_EMBED=0, args=("--family", WINDOWS))
        p, _ = self.run_driver(**run)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        # the machine lost the keyed layout it had built, and what it kept of it; the segment is still here
        work = self.state / "work" / TAG / WINDOWS
        for path in (self.state / "ledger-keyed", self.state / "keys", self.state / "ivf", work / "keyed"):
            shutil.rmtree(path)
        (work / "completed.json").unlink()
        (work / f"publication-vectors-windows-{TAG}.json").unlink()
        self.calls.unlink()
        p, calls = self.run_driver(**run)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("is published with another build of its keyed layout", p.stdout)
        self.assertFalse(self.uploads(calls, f"vectors-windows-{TAG}"))
        self.assertFalse((self.state / "keys").exists() or (self.state / "ivf").exists())

    def test_a_key_file_of_another_engine_is_not_reused(self):
        stale = self.state / "work" / TAG / "keys" / "v30.olk"
        stale.parent.mkdir(parents=True)
        stale.write_text("another engine's")
        p, calls = self.run_driver(TO_EMBED=0, args=("--family", WINDOWS))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual((self.state / "work" / TAG / WINDOWS / "keyed" / "files" / "keys.olk").read_text(), "keys\n")

    def test_a_publication_without_room_for_its_ledger_is_refused_before_its_upload(self):
        control = self.root / "bin/control-python"
        control.write_text("#!" + sys.executable + "\n" + r'''
import json,os,runpy,shutil,sys
from pathlib import Path
args=sys.argv[1:]
if args and Path(args[0]).name=='capacity.py' and '--stage' in args and args[args.index('--stage')+1]=='publication':
    sys.path.insert(0,str(Path(args[0]).parent))
    report=Path(args[args.index('--report')+1]).with_name('capacity-publication-forecast.json')
    free=json.loads(report.read_text())['budgets']['work_bytes']
    original=shutil.disk_usage
    shutil.disk_usage=lambda path: original(path)._replace(free=free)
    sys.argv=args
    runpy.run_path(args[0],run_name='__main__')
else:
    os.execv(sys.executable,[sys.executable,*args])
''')
        control.chmod(0o755)
        p, calls = self.run_driver(mode="base", TO_EMBED=0, args=("--family", WINDOWS),
                                   VECTORS_CONTROL_PYTHON=control)
        self.assertNotEqual(p.returncode, 0)
        self.assertFalse([c for c in calls if "release create" in c or "release upload" in c], calls)

    def wrap_stubs(self, wrap):
        """Each stub of `wrap` runs its body, and calls the one it replaces as "$0.probe"."""
        for name, body in wrap.items():
            path = self.root / "bin" / name
            path.rename(self.root / "bin" / (name + ".probe"))
            path.write_text("#!/usr/bin/env bash\n" + body)
            path.chmod(0o755)

    def published_kind(self):
        return json.loads((self.state / "ledger-keyed" / self.id8(WINDOWS) / "published.json").read_text())["kind"]

    def test_the_vectors_come_from_the_database_alone(self):
        env = {"mode": "base", "TO_EMBED": 0, "args": ("--family", WINDOWS)}
        p, calls = self.run_driver(**env)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        # of the index, its provenance alone
        self.assertFalse([c for c in calls if "otzaria-library-index.tar" in c])
        self.assertFalse((self.state / "work" / TAG / "index").exists())
        plan = calls[self.index_of(calls, "/plan")]
        self.assertTrue(plan.startswith(f"build-plan --seforim-db {self.state / 'work' / TAG / 'seforim.db'} --library-version 30 --release-tag {TAG} "), plan)
        self.assertNotIn("--index", plan)
        self.assertIn("--threads ", plan)
        # the published index is what the gates are given, before anything is uploaded
        fw, stem, tag = self.state / "work" / TAG / WINDOWS, f"otzaria-vectors-{self.id8(WINDOWS)}-v30-base", f"vectors-windows-{TAG}"
        gates = [c for c in calls if "keyed_gates.py" in c]
        self.assertEqual(len(gates), 1, gates)
        self.assertIn(f"--release {fw}/keyed/files/{stem}.manifest.json {fw}/keyed/base/segment.ivf.faiss ", gates[0])
        self.assertIn(f"--plan {fw}/plan ", gates[0])
        self.assertNotIn("--retrain", gates[0])
        self.assertLess(calls.index(gates[0]), self.index_of(calls, f"gh release create {tag} "))
        self.assertIn("(validation.json): recall@10 0.991, recall@50 0.987, 2000 queries", p.stdout)
        self.assertEqual({c.split()[3] for c in calls if c.startswith("gh release create ")}, {tag})
        self.assertEqual(self.uploads(calls, tag)[-5:], ["keys.olk", "keys.oka", "gates.json", "validation.json", f"{stem}.manifest.json"])
        self.assertIn("--prerelease=true", calls[self.index_of(calls, f"gh release create {tag} ")])
        built_by = re.search(r"--built-by (\{.*?\})", calls[self.index_of(calls, "cli assemble --kind base")]).group(1)
        self.assertEqual(json.loads(built_by)["sidecar"], PIN["SIDECAR_REV"])
        self.assertIn("(keyed_gates.py on the installed index: G3, G4, G6)", (self.root / f"uploaded.tsv.notes.{tag}").read_text())
        # and a second run finds the release verified
        self.calls.unlink()
        p, calls = self.run_driver(**env)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("all requested families already verified and published", p.stdout)

    def old_engines_release(self):
        """A keyed base published for the released index, its report the old engine's tool's: (release, its files)."""
        p, _ = self.run_driver(mode="base", TO_EMBED=0, args=("--family", WINDOWS))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        release = self.root / f"uploaded.tsv.d/vectors-windows-{TAG}"
        report = release / "validation.json"
        report.write_text(json.dumps({**json.loads(report.read_text()), "tool": "validate_semantic_vectors"}))
        with (self.root / "uploaded.tsv").open("a") as sizes:
            sizes.write(f"{release.name}\t{report.name}\t{report.stat().st_size}\n")
        self.calls.unlink()
        return release, {f.name: f.read_bytes() for f in release.iterdir()}

    def test_a_published_release_the_new_gates_have_not_seen_is_gated_as_it_is_published(self):
        env = {"mode": "base", "TO_EMBED": 0, "args": ("--family", WINDOWS)}
        release, files = self.old_engines_release()
        work, stem = self.state / "work" / TAG, f"otzaria-vectors-{self.id8(WINDOWS)}-v30-base"
        for label, before in (("where it was built", lambda: None), ("on a machine that kept nothing of it", lambda: shutil.rmtree(work))):
            with self.subTest(label):
                before()
                p, calls = self.run_driver(**env, PUBLISHED_TAGS=f"vectors-windows-delta-{TAG}")
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                self.assertIn(f"::warning::vectors-windows-delta-{TAG} was checked by the old engine's tool alone", p.stdout)
                gates = [c for c in calls if "keyed_gates.py" in c]
                published = work / WINDOWS / "published"
                self.assertEqual(len(gates), 1, gates)
                for argument in (f"--release {published}/files/{stem}.manifest.json {published}/segment.ivf.faiss ",
                                 f"--keys {published}/files/keys.olk --extras {published}/files/keys.oka ", f"--plan {published}/plan "):
                    self.assertIn(argument, gates[0])
                # only the report is new, and nothing is built
                self.assertEqual([c for c in calls if c.startswith("gh release upload ")],
                                 [f"gh release upload {release.name} {published}/validation-keyed.json --repo o/r --clobber"])
                self.assertEqual({f.name: f.read_bytes() for f in release.iterdir() if f.name != "validation-keyed.json"}, files)
                self.assertEqual(json.loads((release / "validation-keyed.json").read_text())["tool"], "keyed_gates")
                self.assertFalse([c for c in calls if "cli assemble" in c or "build_ivf.py" in c or c.startswith("gh release create ")])
                self.assertFalse(published.exists())
                # and the next run has nothing left to do
                self.calls.unlink()
                p, calls = self.run_driver(**env)
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                self.assertIn("all requested families already verified and published", p.stdout)
                self.assertFalse([c for c in calls if "keyed_gates.py" in c])
                self.calls.unlink()
                (release / "validation-keyed.json").unlink()

    def test_a_published_release_that_fails_the_new_gates_stops_the_run_and_keeps_its_files(self):
        release, files = self.old_engines_release()
        self.wrap_stubs({"gh": """"$0.probe" "$@" || exit
case " $* " in " release download "*"/published/files "*) [ -z "${SPOIL:-}" ] || echo more >> "$(echo "${*}" | sed 's/.*--dir \\([^ ]*\\) .*/\\1/')/$SPOIL";; esac
"""})
        for fault, why in (({"GATES_FAIL_FROM": 1}, "did not pass the gates of the new engine (exit 1)"), ({"GATES_ERROR": 1}, "(exit 2)"),
                           ({"TO_EMBED": 5}, "the warehouse lacks 5 text(s)"), ({"SPOIL": "keys.olk"}, "are not the published ones")):
            with self.subTest(fault):
                p, calls = self.run_driver(mode="base", **{"TO_EMBED": 0, **fault}, args=("--family", WINDOWS))
                self.assertNotEqual(p.returncode, 0, p.stdout + p.stderr)
                self.assertIn(why, p.stdout)
                self.assertFalse([c for c in calls if c.startswith(("gh release upload", "gh release create", "gh release delete", "gh release edit"))])
                self.assertEqual({f.name: f.read_bytes() for f in release.iterdir()}, files)
                self.calls.unlink()

    def test_an_unfinished_publication_of_the_old_engine_is_gated_and_then_finished(self):
        release, _ = self.old_engines_release()
        fw = self.state / "work" / TAG / WINDOWS
        (fw / "completed.json").unlink()
        shutil.rmtree(self.state / "ledger-keyed")
        (fw.parent / "checkpoints" / pipeline_state.receipt_path(fw.parent / "checkpoints", f"{WINDOWS}:persist").name).unlink()
        p, calls = self.run_driver(mode="base", TO_EMBED=0, args=("--family", WINDOWS))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(self.uploads(calls, release.name), ["validation-keyed.json"])
        self.assertTrue((fw / "completed.json").is_file())
        self.assertEqual(self.published_kind(), "base")

    def test_the_applications_release_sync_finds_a_keyed_release_ready(self):
        self.write_provenance(requiredSemanticModels=[WINDOWS])
        driver = self.unpinned_driver()   # the index in two parts, as a real one of over 1.9 GB
        driver.write_text(driver.read_text().replace("PART_SIZE=1992294400", "PART_SIZE=40"))
        p, _ = self.run_driver(mode="base", TO_EMBED=0, driver=driver, args=("--family", WINDOWS))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        remote = self.root / "uploaded.tsv.d"
        stem = f"otzaria-vectors-{self.id8(WINDOWS)}-v30-base"
        release = remote / f"vectors-windows-{TAG}"
        self.assertEqual({f.name for f in release.iterdir() if not f.name.startswith(".")},
                         {f"{stem}.ivf.faiss.zst.part-000", f"{stem}.ivf.faiss.zst.part-001", "keys.olk", "keys.oka", "gates.json",
                          "validation.json", f"{stem}.manifest.json"})

        class GitHub:
            def get(self, path, missing=False):
                tag = path.rsplit("/", 1)[1]
                return {"draft": json.loads((remote / tag / ".release.json").read_text())["draft"],
                        "assets": [{"name": f.name} for f in (remote / tag).iterdir()]} if (remote / tag).is_dir() else None

            def asset(self, tag, name, repo):
                return json.loads((remote / tag / name).read_text())
        provenance = json.loads(self.provenance.read_text())
        self.assertTrue(vectors_ready(GitHub(), TAG, provenance))
        self.assertTrue(vectors_ready(GitHub(), TAG, {**provenance, "lineTextVersion": 4}))
        self.assertFalse(vectors_ready(GitHub(), TAG, {**provenance, "lineTextVersion": 5}))
        (release / "validation.json").unlink()
        self.assertFalse(vectors_ready(GitHub(), TAG, provenance))

    def test_a_delta_is_checked_after_the_previous_base_and_at_the_end_of_the_chain(self):
        self.write_chain(chain=2)   # a device at the v27 base, with the v28 and v29 deltas
        p, calls = self.run_auto(RETRAIN=1)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        fw, dtag = self.state / "work" / TAG / WINDOWS, f"vectors-windows-delta-{TAG}"
        gates = [c for c in calls if "keyed_gates.py" in c]
        self.assertEqual([c.count("--release ") for c in gates], [1, 2, 4])
        extras = f"--extras-delta {self.state}/keys/v29.oka {fw}/keyed/files/keys.okadelta "
        self.assertEqual([extras in c for c in gates], [False, True, True])
        kept, retrain = self.state / "ivf" / WINDOWS, f"--retrain {fw}/keyed/files/{'ab' * 16}.retrain.json "
        delta = f"--release {fw}/keyed/files/otzaria-vectors-{self.id8(WINDOWS)}-v29-v30.manifest.json {fw}/keyed/delta/segment.ivf.faiss "
        self.assertIn(f"{retrain}--release {fw}/keyed/installed/previous/release.ivf.json {kept}/v29.ivf.faiss {delta}", gates[1])
        # a chain's deltas keep no index, and are made again on its quantizer; its base's is kept
        self.assertIn(f"{retrain}--release {fw}/keyed/installed/chain-0/release.ivf.json {kept}/v27.ivf.faiss "
                      f"--release {fw}/keyed/installed/chain-1/release.ivf.json {fw}/keyed/installed/chain-1/segment.ivf.faiss "
                      f"--release {fw}/keyed/installed/chain-2/release.ivf.json {fw}/keyed/installed/chain-2/segment.ivf.faiss {delta}", gates[2])
        rebuilt = [c for c in calls if "build_ivf.py" in c and "/installed/" in c]
        self.assertEqual([f"--base-index {kept}/v27.ivf.faiss " in c for c in rebuilt], [True, True], rebuilt)
        self.assertFalse((fw / "keyed" / "installed").exists())
        self.assertEqual(self.uploads(calls, dtag)[-4:], ["gates.json", "validation.json", "validation-chain.json",
                                                                f"otzaria-vectors-{self.id8(WINDOWS)}-v29-v30.manifest.json"])
        self.assertIn("(keyed_gates.py on the installed index, the delta installed after the base of", (self.root / f"uploaded.tsv.notes.{dtag}").read_text())
        self.assertEqual(self.published_kind(), "delta")

    def test_a_run_that_died_after_its_key_files_were_kept_is_finished_by_the_next(self):
        self.write_chain(chain=1)
        fw, dtag = self.state / "work" / TAG / WINDOWS, f"vectors-windows-delta-{TAG}"
        manifest = f"otzaria-vectors-{self.id8(WINDOWS)}-v29-v30.manifest.json"
        build_ivf = self.ivf_tools / "build_ivf.py"   # the real one writes over no index
        build_ivf.write_text(build_ivf.read_text().replace("for ext in", "assert not seg.with_suffix('.ivf.faiss').exists(), seg\nfor ext in"))
        gates = []
        for cut in (manifest, manifest, ""):
            p, calls = self.run_auto(RETRAIN=1, FAIL_UPLOAD=cut)
            self.assertEqual((fw / "completed.json").is_file(), not cut, p.stdout + p.stderr)
            self.assertTrue((self.state / "keys/v30.olk").samefile(fw / "keyed/files/keys.olk"))
            self.assertEqual("previous-keyed verified; reuse" in p.stdout, len(gates) > 0)
            gates.append([c for c in calls if "keyed_gates.py" in c])
            self.calls.unlink()
            if len(gates) == 1:   # the second run gates the chain again, with this release's files among the kept ones
                pipeline_state.receipt_path(fw.parent / "checkpoints", f"{WINDOWS}:validation").unlink()
                (fw / "keyed/installed/chain-1").mkdir(parents=True)   # and with what a run killed at its gates left
                (fw / "keyed/installed/chain-1/segment.ivf.faiss").write_text("half")
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(([c.count("--release ") for c in gates[0]], gates[1], gates[2]), ([1, 2, 3], gates[0], []))
        self.assertTrue([c for c in calls if c.startswith(f"gh release edit {dtag} ")])
        self.assertEqual(self.published_kind(), "delta")

    def test_a_chain_base_from_before_a_retrain_is_checked_on_the_retrains_quantizer(self):
        self.write_chain(chain=1)
        ivf = self.state / "ivf" / WINDOWS
        (ivf / "cd.quantizer.ivf.faiss").write_text("q")
        (ivf / "cd.quantizer.ivf.json").write_text(json.dumps({"segment": {"to_library_version": 29}}))
        p, calls = self.run_auto()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        rebuilt = [c for c in calls if "build_ivf.py" in c and "/installed/" in c]
        self.assertEqual([("/chain-0/" in c, f"--base-index {ivf}/cd.quantizer.ivf.faiss " in c) for c in rebuilt], [(True, True), (False, True)])
        self.assertIn(f"/installed/previous/release.ivf.json {ivf}/v29.ivf.faiss ", next(c for c in calls if "keyed_gates.py" in c and "/previous/" in c))

    def test_a_delta_that_fails_its_gates_leaves_the_base_alone(self):
        for fault in ({"GATES_FAIL_FROM": 2}, {"GATES_FAIL_FROM": 3}):
            with self.subTest(fault):
                self.tearDown(); self.setUp()
                self.write_chain(chain=1)
                p, calls = self.run_auto(**fault)
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                self.assertIn(f"::warning::vectors-windows-{TAG} is published as a base alone, with no delta: the delta, installed as a device installs it", p.stdout)
                self.assertEqual({c.split()[3] for c in calls if c.startswith("gh release create ")}, {f"vectors-windows-{TAG}"})
                self.assertEqual(self.published_kind(), "base")

    def test_gates_of_a_delta_that_gave_no_verdict_stop_the_run_and_the_next_publishes_both(self):
        for label, chain, fault, why in (("no space for a chain's index", 2, {}, "the index of v28, to check the chain"),
                                         ("no space for a retrain", 1, {"RETRAIN": 1}, "the retrain of "),
                                         ("a chain's index that fails", 2, {"NO_INDEX_FOR": "/installed/"}, "AssertionError: no index"),
                                         ("a tool's error", 1, {"GATES_ERROR": 2}, "the gates of the delta ended without a verdict (exit 2)"),
                                         ("a crash", 1, {"GATES_ERROR": 3, "GATES_EXIT": 1}, "the gates of the delta ended without a verdict (exit 1)")):
            with self.subTest(label):
                self.tearDown(); self.setUp()
                self.write_chain(chain=chain)
                build_ivf = self.ivf_tools / "build_ivf.py"
                build_ivf.write_text("import os, sys\nassert os.environ.get('NO_INDEX_FOR', 'none') not in ' '.join(sys.argv), 'no index'\n" + build_ivf.read_text())
                if label.startswith("no space"):   # none from the base's verdict on
                    fault = {**fault, "GATED": self.state / "work" / TAG / WINDOWS / "release/validation.json"}
                df = self.root / "net/df"
                df.write_text('#!/usr/bin/env bash\nfree=999999999; [ ! -f "${GATED:-/none}" ] || free=0\n'
                              'printf "Filesystem 1024-blocks Used Available Capacity Mounted on\\nstub 1 1 $free 1%% /\\n"\n')
                df.chmod(0o755)
                p, calls = self.run_auto(**fault)
                self.assertNotEqual(p.returncode, 0, p.stdout + p.stderr)
                self.assertIn(why, p.stdout + p.stderr)
                self.assertNotIn("is published as a base alone", p.stdout)
                self.assertFalse([c for c in calls if c.startswith("gh release create ")])
                self.calls.unlink()
                p, calls = self.run_auto(**{k: v for k, v in fault.items() if k == "RETRAIN"})
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                self.assertEqual({c.split()[3] for c in calls if c.startswith("gh release create ")}, {f"vectors-windows-{TAG}", f"vectors-windows-delta-{TAG}"})
                self.assertFalse([c for c in calls if "cli assemble" in c])

    def test_a_base_that_fails_its_gates_publishes_nothing(self):
        self.write_chain()
        for fault in ({"GATES_FAIL_FROM": 1}, {"GATES_ERROR": 1}):
            with self.subTest(fault):
                p, calls = self.run_auto(**fault)
                self.assertNotEqual(p.returncode, 0)
                self.assertIn("base validation failed; nothing is published", p.stdout)
                self.assertFalse([c for c in calls if c.startswith(("gh release create", "gh release upload"))])

    def test_another_build_of_the_index_is_gated_again(self):
        keyed = self.state / "work" / TAG / WINDOWS / "keyed"
        for gated, after in ((1, lambda: shutil.rmtree(keyed)), (1, lambda: None), (0, lambda: None)):
            p, calls = self.run_driver(TO_EMBED=0, args=("--family", WINDOWS))
            self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
            self.assertEqual(len([c for c in calls if "keyed_gates.py" in c]), gated)
            self.calls.unlink()
            after()

    def test_the_identity_is_held_at_the_plan_and_in_the_release(self):
        p, calls = self.run_driver(TO_EMBED=0, ANOTHER_IDENTITY=1)
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertIn("build-plan wrote another identity than plan_identity.py", p.stdout)
        self.assertFalse([c for c in calls if "cli assemble" in c])
        self.reset_execution()
        p, _ = self.run_driver(TO_EMBED=0, RELEASE_IDENTITY=json.dumps({"identity": {}, "identityDigest": "0" * 64}))
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertIn("was assembled under another identity than plan_identity.py's", p.stdout)

    def test_an_index_of_the_old_engine_or_an_unknown_one_stops_the_run_before_any_work(self):
        old = "the index is of an application with the old search engine, for which no vectors are built"
        for mode in ("dry-run", "base", "auto"):
            for index_format, why in (("otzaria-search-index", old), (None, old), ("tantivy", "the index is of an unknown format")):
                with self.subTest(mode=mode, index_format=index_format):
                    self.reset_execution()
                    self.write_provenance(indexFormat=index_format)
                    p, calls = self.run_driver(mode=mode, TO_EMBED=0)
                    self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
                    self.assertIn(why, p.stdout + p.stderr)
                    self.assertIn(f"no vectors are built for {TAG} (above)", p.stdout)
                    self.assertFalse([c for c in calls if planned(c) or input_download(c) and "seforim-schema6.db.zst" in c
                                      or c.startswith(("py ", "cli assemble", "gh release create", "gh release upload"))], calls)
                    self.assertFalse((self.state / "ledger-keyed").exists())

    def index_dry_run(self, artifact="library-index-dry-run-log", path=".github/workflows/build-library-index.yml", conclusion="success", **changes):
        """The run of an index dry run, whose provenance no release holds."""
        run = self.root / "index-runs/123"
        shutil.rmtree(run, ignore_errors=True)
        (run / artifact / "parts").mkdir(parents=True)
        (run / "run.json").write_text(json.dumps({"path": path, "conclusion": conclusion}))
        provenance = {**json.loads(self.provenance.read_text()), "channel": "dry-run", **changes}
        (run / artifact / "parts/otzaria-library-index.provenance.json").write_text(json.dumps(provenance))
        return {"INDEX_RUNS": run.parent, "OTZARIA_INDEX_RUN": "123"}

    def test_a_dry_run_builds_for_an_index_dry_run_before_its_release(self):
        env = {**self.index_dry_run(), "args": ("--family", WINDOWS)}
        self.provenance.unlink()
        p, calls = self.run_driver(TO_EMBED=0, **env)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("gh run download 123 --repo o/r --name library-index-dry-run-log ", "\n".join(calls))
        self.assertEqual(len([c for c in calls if "keyed_gates.py" in c]), 1)
        for mode in ("base", "auto"):   # a run that publishes refuses it before anything
            with self.subTest(mode=mode):
                self.calls.unlink(missing_ok=True)
                p, calls = self.run_driver(mode=mode, TO_EMBED=0, **env)
                self.assertEqual((p.returncode, calls), (64, []), p.stdout + p.stderr)
                self.assertIn("a run that publishes reads the released index", p.stdout)

    def test_only_this_repositorys_index_dry_run_of_the_same_release_is_read(self):
        out = self.root / "provenance.json"
        def read(run_id="123", **run):
            env = {**os.environ, "CALLS": str(self.calls), "ASSETS": "none", "UPLOADED": "none", "INDEX_RUNS": str(self.index_dry_run(**run)["INDEX_RUNS"])}
            p = subprocess.run([sys.executable, HERE / "dry_run_provenance.py", "--repo", "o/r", "--run-id", run_id, "--tag", TAG,
                                "--out", out, "--gh", self.root / "bin/gh"], env=env, capture_output=True, text=True)
            return p.returncode, p.stderr
        self.assertEqual(read(), (0, ""))
        self.assertEqual(json.loads(out.read_text())["channel"], "dry-run")
        out.unlink()
        for run, why in (({"path": ".github/workflows/build-library-vectors.yml"}, "not a successful one of .github/workflows/build-library-index.yml"),
                         ({"conclusion": "failure"}, "is a failure run of"), ({"channel": "released"}, "is a released index, not a dry run's"),
                         ({"libraryReleaseTag": "v31-20261001120000"}, f"is of v31-20261001120000, not of {TAG}"),
                         ({"artifact": "library-index-dry-run"}, "library-index-dry-run-log"), ({"run_id": "../1"}, "is not the id of a workflow run")):
            with self.subTest(run):
                code, log = read(**run)
                self.assertEqual((code, out.exists()), (1, False), log)
                self.assertIn(why, log)

    def test_a_family_installed_from_its_segment_is_not_built(self):
        (self.root / "bundled").write_text("test/windows\n")
        p, calls = self.run_driver(mode="base", TO_EMBED=0, args=("--family", WINDOWS))
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertIn("test/windows: applications install it from its segment, which is not built here", p.stderr)
        self.assertEqual(calls, [])

    def host_without_room_for_the_keyed_layout(self):
        """Run 50734154492's host: room for the largest stage the early gates admit, none for the keyed layout.

        Every capacity.py check sees exactly the largest single stage of its estimate free.
        The Windows host then holds nothing once the keyed family's release and package exist:
        by the estimate they take base + ledger + compression_bound(base) of it.
        """
        control = self.root / "bin/control-python"
        control.write_text("#!" + sys.executable + "\n" + r'''
import json,os,runpy,shutil,sys
from pathlib import Path
args=sys.argv[1:]
if args and Path(args[0]).name=='capacity.py' and '--estimate' in args:
    sys.path.insert(0,str(Path(args[0]).parent))
    import capacity
    estimate=json.loads(Path(args[args.index('--estimate')+1]).read_text())
    free=capacity.peak_stage_admission(estimate,same_filesystem=True)['work_bytes']
    original=shutil.disk_usage
    shutil.disk_usage=lambda path: original(path)._replace(free=free)
    sys.argv=args
    runpy.run_path(args[0],run_name='__main__')
else:
    os.execv(sys.executable,[sys.executable,*args])
''')
        control.chmod(0o755)
        df = self.root / "net/df"
        df.write_text('#!/usr/bin/env bash\n'
                      'free=999999999\n'
                      'if [ "${!#}" = "$VECTORS_HOST_FREE_PATH" ] && compgen -G "$KEYED_FILES/*.manifest.json" >/dev/null; then free=0; fi\n'
                      'echo "Filesystem 1024-blocks Used Available Capacity Mounted on"\n'
                      'echo "stub 999999999 1 $free 1% ${!#}"\n')
        df.chmod(0o755)
        return {"VECTORS_CONTROL_PYTHON": control, "VECTORS_HOST_FREE_PATH": self.root,
                "KEYED_FILES": self.state / "work" / TAG / WINDOWS / "files"}

    def assert_refused_before_work_for_the_keyed_layout(self, p, calls):
        self.assertEqual(p.returncode, 2, p.stdout + p.stderr)
        # refused at the early gate: no inference, assembly or keyed work, not at step 6
        self.assertFalse([c for c in calls if "embed_worker.py" in c or "embed-shard" in c or "warehouse-add" in c
                          or "cli assemble" in c or "build-plan --keys-only" in c], calls)
        self.assertNotIn("::error::only 0.0 GiB free on Windows host", p.stdout)
        fw = self.state / "work" / TAG / WINDOWS
        estimate = json.loads((fw / "estimate.json").read_text())
        base, assembly = estimate["base_upper_bytes"], estimate["assembly_additional_upper_bytes"]
        # step 6's 2 * segment.oxv, beside the base release (segment and ledger) and its package
        need = base + (assembly - 3 * base + 1) // 2 + base + (base + 127) // 128 + 16 * 1024 ** 2 + 2 * base
        report = json.loads((fw / "capacity-keyed.json").read_text())
        self.assertEqual((report["stage"], report["additional_bytes"], report["passed"]), ("keyed", need, False))
        self.assertTrue(any(c["kind"] == "wsl_host" and not c["passed"] for c in report["checks"]), report)
        self.assertIn(f"capacity: keyed needs {need} B", p.stdout + p.stderr)

    def test_a_keyed_layout_that_cannot_fit_beside_its_release_is_refused_before_inference(self):
        env = self.host_without_room_for_the_keyed_layout()
        p, calls = self.run_driver(TO_EMBED=5, args=("--family", WINDOWS), **env)
        self.assert_refused_before_work_for_the_keyed_layout(p, calls)

    def test_with_every_vector_in_the_warehouse_the_keyed_shortage_is_refused_before_assembly(self):
        # run 50734154492: "To embed: 0", so no cold preflight; it failed at step 6 after assembly and validation
        env = self.host_without_room_for_the_keyed_layout()
        p, calls = self.run_driver(TO_EMBED=0, args=("--family", WINDOWS), **env)
        self.assert_refused_before_work_for_the_keyed_layout(p, calls)

    def test_a_resume_is_not_charged_again_for_the_release_and_package_it_keeps(self):
        # Step 6 failed after the release and its package were built. The next run reuses both, so a
        # host with room for the keyed layout alone is enough: neither gate charges what is on disk.
        args = ("--family", WINDOWS)
        p, calls = self.run_driver(TO_EMBED=0, args=args, FAIL_KEYS=1)
        self.assertNotEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertTrue([c for c in calls if "cli assemble --kind base" in c])
        fw = self.state / "work" / TAG / WINDOWS
        self.assertTrue(list((fw / "files").glob("*.manifest.json")))
        estimate = json.loads((fw / "estimate.json").read_text())
        free = 2 * estimate["base_upper_bytes"]
        self.assertLess(free, estimate["assembly_additional_upper_bytes"])
        control = self.root / "bin/control-python"
        control.write_text("#!" + sys.executable + "\n" + f'''
import os,runpy,shutil,sys
from pathlib import Path
args=sys.argv[1:]
if args and Path(args[0]).name=='capacity.py' and '--estimate' in args:
    original=shutil.disk_usage
    shutil.disk_usage=lambda path: original(path)._replace(free={free})
    sys.argv=args; sys.path.insert(0,str(Path(args[0]).parent))
    runpy.run_path(args[0],run_name='__main__')
else:
    os.execv(sys.executable,[sys.executable,*args])
''')
        control.chmod(0o755)
        self.calls.unlink()
        p, calls = self.run_driver(TO_EMBED=0, args=args, VECTORS_CONTROL_PYTHON=control)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertFalse([c for c in calls if "cli assemble" in c or "artifact_io.py pack" in c and "/release/segment.oxv" in c], calls)
        self.assertTrue([c for c in calls if "build_ivf.py" in c], calls)

    def test_a_large_update_uses_one_gpu_session_per_family_before_warehouse_import(self):
        n = int(PIN["CPU_EMBED_MAX"])
        p, calls = self.run_driver(TO_EMBED=n)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        workers = [c for c in calls if "embed_worker.py" in c]
        self.assertEqual(len(workers), len(FAMILIES))
        for (name,_), worker in zip(FAMILIES,workers):
            self.assertIn("--shard-jobs ", worker)
            jobs=json.loads((self.state / "work" / TAG / name / "shard-jobs.json").read_text())
            self.assertEqual(len(jobs["jobs"]), -(-n // int(PIN["EMBED_WINDOW"])))
            self.assertEqual(jobs["jobs"][0]["skip"],0)
        self.assertFalse([c for c in calls if "cli embed-shard" in c])
        self.assertIn('"worker":"seforim-gpu-worker 1.1"', calls[self.index_of(calls, "cli assemble --kind base")])
        add = self.index_of(calls, "cli warehouse-add")
        self.assertGreater(add, self.index_of(calls, "embed_worker.py"))
        self.assertIn("--plan", calls[add])
        self.assertLess(add, self.index_of(calls, "cli assemble --kind base"))

    def test_a_small_update_is_embedded_on_the_cpu_by_the_sidecar_with_no_gpu_worker(self):
        for n in (1, 100, 958, 959, int(PIN["CPU_EMBED_MAX"]) - 1):
            with self.subTest(texts=n):
                self.reset_execution(ledger=True)
                p, calls = self.run_driver(TO_EMBED=n)
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                self.assertFalse([c for c in calls if "embed_worker.py" in c])
                package = self.state / "model-cache" / TEST_PIN["PASSAGE_PACKAGE_CHECKSUM"]
                fetch = calls[self.index_of(calls, "model_package.py fetch")]
                for arg in ("--cache " + str(self.state / "model-cache"), "--checksum " + TEST_PIN["PASSAGE_PACKAGE_CHECKSUM"],
                            "--graph " + TEST_PIN["MODEL_GRAPH"], "--repo " + TEST_PIN["MODEL_REPO"], "--revision " + TEST_PIN["MODEL_REVISION"]):
                    self.assertIn(arg + " ", fetch + " ")
                embed = self.index_of(calls, "cli embed-shard")
                self.assertGreater(embed, self.index_of(calls, "model_package.py fetch"))
                for arg in ("--plan ", "--model-file " + str(package / TEST_PIN["MODEL_GRAPH"]),
                            "--threads " + PIN["CPU_THREADS"], "--out "):
                    self.assertIn(arg, calls[embed])
                self.assertEqual(calls[embed + 1], "cli-env OTZARIA_ONNX_RUNTIME=" + str(self.ort))
                self.assertGreater(self.index_of(calls, "cli warehouse-add"), embed)
                self.assertIn('"worker":"otzaria-semantic-search embed-shard', calls[self.index_of(calls, "cli assemble --kind base")])

    def test_the_cpu_path_needs_the_venvs_onnx_runtime(self):
        self.ort.unlink()
        p, calls = self.run_driver(TO_EMBED=5)
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("ONNX Runtime", p.stdout)
        self.assertFalse([c for c in calls if "cli embed-shard" in c or "warehouse-add" in c])

    def test_the_stubs_refuse_what_the_real_tools_refuse(self):
        missing, env = self.root / "no-warehouse", dict(os.environ, CALLS=str(self.calls))
        db = self.root / "seforim.db"
        db.write_text("x")
        def plan(*args):
            return subprocess.run([str(self.root / "bin" / "build-plan"), *args, "--model", str(self.model(WINDOWS)),
                                   "--passage-quantization", "fp32", "--out", str(self.root / "work" / "plan")],
                                  env=dict(env, REAL_PYTHON=sys.executable, SCRIPTS=str(HERE)), capture_output=True, text=True).returncode
        (self.root / "work").mkdir()
        self.assertNotEqual(plan("--seforim-db", str(db), "--warehouse", str(missing)), 0)
        self.assertNotEqual(plan("--seforim-db", str(self.root / "nowhere.db"), "--warehouse", str(self.warehouse)), 0)
        self.assertEqual(plan("--seforim-db", str(db), "--warehouse", str(self.warehouse)), 0)
        shard = self.root / "shard"
        shard.mkdir()
        (shard / "shard-manifest.json").write_text("{}")
        add = subprocess.run([str(self.root / "bin" / "cli"), "warehouse-add", "--warehouse", str(missing), "--shards", str(shard)],
                             env=env, capture_output=True)
        self.assertNotEqual(add.returncode, 0)
        self.assertFalse(missing.exists())
        # a bad index is refused unless repaired; bad data is refused, repair or not
        def cli(*args):
            return subprocess.run([str(self.root / "bin" / "cli"), *args, "--warehouse", str(self.warehouse)],
                                  env=env, capture_output=True).returncode
        (self.warehouse / "index.fault").write_text("")
        self.assertEqual([cli("warehouse-verify"), cli("assemble", "--kind", "base", "--out", str(self.root / "r")),
                          cli("warehouse-verify", "--repair"), cli("warehouse-verify")], [1, 1, 0, 0])
        (self.warehouse / "data.fault").write_text("")
        self.assertEqual([cli("warehouse-verify", "--repair"), cli("warehouse-add", "--shards", str(shard))], [1, 1])

    def test_a_runner_with_no_warehouse_yet_plans_every_text_and_creates_it_on_the_first_add(self):
        shutil.rmtree(self.warehouse)
        p, calls = self.run_driver(TO_EMBED=2_000_000)      # the whole library
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertNotIn("--warehouse", next(c for c in calls if planned(c)))   # every text is planned
        add = self.index_of(calls, "cli warehouse-add")
        for arg in ("--create", "--model " + str(self.model(FIRST)), "--passage-quantization fp32",
                    "--plan "):
            self.assertIn(arg, calls[add])
        self.assertLess(add, self.index_of(calls, "cli assemble --kind base"))
        self.assertTrue((self.warehouse / "warehouse.json").exists())
        # the next family plans against the warehouse the first one created, and adds to it
        exports = [c for c in calls if planned(c)]
        self.assertEqual(len(exports), len(FAMILIES))
        for c in exports[1:]:
            self.assertIn("--warehouse " + str(self.warehouse) + " ", c)
        adds = [c for c in calls if c.startswith("cli warehouse-add")]
        self.assertEqual(len(adds), len(FAMILIES))
        self.assertFalse([c for c in adds[1:] if "--create" in c])

    def test_the_gpu_worker_fetches_the_model_at_the_pinned_revision(self):
        p, calls = self.run_driver(TO_EMBED=2_000_000)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        workers = [c for c in calls if c.startswith("py ") and "embed_worker.py" in c]
        self.assertTrue(workers)
        for c in workers:
            self.assertIn(f"--repo {TEST_PIN['MODEL_REPO']} --revision {TEST_PIN['MODEL_REVISION']} ", c + " ")

    def test_a_runner_with_a_warehouse_plans_against_it_and_adds_to_it(self):
        p, calls = self.run_driver(TO_EMBED=2_000_000)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("--warehouse " + str(self.warehouse), next(c for c in calls if planned(c)))
        self.assertNotIn("--create", calls[self.index_of(calls, "cli warehouse-add")])

    def test_a_warehouse_directory_without_its_manifest_is_refused_before_the_build(self):
        (self.warehouse / "warehouse.json").unlink()
        (self.warehouse / "vectors.f32").write_bytes(b"\0" * 1024)
        p, calls = self.run_driver(mode="base")
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("no warehouse.json", p.stdout)
        self.assertFalse([c for c in calls if "release download" in c or c.startswith(("build-plan ", "cli ", "py "))])
        self.assertEqual((self.warehouse / "vectors.f32").stat().st_size, 1024)   # never recreated over

    def test_a_warehouse_is_verified_before_the_database_downloads_and_the_plan_reads_it(self):
        p, calls = self.run_driver(TO_EMBED=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        checks = [c for c in calls if "warehouse-verify" in c]
        self.assertEqual(checks, [f"cli warehouse-verify --warehouse {self.warehouse} --repair"])
        check = calls.index(checks[0])
        self.assertLess(check, self.index_of(calls, "--pattern seforim-schema6.db.zst "))
        self.assertLess(check, self.index_of(calls, "build-plan --seforim-db "))
        self.assertIn("\nVerified:        9 record(s)", p.stdout)

    def test_a_runner_with_no_warehouse_yet_has_none_to_verify(self):
        shutil.rmtree(self.warehouse)
        p, calls = self.run_driver(TO_EMBED=5)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertFalse([c for c in calls if "warehouse-verify" in c])
        self.assertNotIn("Verified:", p.stdout)

    def test_a_warehouse_whose_data_fails_its_digests_stops_the_build_before_the_plan(self):
        (self.warehouse / "data.fault").write_text("")
        p, calls = self.run_driver(mode="base", TO_EMBED=int(PIN["CPU_EMBED_MAX"]))
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertIn("::error::warehouse-verify --repair, before the plan: The warehouse failed its check: warehouse "
                      f"{self.warehouse}: batch 2: vectors.f32 does not hash to its digest; data that fails", p.stdout)
        self.assertTrue([c for c in calls if "warehouse-verify" in c])
        self.assertFalse([c for c in calls if planned(c) or c.startswith("py ") or "seforim-schema6.db.zst" in c or "embed-shard" in c
                          or "warehouse-add" in c or "release create" in c])

    def test_a_warehouse_index_that_is_not_its_keys_is_rebuilt_before_the_plan_and_the_build_goes_on(self):
        (self.warehouse / "index.fault").write_text("")
        p, calls = self.run_driver(TO_EMBED=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("\nIndex rebuilt:   ", p.stdout)
        self.assertFalse((self.warehouse / "index.fault").exists())
        self.assertLess(self.index_of(calls, "cli warehouse-verify"), self.index_of(calls, "build-plan --seforim-db "))
        # the split read a sound index: no text the warehouse holds went to be embedded
        self.assertFalse([c for c in calls if "embed_worker.py" in c or "embed-shard" in c or "warehouse-add" in c])
        self.assertIn("dry run: built and verified", p.stdout)

    def test_an_empty_plan_on_a_runner_with_no_warehouse_stops_before_assembling(self):
        shutil.rmtree(self.warehouse)
        p, calls = self.run_driver(TO_EMBED=0)
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("no warehouse", p.stdout)
        self.assertFalse([c for c in calls if "cli assemble" in c])

    def test_the_release_is_validated_as_a_device_installs_it_before_anything_is_published(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        work, cache = self.state / "work" / TAG, self.state / "model-cache"
        fetch = calls[self.index_of(calls, "--checksum " + TEST_PIN["QUERY_PACKAGE_CHECKSUM"])]
        for arg in ("model_package.py fetch", "--cache " + str(cache), "--graph " + TEST_PIN["QUERY_GRAPH"],
                    "--repo " + TEST_PIN["MODEL_REPO"], "--revision " + TEST_PIN["MODEL_REVISION"]):
            self.assertIn(arg + " ", fetch + " ")
        validations = [i for i, c in enumerate(calls) if "keyed_gates.py" in c]
        self.assertEqual(len(validations), len(FAMILIES))
        for (name, prefix), i in zip(FAMILIES, validations):
            with self.subTest(family=name):
                fw = work / name
                keyed = fw / "keyed"
                expected = [str(HERE / "keyed_gates.py"), "--release", str(keyed / "files" / (self.stem(name) + ".manifest.json")),
                            str(keyed / "base/segment.ivf.faiss")]
                if name == WINDOWS:   # G6_FLOORS, G6_QUERIES
                    expected += ["--min-recall-10", "0.97", "--min-recall-50", "0.97", "--sample-queries", "2000"]
                expected += ["--keys", str(keyed / "files/keys.olk"), "--extras", str(keyed / "files/keys.oka"), "--plan", str(fw / "plan"),
                             "--seforim-db", str(work / "seforim.db"), "--warehouse", str(self.warehouse),
                             "--query-model", str(cache / TEST_PIN["QUERY_PACKAGE_CHECKSUM"] / TEST_PIN["QUERY_GRAPH"]),
                             "--model-identity", str(self.model(name)), "--ivf-tools", str(self.ivf_tools),
                             "--key-delta", str(self.root / "bin/key-delta"), "--zstd", str(self.root / "bin/zstd")]
                args = calls[i].split()[1:]
                self.assertEqual([Path(args[0]).name, *args[1:len(expected)]], ["keyed_gates.py", *expected[1:]])
                threads, tail = args[len(expected):len(expected) + 2], args[len(expected) + 2:]
                self.assertEqual(threads[0], "--threads")
                self.assertGreater(int(threads[1]), 0)
                self.assertEqual(tail, ["--work", str(keyed / "gates"), "--report", str(fw / "release/validation.json")])
                self.assertEqual(calls[i + 1], "gates-env TMPDIR=" + str(fw))
                assemble = next(j for j, c in enumerate(calls) if c.startswith("cli assemble --kind base --verify") and str(fw / "plan") in c)
                files = max(j for j, c in enumerate(calls) if c.startswith("cli release-files") and str(keyed) in c)
                self.assertTrue(assemble < files < i < self.index_of(calls, f"gh release create {prefix}-{TAG} "))

    def test_a_release_its_gates_do_not_pass_is_never_published(self):
        for env in ({"GATES_FAIL_FROM": 1}, {"GATES_ERROR": 1}, {"GATES_ERROR": 1, "GATES_EXIT": 137}):
            with self.subTest(env=env):
                self.reset_execution(ledger=True)
                p, calls = self.run_driver(mode="base", TO_EMBED=0, **env)
                self.assertEqual(p.returncode, 2, p.stdout + p.stderr)
                self.assertIn("::error::base validation failed; nothing is published", p.stdout)
                self.assertFalse([c for c in calls if c.startswith(("gh release create", "gh release upload", "gh release edit"))])
                self.assertFalse((self.state / "ledger-keyed").exists())

    def test_a_dry_run_its_gates_do_not_pass_fails_too(self):
        p, _ = self.run_driver(TO_EMBED=0, GATES_FAIL_FROM=1)
        self.assertEqual(p.returncode, 2, p.stdout + p.stderr)
        self.assertIn("base validation failed", p.stdout)

    def test_a_missing_tool_stops_the_build_before_it_starts(self):
        tools = "build-plan, key-delta, the IVF tools or the bundled family list is missing"
        for variable, needle in (("BUILD_PLAN", tools), ("KEY_DELTA", tools), ("IVF_TOOLS", tools), ("BUNDLED_FAMILIES", tools),
                                 ("OTZARIA_SEMANTIC_CLI", "the sidecar CLI is not at")):
            with self.subTest(tool=variable):
                self.calls.unlink(missing_ok=True)
                p, calls = self.run_driver(**{variable: str(self.root / "bin" / "nowhere")})
                self.assertNotEqual(p.returncode, 0)
                self.assertIn(needle, p.stdout)
                self.assertFalse([c for c in calls if "release download" in c])

    def test_a_publish_is_a_draft_at_the_library_commit_with_the_data_first_and_the_manifest_last(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        # the commit is resolved before the build, from the library release's tag
        resolve = self.index_of(calls, "gh api repos/o/r/commits/" + TAG)
        self.assertLess(resolve, self.index_of(calls, "gh release download"))
        create = self.index_of(calls, "gh release create vectors-" + TAG)
        for arg in ("--draft", "--target " + TAG_COMMIT, "--latest=false"):
            self.assertIn(arg, calls[create])
        for name, prefix in FAMILIES:
            with self.subTest(family=name):
                create = self.index_of(calls, f"gh release create {prefix}-{TAG} ")
                for arg in ("--draft", "--target " + TAG_COMMIT, "--prerelease=true", "--latest=false"):
                    self.assertIn(arg, calls[create])
                uploads = [c for c in calls if c.startswith(f"gh release upload {prefix}-{TAG} ")]
                self.assertTrue(all(self.index_of(calls, u) > create for u in uploads))
                names = [Path(u.split()[4]).name for u in uploads]
                self.assertEqual(names, [self.stem(name) + ".ivf.faiss.zst", "keys.olk", "keys.oka", "gates.json", "validation.json",
                                         self.stem(name) + ".manifest.json"])   # data first, the manifest last

    def test_the_draft_is_published_only_once_its_files_are_checked_and_then_the_ledger_is_persisted(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        edits = [i for i, c in enumerate(calls) if "gh release edit" in c]
        self.assertEqual(len(edits), len(FAMILIES))
        for (name, prefix), edit in zip(FAMILIES, edits):
            with self.subTest(family=name):
                release = prefix + "-" + TAG
                last_upload = max(i for i, c in enumerate(calls) if c.startswith(f"gh release upload {release} "))
                check = max(i for i,c in enumerate(calls[:edit]) if c == "gh api repos/o/r/releases/tags/" + release)
                self.assertTrue(last_upload < check < edit)
                self.assertEqual(calls[edit], "gh release edit " + release + " --repo o/r --draft=false --latest=false")
                # Published data is immutable; a final read verifies the transition.
                self.assertFalse([c for c in calls[edit + 1:] if c.startswith(f"gh release upload {release} ") or c.startswith(f"gh release edit {release} ")])
                ledger = self.state / "ledger-keyed" / self.id8(name)
                # and the base the next delta installs after
                expected = ["ledger-v30.keys", "ledger-v30.manifest.json", "pairs-v30.bin", "published.json", "base-state.json", "transaction.json", "release"]
                self.assertEqual(sorted(f.name for f in (ledger / "release").iterdir()), ["release.json", "segment.oxv"])
                if name == WINDOWS:
                    expected.append("occurrences-v30.bin")
                    self.assertEqual((ledger / "occurrences-v30.bin").read_text(), "windowed occurrence metadata\n")
                self.assertEqual(sorted(f.name for f in ledger.iterdir()), sorted(expected))
                published = json.loads((ledger / "published.json").read_text())
                self.assertEqual(published["published"], release)
                self.assertEqual(published["manifest"], self.stem(name) + ".manifest.json")
                codec, threshold = ("rot192-i8i4", "0.99") if name == WINDOWS else ("i8-sym-vec", "")
                self.assertEqual((published["kind"], published["from"], published["to"], published["base_tag"],
                                  published["deltas_since_base"], published["family"], published["codec"], published["alias_threshold"]),
                                 ("base", None, 30, release, 0, name, codec, threshold))
        self.assertEqual(sorted(p.name for p in (self.state / "ledger-keyed").iterdir()), sorted(self.id8(n) for n, _ in FAMILIES))
        self.assertEqual([p.name for p in (self.state / "ledger").iterdir()], ["rotations"])
        self.assertTrue((self.state/"work"/TAG/"checkpoints").exists())

    def test_a_draft_that_does_not_hold_the_files_built_is_never_published(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=0, SHORT_UPLOAD="gates.json")
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("final release digest mismatch", p.stdout + p.stderr)
        self.assertFalse([c for c in calls if "release edit" in c])
        self.assertFalse((self.state / "ledger-keyed").exists())

    def test_a_library_tag_that_names_no_commit_stops_before_the_build(self):
        p, calls = self.run_driver(mode="base", TAG_COMMIT="not-a-commit")
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("not a commit", p.stdout)
        self.assertFalse([c for c in calls if "release download" in c or "release create" in c])

    def test_a_publish_needs_an_authenticated_gh(self):
        p, calls = self.run_driver(mode="base", GH_UNAUTHENTICATED=1)
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("gh is not authenticated", p.stdout)
        self.assertFalse([c for c in calls if "release download" in c or "release create" in c])

    def test_a_failed_gate_stops_before_anything_is_published(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=0, VERIFY_EXIT=2)
        self.assertEqual(p.returncode, 2)
        self.assertIn("base assembly/gate failed", p.stdout)
        self.assertFalse([c for c in calls if "release create" in c or "release upload" in c or "release edit" in c
                          or "release-files" in c])
        self.assertFalse((self.state / "ledger-keyed").exists())

    def test_an_existing_vectors_release_is_never_rebuilt_in_place(self):
        for existing in ("1", "vectors-" + TAG, "vectors-windows-" + TAG):
            with self.subTest(existing=existing):
                self.calls.unlink(missing_ok=True)
                p, calls = self.run_driver(mode="base", EXISTING=existing)
                self.assertNotEqual(p.returncode, 0)
                self.assertIn("published base lacks its required manifest or gate reports", p.stdout+p.stderr)
                self.assertFalse([c for c in calls if input_download(c)])

    def assert_refused_before_the_database(self, p, calls, needle="provenance"):
        self.assertNotEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn(needle, p.stdout)
        # nothing large is fetched
        self.assertFalse([c for c in calls if (c.rstrip() + " ").find("seforim-schema6.db.zst ") >= 0 or "seforim-schema6.db.zst.part-" in c])
        self.assertFalse([c for c in calls if planned(c) or "release create" in c or "release edit" in c])
        self.assertFalse((self.state / "ledger-keyed").exists())

    def test_an_index_whose_provenance_is_not_this_releases_is_refused_before_the_database_downloads(self):
        prov = "the index provenance"
        cases = (({"libraryReleaseTag": "v29-20260927072953"}, "another release"), ({"libraryReleaseTag": None}, prov),
                 ({"seforimDbZstSha256": "f" * 64}, "another database"), ({"seforimDbZstSha256": None}, prov),
                 ({"schemaVersion": 2}, prov), ({"schemaVersion": None}, prov), ("not json", "no vectors are built"), ("", "no vectors are built"))
        for changes, needle in cases:
            with self.subTest(provenance=changes):
                self.calls.unlink(missing_ok=True)
                if isinstance(changes, str):
                    self.provenance.write_text(changes)
                else:
                    self.write_provenance(**changes)
                p, calls = self.run_driver(mode="base", TO_EMBED=0)
                self.assert_refused_before_the_database(p, calls, needle)

    def test_a_rerun_from_other_code_keeps_the_database(self):
        args = ("--family", FIRST)
        driver = self.unpinned_driver()
        p, _ = self.run_driver(TO_EMBED=0, args=args, driver=driver)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        database = self.state / "work" / TAG / "seforim.db"

        def rerun(change):
            self.calls.unlink()
            change()
            p, calls = self.run_driver(TO_EMBED=0, args=args, driver=driver)
            self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
            self.assertEqual(database.read_bytes(), self.db_bytes)
            self.assertTrue([c for c in calls if planned(c)], "the plan was not made again")
            return [c for c in calls if "seforim-schema6.db.zst" in c]

        def edit(name):
            path = driver.parent / name
            return lambda: path.write_text(path.read_text() + "\n# another commit\n")

        self.assertEqual(rerun(edit("embed_worker.py")), [])
        downloads = rerun(edit("artifact_io.py"))
        self.assertEqual(len(downloads), 1, downloads)
        downloads = rerun(lambda: (edit("embed_worker.py")(), database.write_bytes(b"damaged")))
        self.assertEqual(len(downloads), 1, downloads)

    def assert_the_planner_and_the_gates_read_the_database(self, calls):
        db = self.state / "work" / TAG / "seforim.db"
        self.assertEqual(db.read_bytes(), self.db_bytes)   # the stub zstd passes it through
        self.assertTrue([c for c in calls if c.startswith("zstd -dc --long=31 --memory=2048MB")])
        for tool in ("build-plan --seforim-db ", "keyed_gates.py"):
            self.assertIn("--seforim-db " + str(db) + " ", calls[self.index_of(calls, tool)])
        # the compressed DB is removed once expanded; only its manifest, if split, stays
        self.assertFalse([p for p in (self.state / "work" / TAG / "dl").iterdir()
                          if p.name.startswith("seforim-schema6.db.zst") and not p.name.endswith(".manifest.json")])

    @unittest.skipUnless(linux_tools(), "needs the build machine's GNU tools")
    def test_vectors_are_built_only_from_the_released_index_for_the_released_models(self):
        # A provenance that names a channel or the models is held to them before any plan.
        self.write_provenance(channel="candidate")
        p, calls = self.run_driver()
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("candidate index, not the released application's", p.stdout)
        self.assertFalse(any("cli warehouse-add" in c or planned(c) for c in calls))
        self.reset_execution()
        models = {name: {"familyId": "otzaria/Other", "chunkingIdentity": "1"} for name in (FIRST, WINDOWS)}
        self.write_provenance(channel="released", semanticModels=models, lineTextVersion=4)
        p, calls = self.run_driver()
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("would not install in the released application", p.stdout)
        self.assertFalse(any(planned(c) for c in calls))

    def test_an_index_whose_provenance_is_this_releases_is_built_with_the_database_held_to_that_digest(self):
        p, calls = self.run_driver(TO_EMBED=0)   # a dry run keeps its work directory
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertTrue(self.index_of(calls, "gh api repos/o/r/releases/tags/" + TAG)
                        < self.index_of(calls, "--pattern otzaria-library-index.provenance.json"))
        db = next(i for i, c in enumerate(calls) if "--pattern seforim-schema6.db.zst " in c+" ")
        self.assertLess(self.index_of(calls, "--pattern otzaria-library-index.provenance.json"), db)
        self.assertLess(db, self.index_of(calls, "build-plan --seforim-db "))
        self.assert_the_planner_and_the_gates_read_the_database(calls)
        p, calls = self.run_driver(mode="base", TO_EMBED=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)

    def test_a_split_database_is_identified_by_its_manifest_and_assembled_from_its_parts_held_to_it(self):
        assets = self.root / "assets" / TAG
        (assets / "seforim-schema6.db.zst").unlink()
        half = len(self.db_bytes) // 2
        chunks = {"seforim-schema6.db.zst.part-000": self.db_bytes[:half], "seforim-schema6.db.zst.part-001": self.db_bytes[half:]}
        for name, b in chunks.items():
            (assets / name).write_bytes(b)
        parts = [{"name": n, "size": len(b), "sha256": hashlib.sha256(b).hexdigest()} for n, b in chunks.items()]
        split = {"schemaVersion": 1, "archive": "seforim-schema6.db.zst", "size": len(self.db_bytes), "sha256": self.db_sha,
                 "parts": parts}
        cases = ((split, None, None),
                 # refused on the manifest alone, before any part downloads
                 (dict(split, sha256="f" * 64), "provenance", "before"), (dict(split, sha256=None), "provenance", "before"),
                 # refused once its parts are read, before anything is planned
                 (dict(split, parts=[dict(parts[0], sha256="a" * 64), parts[1]]), "part digest mismatch", "after"),
                 (dict(split, parts=parts[::-1]), "archive digest mismatch", "after"),
                 (dict(split, parts=[dict(parts[0], name="../seforim-schema6.db.zst.part-000")]), "unexpected part", "after"),
                 (dict(split, parts=[dict(parts[0], name="seforim-schema6.db.zst.part-000 x")]), "unexpected part", "after"),
                 (dict(split, parts=[dict(parts[0], name="seforim-schema6.db.zst.part-")]), "unexpected part", "after"),
                 (dict(split, parts=[dict(parts[0], name="otzaria-library-index.tar.zst.part-000")]), "unexpected part", "after"),
                 (dict(split, parts=[]), "lists no parts", "after"))
        for manifest, needle, when in cases:
            with self.subTest(manifest=manifest):
                self.reset_execution(ledger=True)
                (self.root / "uploaded.tsv").unlink(missing_ok=True)
                (assets / "seforim-schema6.db.zst.manifest.json").write_text(
                    json.dumps({k: v for k, v in manifest.items() if v is not None}))
                p, calls = self.run_driver(TO_EMBED=0)
                self.assertTrue([c for c in calls if "--pattern seforim-schema6.db.zst.manifest.json" in c])
                if needle is None:
                    self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                    for name in chunks:
                        self.assertTrue([c for c in calls if "--pattern " + name + " " in c+" "])
                    self.assert_the_planner_and_the_gates_read_the_database(calls)
                elif when == "before":
                    self.assert_refused_before_the_database(p, calls, needle)
                else:
                    self.assertNotEqual(p.returncode, 0, p.stdout + p.stderr)
                    self.assertIn(needle, p.stdout+p.stderr)
                    self.assertFalse([c for c in calls if planned(c) or "keyed_gates.py" in c])
                    self.assertFalse((self.state / "work" / TAG / "seforim.db").exists())

    def test_the_database_the_release_build_kept_on_this_machine_is_not_downloaded(self):
        kept = self.root / "input-cache" / (self.db_sha + ".blob")
        kept.parent.mkdir()
        kept.write_bytes(self.db_bytes)
        p, calls = self.run_driver(TO_EMBED=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertFalse([c for c in calls if "--pattern seforim-schema6.db.zst " in c + " "])
        self.assert_the_planner_and_the_gates_read_the_database(calls)
        self.assertTrue(kept.exists())
        # a damaged copy is never used
        self.reset_execution(ledger=True)
        kept.chmod(0o644)
        kept.write_bytes(b"damaged")
        p, calls = self.run_driver(TO_EMBED=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertTrue([c for c in calls if "--pattern seforim-schema6.db.zst " in c + " "])
        self.assert_the_planner_and_the_gates_read_the_database(calls)

    def test_a_database_that_does_not_expand_is_refused_before_the_plan(self):
        p, calls = self.run_driver(TO_EMBED=0, ZSTD_FAIL=1)
        self.assertNotEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("could not expand seforim-schema6.db.zst", p.stdout+p.stderr)
        self.assertTrue(any("--pattern seforim-schema6.db.zst " in c+" " for c in calls))
        self.assertFalse([c for c in calls if planned(c)])

    def test_a_release_that_states_no_digest_of_its_database_is_refused(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=0, NO_DIGEST=1)
        self.assert_refused_before_the_database(p, calls, "no sha256")
        (self.root / "assets" / TAG / "seforim-schema6.db.zst").unlink()
        self.calls.unlink()
        p, calls = self.run_driver(mode="base", TO_EMBED=0)
        self.assert_refused_before_the_database(p, calls, "no full DB")

    def test_state_and_work_paths_with_spaces_and_odd_characters_build_and_publish(self):
        odd = self.root / "state with spaces & 'quotes' |pipes| back\\slash"
        self.state.rename(odd)
        self.state = odd
        for n in (0, 5, int(PIN["CPU_EMBED_MAX"])):   # the warehouse alone, the CPU, the GPU
            with self.subTest(texts=n):
                self.reset_execution(ledger=True)
                (self.root / "uploaded.tsv").unlink(missing_ok=True)
                p, calls = self.run_driver(mode="base", TO_EMBED=n)
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                self.assertTrue([c for c in calls if "gh release edit" in c])
                for name, _ in FAMILIES:
                    self.assertTrue((odd / "ledger-keyed" / self.id8(name) / "published.json").exists())
        work = self.root / "work with spaces & 'quotes' |pipes|"
        p, calls = self.run_driver(TO_EMBED=5, args=("--work", str(work)))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertTrue((work / "seforim.db").exists())

    def test_newlines_in_state_and_work_reach_release_files_as_one_path(self):
        odd = self.root / "state\nwith newline"
        self.state.rename(odd)
        self.state = odd
        for work in (odd / "work" / TAG, self.root / "work\nwith newline\n"):
            with self.subTest(work=work):
                (self.root / "release-file-args.json").unlink(missing_ok=True)
                p, _ = self.run_driver(TO_EMBED=0, args=("--work", str(work)))
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                files = [json.loads(l) for l in (self.root / "release-file-args.json").read_text().splitlines()]
                self.assertEqual(files, [[str(work / name / files / (self.stem(name) + suffix))] for name, _ in FAMILIES
                                         for files, suffix in (("files", ".oxv.zst"), ("keyed/files", ".ivf.faiss.zst"))])
                self.assertTrue(all(Path(f[0]).is_file() for f in files))

    def test_work_overlapping_state_or_persistent_paths_is_refused_without_changes(self):
        alias = self.root / "state-alias"
        alias.symlink_to(self.state, target_is_directory=True)
        for persistent in ("ledger", "ledger-keyed", "keys", "ivf", "model-cache"):
            (self.state / persistent).mkdir()
            (self.state / persistent / "keep").write_text("persistent content")
        external = self.root / "external-cache"
        external.mkdir()
        (external / "keep").write_text("symlinked content")
        shutil.rmtree(self.state / "model-cache")
        (self.state / "model-cache").symlink_to(external, target_is_directory=True)
        works = [self.root, self.state, alias, alias / "work" / ".." / "..",
                 self.warehouse.parent, self.warehouse, self.warehouse / "new-scratch",
                 alias / "bin" / "new-scratch", self.state / "venv", self.state / ".lock",
                 external, external / "new-scratch", self.root / "bin"]
        works += [self.state / name for name in ("ledger", "ledger-keyed", "keys", "ivf")]
        before = {p: p.read_bytes() for p in self.root.rglob("*") if p.is_file()}
        for work in works:
            with self.subTest(work=work):
                p, calls = self.run_driver(args=("--work", str(work)))
                self.assertNotEqual(p.returncode, 0)
                self.assertIn("persistent", p.stdout + p.stderr)
                self.assertEqual(calls, [])
                self.assertEqual({path: path.read_bytes() for path in before}, before)
                self.assertFalse((self.state / ".lock").exists())

    def test_work_beside_persistent_paths_preserves_existing_scratch_and_builds(self):
        work = self.state / "warehouse-scratch"
        work.mkdir()
        (work / "old-scratch").write_text("replace me")
        p, _ = self.run_driver(TO_EMBED=0, args=("--work", str(work)))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual((work / "old-scratch").read_text(), "replace me")
        self.assertTrue((work / FIRST / "files" / (self.stem(FIRST) + ".oxv.zst")).is_file())

    def test_work_cannot_delete_custom_gh_or_zstd_executables(self):
        for variable, tool in (("GH", "gh"), ("ZSTD", "zstd")):
            with self.subTest(tool=tool):
                work = self.root / (tool + "-installation")
                (work / "bin").mkdir(parents=True)
                executable = work / "bin" / tool
                shutil.copyfile(self.root / "bin" / tool, executable)
                executable.chmod(0o755)
                before = executable.read_bytes()
                p, calls = self.run_driver(args=("--work", str(work)), **{variable: executable})
                self.assertNotEqual(p.returncode, 0)
                self.assertIn("persistent", p.stdout + p.stderr)
                self.assertEqual(calls, [])
                self.assertEqual(executable.read_bytes(), before)

    def test_without_gh_the_release_is_read_anonymously_and_held_to_its_provenance(self):
        assets = self.root / "assets" / TAG
        api = f"curl -fsSL https://api.github.com/repos/o/r/releases/tags/{TAG} -o "
        download = f"https://github.com/o/r/releases/download/{TAG}/"

        def run(**env):
            self.reset_execution()
            p, calls = self.run_driver(GH_UNAUTHENTICATED=1, TO_EMBED=0, **env)
            self.assertEqual([c for c in calls if c.startswith("gh ")], ["gh auth status"])
            return p, calls

        for label, prov, env, needle in (("this release's index", {}, {}, None),
                                         ("another release's provenance", {"libraryReleaseTag": "v29-20260801000000"}, {}, "another release"),
                                         ("no digest", {}, {"NO_DIGEST": 1}, "no sha256"),
                                         ("the release API fails", {}, {"CURL_FAIL": "api"}, "could not read the release"),
                                         ("no published_at", {}, {"NO_PUBLISHED_AT": 1}, "could not read when")):
            with self.subTest(label):
                self.write_provenance(**prov)
                p, calls = run(**env)
                if needle:
                    self.assert_refused_before_the_database(p, calls, needle)
                    continue
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                self.assertTrue([c for c in calls if c.startswith(api)])
                self.assertTrue([c for c in calls if c.endswith(download + "seforim-schema6.db.zst")])
                self.assertIn("--created-at 2026-09-30T21:38:29Z", next(c for c in calls if planned(c)))
                self.assert_the_planner_and_the_gates_read_the_database(calls)
        with self.subTest("a split DB"):
            self.write_provenance()
            (assets / "seforim-schema6.db.zst").unlink()
            (assets / "seforim-schema6.db.zst.part-000").write_bytes(self.db_bytes)
            (assets / "seforim-schema6.db.zst.manifest.json").write_text(json.dumps(
                {"archive": "seforim-schema6.db.zst", "sha256": self.db_sha,
                 "parts": [{"name": "seforim-schema6.db.zst.part-000", "size": len(self.db_bytes), "sha256": self.db_sha}]}))
            p, calls = run()
            self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
            self.assertTrue([c for c in calls if c.endswith(download + "seforim-schema6.db.zst.manifest.json")])
            self.assertTrue([c for c in calls if c.endswith(download + "seforim-schema6.db.zst.part-000")])
            self.assert_the_planner_and_the_gates_read_the_database(calls)
        with self.subTest("an asset the release lacks stops the build at its download"):
            (assets / "otzaria-library-index.provenance.json").unlink()
            p, calls = run()
            self.assertEqual(p.returncode, 22, p.stdout + p.stderr)
            self.assertIn("curl: (22) The requested URL returned error: 404", p.stderr)
            self.assertTrue(calls[-1].endswith(download + "otzaria-library-index.provenance.json"))

    def test_a_plan_for_another_release_is_refused(self):
        p, calls = self.run_driver(PLAN_TAG="v29-20260927072953")
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("another release", p.stdout)
        self.assertFalse([c for c in calls if "assemble" in c])

    def test_only_database_tags_are_accepted(self):
        for tag in ("vectors-v30-20260930165019", "v30", "lines-snapshot-sha256-" + "a" * 40):
            p, calls = self.run_driver(tag=tag)
            self.assertEqual(p.returncode, 64, tag)
            self.assertEqual(calls, [])

    def test_the_planner_is_given_the_model_the_warehouse_and_the_release(self):
        p, calls = self.run_driver(TO_EMBED=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        plan = next(c for c in calls if planned(c))
        for arg in ("--library-version 30", "--release-tag " + TAG, "--model ", "--passage-quantization fp32",
                    "--warehouse ", "--created-at 2026-09-30T21:38:29Z", "--out "):
            self.assertIn(arg, plan)
        self.assertNotIn("--chunking", plan)   # the recipe comes from the model
        # one planner for every family, each with its own model, into its own work directory
        exports = [c for c in calls if planned(c)]
        work = self.state / "work" / TAG
        self.assertEqual(len(exports), len(FAMILIES))
        for (name, _), c in zip(FAMILIES, exports):
            self.assertIn(f"--model {self.model(name)} ", c)
            self.assertIn(f"--out {work / name / 'plan'}", c)

    def test_every_family_is_built_in_order_and_the_first_is_published_before_the_next_runs(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        # the DB is fetched once, and the warehouse verified once, for every family
        self.assertEqual(len([c for c in calls if "--pattern seforim-schema6.db.zst " in c+" "]), 1)
        self.assertEqual(len([c for c in calls if "warehouse-verify" in c]), 1)
        published = self.index_of(calls, f"gh release edit vectors-{TAG} ")
        self.assertLess(published,next(i for i,c in enumerate(calls) if planned(c) and f"--model {self.model(WINDOWS)} " in c))
        self.assertLess(published, self.index_of(calls, f"gh release create vectors-windows-{TAG} "))
        self.assertNotEqual(self.id8(FIRST), self.id8(WINDOWS))   # their assets are told apart by the identity
        notes = [c for c in calls if c.startswith("gh release create")]
        self.assertEqual([c.split()[3] for c in notes], [prefix + "-" + TAG for _, prefix in FAMILIES])

    def test_a_later_familys_notes_name_it(self):
        p, _ = self.run_driver(mode="base", TO_EMBED=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        first = (self.root / f"uploaded.tsv.notes.vectors-{TAG}").read_text().splitlines()
        self.assertEqual(first[0], f"Semantic vectors for library release {TAG} (base).")
        self.assertFalse([l for l in first if l.startswith("Family:")])
        windows = (self.root / f"uploaded.tsv.notes.vectors-windows-{TAG}").read_text()
        self.assertIn(f"Family: `{WINDOWS}`, chunking identity `{MODELS[WINDOWS]['chunking_identity']}`.", windows)

    def test_each_family_retains_verified_work_for_recovery_before_the_next_starts(self):
        for mode in ("base", "dry-run"):
            with self.subTest(mode=mode):
                self.reset_execution(ledger=True)
                p,calls=self.run_driver(mode=mode,TO_EMBED=5)
                self.assertEqual(p.returncode,0,p.stdout+p.stderr)
                works=[c.split()[1:] for c in calls if c.startswith("plan-work")]
                self.assertEqual(len(works),len(FAMILIES))
                self.assertEqual((FIRST in works[0],WINDOWS in works[0]),(True,False))
                self.assertIn(FIRST,works[1])
                self.assertEqual(len([c for c in calls if c.startswith("cli warehouse-add")]),len(FAMILIES))
                for name,_ in FAMILIES:
                    fw=self.state/"work"/TAG/name
                    for required in ("plan/plan-manifest.json","release/validation.json","shards","files","warehouse-import.json","keyed/files"):
                        self.assertTrue((fw/required).exists(),required)
                self.assertTrue((self.state/"work"/TAG/"checkpoints").is_dir())

    def test_each_family_needs_the_free_space_when_it_starts(self):
        # a df that finds the disk full once the first family is complete
        df = self.root / "df-stub"
        df.mkdir()
        (df / "df").write_text("""#!/usr/bin/env bash
free=2000000; [ ! -f "$FIRST_COMPLETE" ] || free=10
echo "Filesystem 1024-blocks Used Available Capacity Mounted on"
echo "stub 1 1 $free 1% /"
""")
        (df / "df").chmod(0o755)
        path = os.pathsep.join([str(df), str(self.root / "net"), os.environ["PATH"]])
        p, calls = self.run_driver(mode="base", TO_EMBED=0, PATH=path, VECTORS_CAPACITY_RESERVE_GIB=1, VECTORS_OVERLAP_UPLOADS="false",
                                   FIRST_COMPLETE=self.state / "work" / TAG / FIRST / "completed.json")
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertIn("::error::only 0.0 GiB free on", p.stdout)
        self.assertIn(f"family {WINDOWS} needs 0.0 GiB plus the 1.0 GiB reserve", p.stdout)
        self.assertIn(f"vectors-{TAG} stay published", p.stdout)
        self.assertTrue([c for c in calls if c.startswith(f"gh release edit vectors-{TAG} ")])
        self.assertFalse([c for c in calls if planned(c) and f"--model {self.model(WINDOWS)}" in c])

    def test_a_later_family_that_fails_leaves_the_first_published(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=0, GATES_FAIL_FOR=WINDOWS)
        self.assertEqual(p.returncode, 2, p.stdout + p.stderr)
        self.assertIn(f"the family {WINDOWS} failed; vectors-{TAG} stay published — retry it alone with --family {WINDOWS}", p.stdout)
        self.assertTrue([c for c in calls if c.startswith(f"gh release edit vectors-{TAG} ")])
        self.assertFalse([c for c in calls if f"vectors-windows-{TAG}" in c and ("release create" in c or "release edit" in c)])
        self.assertEqual([p.name for p in (self.state / "ledger-keyed").iterdir()], [self.id8(FIRST)])
        self.assertTrue((self.state / "work" / TAG / "seforim.db").exists())   # the work directory stays, as after any failure

    def test_a_first_family_that_fails_stops_before_the_next(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=0, GATES_FAIL_FOR=FIRST)
        self.assertEqual(p.returncode, 2, p.stdout + p.stderr)
        self.assertNotIn("stay published", p.stdout)
        self.assertFalse([c for c in calls if c.startswith("gh release create") or (planned(c) and f"--model {self.model(WINDOWS)}" in c)])

    def test_one_family_is_built_alone_when_named(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=0, EXISTING="vectors-" + TAG, args=("--family", WINDOWS))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual([c.split()[3] for c in calls if c.startswith("gh release create")],
                         [f"vectors-windows-{TAG}"])
        self.assertFalse([c for c in calls if f"--model {self.model(FIRST)}" in c])
        self.assertFalse([c for c in calls if c.startswith(f"gh release view vectors-{TAG} ")])

    def test_a_family_that_is_not_pinned_is_refused_before_anything_runs(self):
        for args, needle in ((("--family", "meivin-round2"), "is not a family of FAMILY_CONFIGS"),
                             (("--family", WINDOWS, "--family", "vectors-windows"), "is not a family of FAMILY_CONFIGS"),
                             (("--family", "all", "--family", WINDOWS), "--family all and --family"),
                             (("--family", WINDOWS, "--family", "all"), "--family all and --family"),
                             (("--family",), "--family needs a value")):
            with self.subTest(args=args):
                self.calls.unlink(missing_ok=True)
                p, calls = self.run_driver(args=args)
                self.assertEqual(p.returncode, 64, p.stdout + p.stderr)
                self.assertIn(needle, p.stdout)
                self.assertEqual(calls, [])

    def test_a_family_whose_identity_the_runner_lacks_stops_the_build_before_it_starts(self):
        shutil.rmtree(self.state / "bin" / "families" / WINDOWS)
        p, calls = self.run_driver()
        self.assertNotEqual(p.returncode, 0)
        self.assertIn(f"families/{WINDOWS}/model.json is missing", p.stdout)
        self.assertFalse([c for c in calls if "release download" in c])

    PREV = "v29-20260927072953"

    def identity_sha(self, name):
        """What the driver records of the plan's identity: sha256 of `jq -cS .identity`."""
        identity = plan_identity.identity_of(json.loads(self.model(name).read_text()), "i8-sym-vec")
        return hashlib.sha256((json.dumps(identity, sort_keys=True, separators=(",", ":")) + "\n").encode()).hexdigest()

    def write_chain(self, keep_release=True, chain=0, kept=True, **changes):
        """The windows family's ledger as a publish of PREV persisted it, with a chain of a base and
        `chain` deltas a device applied before it, and unless `kept` is false the key files and
        quantizers its next delta extends; changes override published.json (None drops a field), or
        with `ledger_manifest` the ledger's manifest."""
        ledger = self.state / "ledger-keyed" / self.id8(WINDOWS)
        ledger.mkdir(parents=True)
        for i in range(chain + 1 if chain else 0):
            d = ledger / "chain" / ("base" if i == 0 else f"delta-{i}")
            d.mkdir(parents=True)
            (d / "segment.oxv").write_bytes(b"a chained segment")
            v = 29 - chain + i
            (d / "release.json").write_text(json.dumps({"kind": "base" if i == 0 else "delta", "toLibraryVersion": v,
                                                        "fromLibraryVersion": 0 if i == 0 else v - 1}))
        for f in ("ledger-v29.keys", "pairs-v29.bin", "occurrences-v29.bin"):
            (ledger / f).write_text(f)
        manifest = {"library_version": 29, "passage_package": {"checksum": TEST_PIN["PASSAGE_PACKAGE_CHECKSUM"]}, "deltas_since_base": 0,
                    "codec": {"name": "rot192-i8i4", "params_sha256": "e" * 64}, "alias_threshold": 0.99}
        manifest.update(changes.pop("ledger_manifest", {}))
        (ledger / "ledger-v29.manifest.json").write_text(json.dumps(manifest))
        segment = b"the v29 base segment"
        release = {"kind": "base", "identityDigest": self.digest(WINDOWS), "fromLibraryVersion": 0, "toLibraryVersion": 29,
                   "segment": {"sha256": hashlib.sha256(segment).hexdigest(), "size": len(segment)}}
        if keep_release:
            (ledger / "release").mkdir()
            (ledger / "release" / "segment.oxv").write_bytes(segment)
            (ledger / "release" / "release.json").write_text(json.dumps(release))
        published = {"published": f"vectors-windows-{self.PREV}", "library_release_tag": self.PREV,
                     "manifest": f"otzaria-vectors-{self.id8(WINDOWS)}-v29-base.manifest.json", "manifest_sha256": "d" * 64,
                     "family": WINDOWS, "to": 29, "base_tag": f"vectors-windows-{self.PREV}", "codec": "rot192-i8i4",
                     "alias_threshold": "0.99", "epoch_sha256": "e" * 64,
                     "passage_package": TEST_PIN["PASSAGE_PACKAGE_CHECKSUM"], "plan_identity_sha256": self.identity_sha(WINDOWS),
                     "kind": "base", "from": None, "deltas_since_base": 0}
        for key, value in changes.items():
            if value is None:
                published.pop(key)
            else:
                published[key] = value
        (ledger / "published.json").write_text(json.dumps(published))
        for version in {29, 29 - chain} if kept else ():
            self.keep_delta_state(version)
        return ledger

    def run_auto(self, **env):
        """The windows family alone, as the released application's one family is built after its last release."""
        return self.run_driver(**{"mode": "auto", "TO_EMBED": 0, "args": ("--family", WINDOWS),
                                  "PUBLISHED_TAGS": f"vectors-windows-{self.PREV}", **env})

    def assert_a_base_alone(self, p, calls, why):
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        notices = [l for l in p.stdout.splitlines()
                   if l.startswith(f"::warning::vectors-windows-{TAG} is published as a base alone, with no delta: ")]
        self.assertEqual(len(notices), 1, p.stdout)
        self.assertIn(why, notices[0])
        self.assertFalse([c for c in calls if "assemble --kind delta" in c or "--keep-epoch" in c])
        self.assertFalse([c for c in calls if f"vectors-windows-delta-{TAG}" in c and c.startswith(("gh release create", "gh release upload", "gh release edit"))])
        self.assertTrue([c for c in calls if c.startswith(f"gh release edit vectors-windows-{TAG} ")])
        published = json.loads((self.state / "ledger-keyed" / self.id8(WINDOWS) / "published.json").read_text())
        self.assertEqual((published["kind"], published["published"], published["to"]), ("base", f"vectors-windows-{TAG}", 30))

    def test_auto_publishes_the_base_and_a_delta_from_the_familys_last_release(self):
        ledger = self.write_chain()
        p, calls = self.run_auto()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        fw, id8 = self.state / "work" / TAG / WINDOWS, self.id8(WINDOWS)
        # planned against its ledger, a delta and a base in the chain's epoch, both gated with it
        frozen = fw / "previous-ledger"
        prev = f"--previous {frozen} --previous-version 29"
        self.assertIn(f"--previous-ledger {frozen} ", next(c for c in calls if planned(c)))
        delta = self.index_of(calls, "cli assemble --kind delta")
        self.assertIn(f"{prev} --out {fw / 'delta'} ", calls[delta])
        base = self.index_of(calls, f"cli assemble --kind base --verify --plan {fw / 'plan'}")
        self.assertIn(f"--keep-epoch {prev} --alias-threshold 0.99 --out {fw / 'release'} ", calls[base])
        self.assertNotIn("--alias-threshold", calls[delta])   # a delta takes its chain's
        self.assertFalse([c for c in calls if "fit-rotation" in c])   # the chain's epoch is the ledger's
        self.assertTrue(delta < base)
        self.assertIn("--verify", calls[delta])
        self.assertIn("--verify", calls[base])
        self.assertEqual(len([c for c in calls if c.startswith("cli assemble") and str(fw/"plan") in c]),2)
        # published after the base, as a prerelease of its own, through a draft
        stem = f"otzaria-vectors-{id8}-v29-v30"
        dtag = f"vectors-windows-delta-{TAG}"
        create = self.index_of(calls, f"gh release create {dtag} ")
        self.assertLess(self.index_of(calls, f"gh release edit vectors-windows-{TAG} "), create)
        for arg in ("--draft", "--target " + TAG_COMMIT, "--prerelease=true", "--latest=false"):
            self.assertIn(arg, calls[create])
        self.assertIn(f"--title Library vectors delta {TAG} --notes-file", calls[create])
        self.assertIn(f"gh release edit {dtag} --repo o/r --draft=false --latest=false", calls)
        manifest = self.root / "uploaded.tsv.d" / dtag / (stem + ".manifest.json")
        notes = (self.root / f"uploaded.tsv.notes.{dtag}").read_text()
        self.assertIn(f"Manifest: `{stem}.manifest.json`, SHA-256 `{hashlib.sha256(manifest.read_bytes()).hexdigest()}`", notes)
        self.assertIn(f"a delta from v29, on the vectors of vectors-windows-{self.PREV}", notes)
        # the next chain: the base's ledger and assembly, and what was published
        published = json.loads((ledger / "published.json").read_text())
        self.assertEqual({k: published[k] for k in ("kind", "from", "to", "base_tag", "published", "delta_tag", "delta_manifest",
                                                    "deltas_since_base", "family", "codec", "plan_identity_sha256")},
                         {"kind": "delta", "from": 29, "to": 30, "base_tag": f"vectors-windows-{TAG}", "published": f"vectors-windows-{TAG}",
                          "delta_tag": dtag, "delta_manifest": stem + ".manifest.json", "deltas_since_base": 777,
                          "family": WINDOWS, "codec": "rot192-i8i4", "plan_identity_sha256": self.identity_sha(WINDOWS)})
        self.assertEqual((published["alias_threshold"], published["epoch_sha256"]), ("0.99", "e" * 64))   # the epoch stays
        self.assertEqual(published["delta_manifest_sha256"], hashlib.sha256(manifest.read_bytes()).hexdigest())
        self.assertEqual(json.loads((ledger / "ledger-v30.manifest.json").read_text())["deltas_since_base"], 0)   # the base's
        self.assertFalse((ledger / "ledger-v29.manifest.json").exists())
        self.assertEqual(json.loads((ledger / "release" / "release.json").read_text())["toLibraryVersion"], 30)
        # the chain a device that installs this delta holds: the v29 base, then this delta
        self.assertEqual(sorted(f.name for f in (ledger / "chain").iterdir()), ["base", "delta-1"])
        self.assertEqual(json.loads((ledger / "chain" / "base" / "release.json").read_text())["toLibraryVersion"], 29)
        self.assertEqual(json.loads((ledger / "chain" / "delta-1" / "release.json").read_text())["kind"], "delta")
        self.assertFalse((ledger / "chain.pending").exists())

    def test_auto_without_a_ledger_publishes_each_family_as_a_base(self):
        p, calls = self.run_driver(mode="auto", TO_EMBED=0, PUBLISHED_TAGS=f"vectors-{self.PREV} vectors-windows-{self.PREV}")
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertFalse([c for c in calls if "--previous" in c or "--keep-epoch" in c or "--kind delta" in c])
        for name, prefix in FAMILIES:
            self.assertIn(f"::warning::{prefix}-{TAG} is published as a base alone, with no delta: no ledger of {prefix} here", p.stdout)
            self.assertTrue([c for c in calls if c.startswith(f"gh release edit {prefix}-{TAG} ")])

    def test_auto_publishes_a_base_alone_when_the_chain_cannot_be_extended(self):
        newer = f"vectors-windows-v29-20260929000000"
        cases = (
            ({}, {"PUBLISHED_TAGS": f"vectors-{self.PREV}"}, "no vectors-windows release is published yet"),
            ({"published": newer}, {}, f"the ledger here is {newer}'s, and the release published last is vectors-windows-{self.PREV}"),
            ({}, {"PUBLISHED_TAGS": f"vectors-windows-{self.PREV} {newer[:-6]}235959"},
             f"the release published last is {newer[:-6]}235959"),
            ({"ledger_manifest": {"library_version": 28}}, {}, "holds no ledger of v29"),
            ({"ledger_manifest": {"passage_package": {"checksum": "0" * 64}}}, {}, "embedded with another package"),
            ({"codec": "i8-sym-vec"}, {}, "the ledger is in codec 'i8-sym-vec', and this family's is rot192-i8i4"),
            ({"alias_threshold": "0.98"}, {}, "the ledger shares short lines' vectors at '0.98', and this family at '0.99'"),
            ({"codec": None}, {}, "the ledger is in codec ''"),
            ({"plan_identity_sha256": None}, {}, "the ledger records no identity"),
            ({"plan_identity_sha256": "0" * 64}, {}, "the identity preflight requires a new epoch"),
            ({"keep_release": False}, {}, f"the base of vectors-windows-{self.PREV} is not kept beside its ledger"),
        )
        for changes, env, why in cases:
            with self.subTest(why=why):
                self.reset_execution(ledger=True)
                (self.root / "uploaded.tsv").unlink(missing_ok=True)
                self.write_chain(**changes)
                p, calls = self.run_auto(**env)
                if "identity" in why and "records" not in why:
                    plans = [c for c in calls if f"--model {self.model(WINDOWS)} " in c and planned(c)]
                    self.assertEqual(["--previous-ledger" in c for c in plans], [False])
                self.assert_a_base_alone(p, calls, why)
                # a new epoch: its rotation, and the family's alias threshold
                base = calls[self.index_of(calls, f"cli assemble --kind base --verify --plan {self.state / 'work' / TAG / WINDOWS / 'plan'}")]
                self.assertIn(" --codec rot192-i8i4 --rotation ", base)
                self.assertIn(" --alias-threshold 0.99 ", base)

    def test_a_delta_past_g7_publishes_a_base_in_the_chains_epoch_and_no_delta(self):
        ledger = self.write_chain()
        p, calls = self.run_auto(G7_FAIL="1")
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn(f"::warning::vectors-windows-{TAG} is published as a base alone, with no delta: the delta is past G7's share", p.stdout)
        plans = [c for c in calls if planned(c) and f"--model {self.model(WINDOWS)} " in c]
        self.assertEqual(len(plans), 1)   # not planned again
        fw = self.state / "work" / TAG / WINDOWS
        base = calls[self.index_of(calls, f"cli assemble --kind base --verify --plan {fw / 'plan'}")]
        self.assertIn(f"--keep-epoch --previous {fw / 'previous-ledger'} --previous-version 29 --alias-threshold 0.99 --out", base)
        self.assertFalse([c for c in calls if "fit-rotation" in c or f"vectors-windows-delta-{TAG}" in c and c.startswith(("gh release create", "gh release upload", "gh release edit"))])
        self.assertEqual(len([c for c in calls if "keyed_gates.py" in c]), 1)
        published = json.loads((ledger / "published.json").read_text())
        self.assertEqual((published["kind"], published["epoch_sha256"], published["published"]), ("base", "e" * 64, f"vectors-windows-{TAG}"))

    def test_a_new_rot192_epoch_fits_its_rotation_once_and_keeps_it(self):
        other = self.state / "ledger" / "rotations" / f"{WINDOWS}.fp32-00000000.bin"   # another warehouse's: not this one's
        other.parent.mkdir(parents=True); other.write_text("fitted on another warehouse")
        p, calls = self.run_driver(mode="base", TO_EMBED=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        fw, kept = self.state / "work" / TAG / WINDOWS, self.state / "ledger" / "rotations" / f"{ROTATION_KEY}.bin"
        fit = self.index_of(calls, "cli fit-rotation")
        self.assertEqual(calls[fit], f"cli fit-rotation --warehouse {self.warehouse} --out {fw / 'rotation.bin'}")
        base = calls[self.index_of(calls, f"cli assemble --kind base --verify --plan {fw / 'plan'}")]
        self.assertIn(f"--codec rot192-i8i4 --rotation {fw / 'rotation.bin'} --alias-threshold 0.99 --out", base)
        self.assertLess(fit, self.index_of(calls, f"cli assemble --kind base --verify --plan {fw / 'plan'}"))
        first = calls[self.index_of(calls, f"cli assemble --kind base --verify --plan {self.state / 'work' / TAG / FIRST / 'plan'}")]
        self.assertFalse([a for a in ("--codec", "--rotation", "--alias-threshold", "--keep-epoch") if a in first])
        self.assertEqual(len([c for c in calls if "fit-rotation" in c]), 1)
        epoch = hashlib.sha256(kept.read_bytes()).hexdigest()
        self.assertEqual(json.loads((self.state / "ledger-keyed" / self.id8(WINDOWS) / "published.json").read_text())["epoch_sha256"], epoch)
        self.assertEqual(json.loads((self.state / "ledger-keyed" / self.id8(FIRST) / "published.json").read_text())["epoch_sha256"], "stub-i8-sym-vec")
        # a later new epoch takes the one kept here, and fits none
        shutil.rmtree(self.state / "ledger-keyed" / self.id8(WINDOWS))
        self.reset_execution()
        p, calls = self.run_driver(mode="base", TO_EMBED=0, args=("--family", WINDOWS))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertFalse([c for c in calls if "fit-rotation" in c])
        self.assertIn(f"--rotation {kept} ", calls[self.index_of(calls, "cli assemble --kind base")])

    def test_a_rotation_fit_that_is_not_the_epoch_it_prints_stops_before_assembly(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=0, FIT_PRINTS="0" * 64, args=("--family", WINDOWS))
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertIn("fit-rotation wrote no rotation that hashes to the epoch it printed", p.stdout)
        self.assertFalse([c for c in calls if "assemble --kind" in c or "release create" in c])

    def test_fitted_rotation_is_verified_and_reused_after_validation_interruption(self):
        args=("--family",WINDOWS)
        p,calls=self.run_driver(mode="base",TO_EMBED=0,args=args,GATES_FAIL_FOR=WINDOWS)
        self.assertNotEqual(p.returncode,0,p.stdout+p.stderr)
        self.assertEqual(len([c for c in calls if "cli fit-rotation" in c]),1)
        self.assertFalse(any("gh release create" in c for c in calls))
        fw=self.state/"work"/TAG/WINDOWS
        rotation=fw/"rotation.bin"
        before=rotation.read_bytes(),rotation.stat().st_mtime_ns
        kept=self.state/"ledger/rotations"/(ROTATION_KEY+".bin")
        self.assertFalse(kept.exists())
        self.calls.unlink()
        p,calls=self.run_driver(mode="base",TO_EMBED=0,args=args)
        self.assertEqual(p.returncode,0,p.stdout+p.stderr)
        self.assertEqual((rotation.read_bytes(),rotation.stat().st_mtime_ns),before)
        self.assertIn("rotation: retained fitted epoch verified",p.stdout)
        self.assertFalse(any("cli fit-rotation" in c or "cli assemble" in c
                             or (planned(c)) for c in calls))
        self.assertEqual(kept.read_bytes(),before[0])
        self.assertTrue(any(c.startswith("gh release edit vectors-windows-"+TAG+" ") for c in calls))

    def driver_with_rotation(self, pinned, copy_name="scripts"):
        """A copy of the driver that also pins the tests' families, with rotation/<windows>.bin at `pinned` ("" pins none)."""
        copy = self.root / copy_name
        shutil.copytree(HERE, copy / "vectors")
        for name in ("db_asset_names.sh", "input_cache.py"):
            shutil.copy(SCRIPTS / name, copy / name)
        (copy / "vectors" / "rotation" / f"{WINDOWS}.bin").write_bytes(b"the committed rotation")
        (copy / "vectors" / "model-pins" / "test.env").write_text("".join(f"{key}={value}\n" for key, value in TEST_PIN.items()))
        pins = copy / "vectors" / "pins.env"
        rotations = f'ROTATIONS="{WINDOWS}={pinned}"' if pinned else 'ROTATIONS=""'
        pins.write_text(re.sub(r"^ROTATIONS=.*$", rotations, pins.read_text(), count=1, flags=re.M))
        with pins.open("a") as out:
            out.write(f'\nFAMILY_CONFIGS="models/{FIRST}:vectors models/{WINDOWS}:vectors-windows:rot192-i8i4:0.99 $FAMILY_CONFIGS"\n'
                      f'FAMILY_MODEL_PROFILES="$FAMILY_MODEL_PROFILES {FIRST}:test {WINDOWS}:test"\n'
                      f'G6_FLOORS="$G6_FLOORS {WINDOWS}=0.97,0.97"\nG6_QUERIES="$G6_QUERIES {WINDOWS}=2000"\n')
        return copy / "vectors" / DRIVER.name

    def unpinned_driver(self):
        """The driver with no rotation pinned, so a new rot192-i8i4 epoch fits one, as the tests expect."""
        driver = self.root / "unpinned" / "vectors" / DRIVER.name
        return driver if driver.exists() else self.driver_with_rotation("", "unpinned")

    def test_a_pinned_rotation_is_held_to_its_digest_and_never_fitted(self):
        good = hashlib.sha256(b"the committed rotation").hexdigest()
        driver = self.driver_with_rotation(good)
        p, calls = self.run_driver(TO_EMBED=0, driver=driver, args=("--family", WINDOWS))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertFalse([c for c in calls if "fit-rotation" in c])
        self.assertIn(f"--rotation {driver.parent / 'rotation' / (WINDOWS + '.bin')} ", calls[self.index_of(calls, "cli assemble --kind base")])
        shutil.rmtree(self.root / "scripts"); self.calls.unlink()
        p, calls = self.run_driver(TO_EMBED=0, driver=self.driver_with_rotation("0" * 64), args=("--family", WINDOWS))
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertIn("is not the rotation ROTATIONS pins", p.stdout)
        self.assertFalse([c for c in calls if "assemble --kind" in c])

    def test_a_dry_run_of_the_new_codec_keeps_recall_metrics_even_below_the_floor(self):
        summary=self.root/"summary.md"
        for env,code in (({},0),({"GATES_FAIL_FROM":1},2)):
            with self.subTest(env=env):
                self.reset_execution()
                summary.unlink(missing_ok=True)
                p,calls=self.run_driver(TO_EMBED=0,args=("--family",WINDOWS),GITHUB_STEP_SUMMARY=summary,**env)
                self.assertEqual(p.returncode,code,p.stdout+p.stderr)
                report=json.loads((self.state/"work"/TAG/WINDOWS/"release/validation.json").read_text())
                g6=next(g for g in report["gates"] if g["gate"]=="G6")
                self.assertEqual(g6["metrics"]["recallAt10"],0.991)
                self.assertEqual(g6["metrics"]["minRecallAt10"],0.98)
                self.assertEqual(report["passed"],code==0)
                if code==0:
                    self.assertIn("recall@10 0.991, recall@50 0.987, 2000 queries",p.stdout)
                    self.assertIn(WINDOWS,summary.read_text())
                self.assertFalse([c for c in calls if c.startswith("gh release create") or c.startswith("gh release upload")])

    def test_a_delta_that_fails_a_gate_or_a_validation_leaves_a_base_in_the_chains_epoch(self):
        for env, why in (({"DELTA_VERIFY_EXIT": "2"}, "a gate of the delta failed (assemble --verify exited 2)"),
                         ({"GATES_FAIL_FROM": "2"}, "the delta, installed as a device installs it, did not pass its gates"),
                         ({"GATES_FAIL_FROM": "3"}, "the delta, installed as a device installs it, did not pass its gates")):
            with self.subTest(env=env):
                self.reset_execution(ledger=True)
                (self.root / "uploaded.tsv").unlink(missing_ok=True)
                ledger = self.write_chain(chain=2)
                p, calls = self.run_auto(**env)
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                self.assertIn(f"::warning::vectors-windows-{TAG} is published as a base alone, with no delta: {why}", p.stdout)
                self.assertIn("--keep-epoch", calls[self.index_of(calls, f"cli assemble --kind base --verify --plan {self.state / 'work' / TAG / WINDOWS}")])
                self.assertFalse([c for c in calls if f"vectors-windows-delta-{TAG}" in c and c.startswith(("gh release create", "gh release upload", "gh release edit"))])
                published = json.loads((ledger / "published.json").read_text())
                self.assertEqual((published["kind"], published["epoch_sha256"]), ("base", "e" * 64))
                self.assertFalse((ledger / "chain").exists() or (ledger / "chain.pending").exists())

    def test_a_delta_that_cannot_be_assembled_falls_back_to_an_independently_validated_base(self):
        ledger=self.write_chain()
        p,calls=self.run_auto(DELTA_ASSEMBLY_FAILS="1")
        self.assertEqual(p.returncode,0,p.stdout+p.stderr)
        self.assertIn("Assembly failed",p.stderr)
        self.assertTrue(any(c.startswith("gh release edit vectors-windows-"+TAG+" ") for c in calls))
        self.assertFalse(any(c.startswith("gh release create vectors-windows-delta-"+TAG+" ") for c in calls))
        report=json.loads((self.state/"work"/TAG/WINDOWS/"release/validation.json").read_text())
        self.assertTrue(report["passed"])
        self.assertEqual(json.loads((ledger/"published.json").read_text())["kind"],"base")

    def test_a_chain_as_long_as_a_device_applies_starts_again_from_the_last_base(self):
        ledger = self.write_chain(chain=7)
        p, calls = self.run_auto()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        chained = [c for c in calls if "keyed_gates.py" in c and "validation-chain.json" in c]
        self.assertEqual(chained[0].count("--release "), 9)   # its base, 7 deltas, and this one: 8 deltas
        self.assertEqual(sorted(f.name for f in (ledger / "chain").iterdir()), ["base", "delta-1"])
        self.assertEqual(json.loads((ledger / "chain" / "base" / "release.json").read_text())["toLibraryVersion"], 29)

    def test_a_delta_that_fails_to_publish_leaves_the_base_and_its_ledger(self):
        ledger = self.write_chain(chain=2)
        dtag = f"vectors-windows-delta-{TAG}"
        p, calls = self.run_auto(SHORT_UPLOAD="gates.json", SHORT_UPLOAD_TO=dtag)
        self.assertNotEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("final release digest mismatch: gates.json",p.stdout+p.stderr)
        self.assertIn(f"::warning::{dtag} remains resumable; base vectors-windows-{TAG} is published", p.stdout)
        self.assertFalse(any(c.startswith(f"gh release delete {dtag} ") for c in calls))
        self.assertTrue(json.loads((self.root/"uploaded.tsv.d"/dtag/".release.json").read_text())["draft"])
        self.assertFalse([c for c in calls if c.startswith(f"gh release edit {dtag} ")])
        published = json.loads((ledger / "published.json").read_text())
        self.assertEqual((published["kind"], published["published"], published["to"]), ("base", f"vectors-windows-{TAG}", 30))
        self.assertFalse((ledger/"chain").exists())
        self.assertTrue((ledger/"chain.pending").exists())

    def test_thresholds_are_compared_as_numbers(self):
        self.write_chain(alias_threshold="0.990")
        p, calls = self.run_auto()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertTrue([c for c in calls if c.startswith(f"gh release edit vectors-windows-delta-{TAG} ")])

    def test_an_earlier_epoch_of_the_family_is_pruned_once_a_new_one_is_published(self):
        old = self.state / "ledger-keyed" / "0badc0de"
        old.mkdir(parents=True)
        (old / "published.json").write_text(json.dumps({"published": f"vectors-windows-{self.PREV}"}))
        anchor = self.state / "ledger-keyed" / "abcdef01"
        anchor.mkdir()
        (anchor / "published.json").write_text(json.dumps({"published": f"vectors-{self.PREV}"}))
        p, calls = self.run_driver(mode="base", TO_EMBED=0, args=("--family", WINDOWS))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertFalse(old.exists())
        self.assertTrue(anchor.exists())   # another family's

    def test_a_family_config_with_fields_past_its_threshold_is_refused(self):
        driver = self.driver_with_rotation("0" * 64)
        pins = driver.parent / "pins.env"
        pins.write_text(pins.read_text().replace(":rot192-i8i4:0.99", ":rot192-i8i4:0.99:x"))
        p, calls = self.run_driver(driver=driver)
        self.assertEqual(p.returncode, 64, p.stdout + p.stderr)
        self.assertIn("has fields past <alias threshold>", p.stdout)
        self.assertEqual(calls, [])

    def test_an_unused_existing_delta_is_immutable_and_base_mode_never_looks_for_one(self):
        dtag=f"vectors-windows-delta-{TAG}"
        p,calls=self.run_auto(EXISTING=dtag)
        self.assertEqual(p.returncode,0,p.stdout+p.stderr)
        self.assertFalse(any(c.startswith((f"gh release create {dtag} ",f"gh release upload {dtag} ",
                                          f"gh release edit {dtag} ",f"gh release delete {dtag} ")) for c in calls))
        self.reset_execution(ledger=True)
        p,calls=self.run_driver(mode="base",TO_EMBED=0)
        self.assertEqual(p.returncode,0,p.stdout+p.stderr)
        # No previous release is looked for: no tag listing (release_transport tags). A paged
        # releases?…&page= read is the draft lookup of a release this run publishes.
        self.assertFalse([c for c in calls if "-delta-" in c or "--previous" in c
                          or ("releases?" in c and "&page=" not in c)])

    def test_a_mode_that_is_not_known_is_refused_before_anything_runs(self):
        p, calls = self.run_driver(mode="delta")
        self.assertEqual(p.returncode, 64)
        self.assertIn("--mode is auto, base or dry-run", p.stdout)
        self.assertEqual(calls, [])

STUB_GIT = r"""#!/usr/bin/env bash
echo "git $*" >> "$CALLS"
if [ "$1" = -C ]; then
  source=$2; shift 2
  case "$1" in
    checkout) printf '%s\n' "${!#}" > "$source/fixture-revision" ;;
    rev-parse) cat "$source/fixture-revision" ;;
    status|apply) ;;   # patch digest verification itself is real Python
  esac
  exit
fi
if [ "$1" = clone ]; then           # git clone -q --filter=blob:none <url> <dest>
  url=${@: -2:1}; dest=${@: -1}
  mkdir -p "$dest"
  case "$url" in *SeforimSemanticSearch*)   # the workspace, its sidecar crate in crates/engine
    mkdir -p "$dest/crates/engine/tools/ivf" "$dest/crates/api/src"
    touch "$dest/crates/engine/tools/ivf/build_ivf.py" "$dest/crates/engine/tools/ivf/retrain_ivf.py"
    printf 'const BUNDLED_FAMILIES: [&str; 2] = [\n    "a/b",\n    "c/d@1",\n];\n' > "$dest/crates/api/src/catalog.rs" ;;
  esac
fi
"""

STUB_CARGO = r"""#!/usr/bin/env bash
echo "cargo $*" >> "$CALLS"
bins=(); while [ $# -gt 0 ]; do case "$1" in --bin) bins+=("$2"); shift 2;; *) shift;; esac; done
mkdir -p "$CARGO_TARGET_DIR/release"
for b in "${bins[@]}"; do printf '#!/bin/sh\n' > "$CARGO_TARGET_DIR/release/$b"; chmod +x "$CARGO_TARGET_DIR/release/$b"; done
"""

# a venv made before: its python stands in for pip and for the import check
STUB_VENV_PYTHON = r"""#!/usr/bin/env bash
echo "venv-python PIP_CERT=${PIP_CERT:-} $*" >> "$CALLS"
case "${1:-}" in */runtime_ready.py) [ -f "$(dirname "$0")/.fixture-runtime-ready" ]; exit $?;; esac
if [ "${1:-}" = -m ] && [ "${2:-}" = pip ]; then touch "$(dirname "$0")/.fixture-runtime-ready"; exit; fi
if [ "${1:-}" = - ]; then cat > /dev/null; echo "venv: stub"; fi
"""


@unittest.skipUnless(linux_tools(), "needs bash, flock and install")
class ReleasedAppIdentity(unittest.TestCase):
    """released_app_identity.py: a family's identity against the released application's models."""

    HELPER = HERE / "released_app_identity.py"
    MODELS = {DAAS: {"familyId": "otzaria/Daas-P256-v1", "chunkingIdentity": "320260894818558297"}}

    def run_helper(self, provenance, identity, family=DAAS, required=True, extra=()):
        with tempfile.TemporaryDirectory() as d:
            (Path(d) / "p.json").write_text(json.dumps(provenance))
            # The identity as plan_identity.py prints it, its 64-bit integers exact.
            (Path(d) / "i.json").write_text(identity)
            args = [sys.executable, "-I", str(self.HELPER), "--provenance", str(Path(d) / "p.json"),
                    "--identity-file", str(Path(d) / "i.json"), "--family", family]
            p = subprocess.run([*args, *extra] + (["--required"] if required else []), capture_output=True, text=True)
            return p.returncode, p.stdout

    IDENTITY = ('{"identity":{"model":{"family_id":"otzaria/Daas-P256-v1",'
                '"chunking_identity":320260894818558297},"text":{"line_text_version":4,"key_version":1}},'
                '"identityDigest":"' + "a" * 64 + '"}')

    def provenance(self, **changes):
        prov = {"schemaVersion": 1, "channel": "released", "lineTextVersion": 4, "semanticModels": self.MODELS,
                "otzaria": {"sha": "4" * 40, "releaseTag": "0.9.98.3+809"}}
        prov.update(changes)
        return {k: v for k, v in prov.items() if v is not None}

    def test_vectors_the_released_application_installs_pass(self):
        self.assertEqual(self.run_helper(self.provenance(), self.IDENTITY)[0], 0)

    def test_vectors_it_would_refuse_are_neither_built_nor_skipped(self):
        cases = {
            "another chunking": self.IDENTITY.replace("320260894818558297", "320260894818558298"),
            "another model": self.IDENTITY.replace("Daas-P256-v1", "Daas-P384-v1"),
            "another line text": self.IDENTITY.replace('"line_text_version":4', '"line_text_version":5'),
        }
        for label, identity in cases.items():
            code, log = self.run_helper(self.provenance(), identity)
            self.assertEqual(code, 1, label)
            self.assertIn("would not install in the released application 0.9.98.3+809", log)

    def test_only_the_released_index_feeds_vectors(self):
        code, log = self.run_helper(self.provenance(channel="candidate"), self.IDENTITY)
        self.assertEqual(code, 1)
        self.assertIn("candidate index", log)

    def test_an_index_dry_run_feeds_only_a_run_that_asked_for_one(self):
        dry = self.provenance(channel="dry-run")
        self.assertEqual(self.run_helper(dry, self.IDENTITY)[0], 1)
        self.assertEqual(self.run_helper(dry, self.IDENTITY, extra=["--dry-run-index"])[0], 0)
        self.assertEqual(self.run_helper(self.provenance(), self.IDENTITY, extra=["--dry-run-index"])[0], 1)

    def test_an_index_from_before_the_record_is_not_held(self):
        code, log = self.run_helper(self.provenance(channel=None, semanticModels=None), self.IDENTITY)
        self.assertEqual(code, 0)
        self.assertIn("::warning::", log)

    def test_an_index_that_states_no_line_text_version_is_named_as_unchecked(self):
        code, log = self.run_helper(self.provenance(lineTextVersion=None), self.IDENTITY)
        self.assertEqual(code, 0)
        self.assertIn("::warning::the index provenance states no lineTextVersion", log)
        self.assertIn("line_text_version 4 is not held to the released application's", log)
        self.assertNotIn("::warning::", self.run_helper(self.provenance(), self.IDENTITY)[1])

    def test_a_family_the_application_lacks(self):
        self.assertEqual(self.run_helper(self.provenance(), self.IDENTITY, family=FIRST)[0], 1)
        code, log = self.run_helper(self.provenance(), self.IDENTITY, family=WINDOWS,
                                    required=False)
        self.assertEqual(code, 0)
        self.assertIn("built on request", log)

    def test_the_driver_holds_skip_and_build_to_it(self):
        driver = DRIVER.read_text()
        skip = driver[driver.index('SKIP_FAMILIES=" "'):driver.index("# A successful older invocation")]
        self.assertIn("--pattern otzaria-library-index.provenance.json", skip)
        self.assertLess(skip.index('released_identity "$name" "$identity_file"'), skip.index("release_transport.py\" inspect"))
        stage1 = driver[driver.index("# ─── 1 database"):]
        self.assertIn('released_identity "$name" "$WORK/released-identity-$name.json" "$provenance"', stage1)
        self.assertLess(stage1.index("this index was built from another database"), stage1.index("released_identity"))


class Bootstrap(unittest.TestCase):
    """bootstrap_runner.sh against stub git, cargo and venv: what it builds, records and hands pip."""

    SIDECAR_BUILD = "-p otzaria-semantic-search --features onnx-backend --bin otzaria-semantic-search"
    TOOLS_BUILD = "-p build-plan -p key-delta --bin build-plan --bin key-delta"

    @staticmethod
    def venv_stub():
        # Runtime receipt semantics are tested with real metadata separately;
        # this fixture models the bootstrap's check/install/smoke state machine.
        return STUB_VENV_PYTHON.replace(
            'case "${1:-}" in */runtime_ready.py) [ -f "$(dirname "$0")/.fixture-runtime-ready" ]; exit $?;; esac',
            r'''case "${1:-}" in */runtime_ready.py)
  if [ "${2:-}" = check ]; then
    [ -z "${FIXTURE_RUNTIME_STATUS:-}" ] || exit "$FIXTURE_RUNTIME_STATUS"
    [ -f "$(dirname "$0")/.fixture-runtime-ready" ] || exit 3
    [ -f "$4" ] || exit 4
    exit 0
  fi
  if [ "${2:-}" = smoke ]; then
    if [ "${FIXTURE_SMOKE_FAIL:-}" = 1 ]; then echo "fixture missing binary wheel" >&2; exit 5; fi
    [ -f "$(dirname "$0")/.fixture-runtime-ready" ] || exit 5
    mkdir -p "$(dirname "$4")"; printf '{}\n' > "$4"; exit 0
  fi
  exit 2;; esac''')

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        r = Path(self.tmp.name)
        self.root, self.calls, self.state = r, r / "calls.log", r / "state"
        (r / "bin").mkdir()
        python = self.state / "venv" / "bin" / "python"
        python.parent.mkdir(parents=True)
        for path, body in ((r / "bin" / "git", STUB_GIT), (r / "bin" / "cargo", STUB_CARGO), (python, self.venv_stub())):
            path.write_text(body)
            path.chmod(path.stat().st_mode | stat.S_IEXEC)
        self.ca = r / "system-ca.crt"
        self.ca.write_text("a stand-in for the system bundle")
        # the stubs, flock, and the system's tools: no other cargo
        self.path = os.pathsep.join([str(r / "bin"), os.path.dirname(shutil.which("flock")), "/usr/bin", "/bin"])

    def tearDown(self):
        self.tmp.cleanup()

    def run_bootstrap(self, args=(), **env):
        self.calls.unlink(missing_ok=True)
        e = {"PATH": self.path, "CALLS": str(self.calls), "HOME": str(self.root), "SYSTEM_CA": str(self.ca)}
        e.update({k: str(v) for k, v in env.items()})
        p = subprocess.run(["bash", str(BOOTSTRAP), "--state", str(self.state), *args], capture_output=True, text=True, env=e)
        return p, (self.calls.read_text().splitlines() if self.calls.exists() else [])

    def test_every_tool_is_built_from_one_checkout_and_dependency_target(self):
        cargo = self.root / "bin" / "cargo"
        cargo.write_text(STUB_CARGO + r"""
case "${bins[0]}" in
  otzaria-semantic-search) touch "$CARGO_TARGET_DIR/sidecar-only" ;;
  build-plan) [ -e "$CARGO_TARGET_DIR/sidecar-only" ] || exit 21; [ "${bins[1]}" = key-delta ] || exit 22 ;;
esac
""")
        p, calls = self.run_bootstrap()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        clone, = [c for c in calls if c.startswith("git clone ")]
        self.assertIn(f"https://github.com/{PIN['SIDECAR_REPO']}.git ", clone)
        self.assertEqual([c for c in calls if c.startswith("cargo ")],
                         [f"cargo build --release --locked {build}" for build in (self.SIDECAR_BUILD, self.TOOLS_BUILD)])
        self.assertFalse((self.state / "build").exists())
        self.assertTrue((self.state / "compiler-cache" / "sidecar-only").exists())

    def test_bootstrap_discards_previous_invocation_scratch_before_building(self):
        scratch = self.state / "build" / "target"
        scratch.mkdir(parents=True)
        (scratch / "stale").write_text("untrusted old output")
        cargo = self.root / "bin" / "cargo"
        cargo.write_text(STUB_CARGO + '\n[ ! -e "$CARGO_TARGET_DIR/stale" ] || exit 23\n')
        p, _ = self.run_bootstrap()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertFalse((self.state / "build").exists())

    def test_failed_shared_build_stops_and_cleans_scratch(self):
        cargo = self.root / "bin" / "cargo"
        cargo.write_text(STUB_CARGO + '\n[ "${bins[0]}" != build-plan ] || exit 19\n')
        p, calls = self.run_bootstrap()
        self.assertEqual(p.returncode, 19, p.stdout + p.stderr)
        self.assertEqual(len([c for c in calls if c.startswith("cargo ")]), 2)
        self.assertFalse((self.state / "bin" / "build-plan.rev").exists())
        self.assertFalse((self.state / "bin" / "key-delta.rev").exists())
        self.assertFalse((self.state / "build").exists())

    def test_a_sidecar_from_another_checkout_is_refused_before_patching_or_building_it(self):
        git = self.root / "bin" / "git"
        git.write_text(STUB_GIT.replace('rev-parse) cat "$source/fixture-revision" ;;',
            'rev-parse) case "$source" in */sidecar) echo 0000000000000000000000000000000000000000 ;; '
            '*) cat "$source/fixture-revision" ;; esac ;;'))
        p, calls = self.run_bootstrap()
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("wrong upstream checkout for sidecar", p.stderr)
        self.assertFalse([c for c in calls if c.startswith("cargo ")])
        self.assertFalse([c for c in calls if "/sidecar apply " in c])

    def test_every_binary_is_recorded_and_a_second_run_builds_nothing(self):
        p, calls = self.run_bootstrap()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        b = self.state / "bin"
        for name, rev, build in (
                ("otzaria-semantic-search", PIN["SIDECAR_REV"], self.SIDECAR_BUILD),
                *((tool, PIN["SIDECAR_REV"], self.TOOLS_BUILD) for tool in ("build-plan", "key-delta"))):
            self.assertTrue(os.access(b / name, os.X_OK), name)
            self.assertEqual((b / f"{name}.rev").read_text().strip(), rev, name)
            self.assertEqual((b / f"{name}.build").read_text().strip(), build, name)
            self.assertEqual((b / f"{name}.patches").read_text().strip(),
                             hashlib.sha256((HERE / "patches" / "manifest.json").read_bytes()).hexdigest(), name)
        for name, _ in CONFIGURED_FAMILIES:   # the recipes committed here
            for file in ("model.json", "chunking.json"):
                self.assertEqual((b / "families" / name / file).read_bytes(), (HERE / "models" / name / file).read_bytes())
        self.assertFalse((b / "family-model.json").exists() or (b / "chunking.json").exists())
        self.assertTrue((b / "ivf" / "build_ivf.py").is_file() and (b / "ivf" / "retrain_ivf.py").is_file())
        self.assertEqual((b / "bundled-families").read_text().split(), ["a/b", "c/d@1"])
        self.assertFalse((self.state / "build").exists())        # the build directory goes
        p, calls = self.run_bootstrap()                            # and a second run builds nothing
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertFalse([c for c in calls if c.startswith("cargo ")])
        self.assertFalse([c for c in calls if c.startswith("git clone ") or " -m pip install " in c])

    def test_a_stale_receipt_rebuilds_the_tools_built_together(self):
        p, _ = self.run_bootstrap()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        (self.state / "bin" / "key-delta.patches").write_text("stale patchset")
        p, calls = self.run_bootstrap()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        builds = [c for c in calls if c.startswith("cargo ")]
        self.assertEqual(len(builds), 1)
        self.assertIn(self.TOOLS_BUILD, builds[0])
        for name in ("build-plan", "key-delta"):
            self.assertEqual((self.state / "bin" / (name + ".build")).read_text().strip(), self.TOOLS_BUILD)
            self.assertEqual((self.state / "bin" / (name + ".patches")).read_text().strip(),
                             hashlib.sha256((HERE / "patches" / "manifest.json").read_bytes()).hexdigest())

    def test_an_interrupted_install_invalidates_both_receipts_and_recovers_together(self):
        p, _ = self.run_bootstrap()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        (self.state / "bin" / "key-delta.patches").write_text("stale")
        real_mv = shutil.which("mv")
        mover = self.root / "bin" / "mv"
        mover.write_text('#!/usr/bin/env bash\n'
                         '[ "${!#}" != "${FAIL_INSTALL_TARGET:-}" ] || exit 24\n'
                         'exec "${FIXTURE_REAL_MV:?}" "$@"\n')
        mover.chmod(0o755)
        p, _ = self.run_bootstrap(FAIL_INSTALL_TARGET=self.state / "bin" / "key-delta", FIXTURE_REAL_MV=real_mv)
        self.assertEqual(p.returncode, 24, p.stdout + p.stderr)
        for name in ("build-plan", "key-delta"):
            self.assertFalse((self.state / "bin" / (name + ".patches")).exists())
        p, calls = self.run_bootstrap(FIXTURE_REAL_MV=real_mv)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        builds = [c for c in calls if c.startswith("cargo ")]
        self.assertEqual(len(builds), 1)
        self.assertIn(self.TOOLS_BUILD, builds[0])

    def test_oversized_compiler_cache_is_removed_after_executables_are_installed(self):
        cache = self.state / "compiler-cache"
        cache.mkdir()
        (cache / "old-cache").write_bytes(b"bounded retained output")
        p, calls = self.run_bootstrap(VECTORS_COMPILER_CACHE_GIB=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertFalse(cache.exists())
        for name in ("otzaria-semantic-search", "build-plan", "key-delta"):
            self.assertTrue(os.access(self.state / "bin" / name, os.X_OK))

    def test_the_single_familys_files_make_way_for_every_familys(self):
        b = self.state / "bin"
        b.mkdir(parents=True)
        for f in ("family-model.json", "chunking.json"):
            (b / f).write_text("{}")
        p, calls = self.run_bootstrap()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertFalse((b / "family-model.json").exists() or (b / "chunking.json").exists())
        self.assertEqual(sorted(d.name for d in (b / "families").iterdir()), sorted(n for n, _ in CONFIGURED_FAMILIES))

    def test_pip_is_handed_the_system_ca_bundle_unless_it_is_told_another(self):
        for env, expected in (({}, str(self.ca)), ({"PIP_CERT": "/elsewhere/bundle.pem"}, "/elsewhere/bundle.pem"),
                              ({"SYSTEM_CA": str(self.root / "no-bundle")}, "")):
            with self.subTest(env=env):
                (self.state / "venv" / "bin" / ".fixture-runtime-ready").unlink(missing_ok=True)
                p, calls = self.run_bootstrap(**env)
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                pips = [c for c in calls if " -m pip install " in c]
                self.assertEqual(len(pips), 1)
                for c in pips:
                    self.assertTrue(c.startswith(f"venv-python PIP_CERT={expected} -m pip install "), c)
                    self.assertNotIn("--upgrade pip", c)

    def test_matching_legacy_runtime_is_adopted_after_smoke_without_pip(self):
        (self.state / "venv" / "bin" / ".fixture-runtime-ready").touch()
        p, calls = self.run_bootstrap()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertFalse([c for c in calls if " -m pip " in c])
        self.assertTrue([c for c in calls if "runtime_ready.py smoke " in c])
        self.assertTrue((self.state / "venv" / "runtime-receipt.json").is_file())

    def test_abi_or_metadata_mismatch_forces_fixed_pin_reinstall_and_smoke(self):
        p, calls = self.run_bootstrap(FIXTURE_RUNTIME_STATUS=6)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        pips = [c for c in calls if " -m pip install " in c]
        self.assertEqual(len(pips), 1)
        self.assertIn("--force-reinstall", pips[0])
        self.assertIn(PIN["TORCH_PIN"], pips[0])
        self.assertTrue((self.state / "venv" / "runtime-receipt.json").is_file())

    def test_bad_binary_smoke_has_one_repair_attempt_and_never_commits_receipt(self):
        (self.state / "venv" / "bin" / ".fixture-runtime-ready").touch()
        p, calls = self.run_bootstrap(FIXTURE_SMOKE_FAIL=1)
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("missing binary wheel", p.stderr)
        self.assertEqual(len([c for c in calls if " -m pip install " in c]), 1)
        self.assertEqual(len([c for c in calls if "runtime_ready.py smoke " in c]), 2)
        self.assertFalse((self.state / "venv" / "runtime-receipt.json").exists())

    def test_a_seed_package_is_hashed_whatever_the_state_path_holds(self):
        odd = self.root / "state with spaces & 'quotes'"
        self.state.rename(odd)
        self.state = odd
        python = odd / "venv" / "bin" / "python"   # the checksum runs in a real Python
        python.write_text(self.venv_stub() + f'[ "${{1:-}}" != -c ] || exec "{sys.executable}" "$@"\n')
        seed = self.root / "seed"
        seed.mkdir()
        (seed / DAAS_PIN["MODEL_GRAPH"]).write_bytes(b"not the pinned graph")
        (seed / "tokenizer.json").write_text("{}")
        p, calls = self.run_bootstrap(args=("--seed-model-dir", str(seed)))
        sys.path.insert(0, str(HERE))
        import model_package
        got = model_package.package_checksum(seed, DAAS_PIN["MODEL_GRAPH"])
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertIn(f"the seed package hashes to {got}, not {DAAS_PIN['PASSAGE_PACKAGE_CHECKSUM']}", p.stderr)
        self.assertFalse((odd / "model-cache" / DAAS_PIN["PASSAGE_PACKAGE_CHECKSUM"]).exists())

    def test_with_no_cargo_it_says_to_install_rustup_first(self):
        (self.root / "bin" / "cargo").unlink()
        p, calls = self.run_bootstrap()
        self.assertEqual(p.returncode, 69)
        self.assertIn("install rustup", p.stderr)
        self.assertFalse((self.state / "bin" / "otzaria-semantic-search").exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)
