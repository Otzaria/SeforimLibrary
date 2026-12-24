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
    planner and the validator, which read official books' line text from it (index schema 5);
  * a plan of fewer than CPU_EMBED_MAX texts is embedded on the CPU by the sidecar's embed-shard
    (the reference), so the GPU worker never gets a plan its parity certificate cannot cover;
  * a gate failure, an existing vectors release or a damaged index stops it before anything
    is published;
  * it publishes through a draft at the commit of the library release's tag: data first, the
    manifest last, and the draft is published only once it holds exactly the files built;
  * what it publishes is a prerelease unless the repository says otherwise, which keeps it out
    of update-release-manifest.yml and the database history;
  * nothing is published unless the plugin's validate_semantic_vectors passes the release on its
    index (G3 coverage, G4 resolution, G6 retrieval), and its report is published with the gates;
  * it persists the ledger only after a publish, one ledger per family;
  * in mode auto a family of DELTA_PREFIXES also publishes a delta from the release it published
    last, as the prerelease <prefix>-delta-<tag>, split against that release's ledger, gated, and
    validated installed after that release's base, with the base kept in the chain's codec epoch;
    any doubt about the chain (no ledger, another release's, another package, codec, alias
    threshold or identity) publishes a base in a new epoch, and a delta past G7 a base in the
    chain's epoch; such a family keeps its base beside its ledger and backs the ledger up in the
    prerelease vectors-ledger-<tag>, which a runner that lost its own restores;
  * a new rot192-i8i4 epoch takes the rotation pins.env pins, else the one the runner fitted
    before, else fits one, kept and backed up after a publish; every validation reports G6's recall;
  * it builds every family of FAMILY_CONFIGS from one index, sharing warehouses only within a
    passage package, in its order, each published as its own <prefix>-<tag>: the first family is
    published before a later family runs, and a later family's failure leaves it published.

The YAML assertions read the parsed workflow; the driver's are made by running it against stub
tools (gh, the planner, the sidecar CLI, the worker's Python, zstd) and reading what it called.
The stubs refuse what the real tools refuse (a missing warehouse, an add with no shards), so a
driver that depends on state the runner lacks fails here too.
"""

import hashlib
import io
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
import tarfile
import tempfile
import textwrap
import time
import unittest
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
KEYED = "vectors-windows-keyed"   # the test family's KEYED_RELEASE_PREFIXES entry
TAG = "v30-20260930165019"
TAG_COMMIT = "c66256253b25c0aa0b13d04e399647496f3b0bee"   # the commit TAG names (the stub gh's answer)
# (name, release prefix) of each family, in build order
CONFIGURED_FAMILIES = [(c.split(":")[0].rsplit("/", 1)[-1], c.split(":")[1]) for c in PIN["FAMILY_CONFIGS"].strip('"').split()]
# Historical codecs and recovery remain covered with explicit test-only pins.
FAMILIES = [("meivin-round2-onnx", "vectors"), ("meivin-round2-windows-onnx", "vectors-windows")]
RECOVERY_FAMILY = ("meivin-qa491-complete-notes-onnx", "vectors-qa491-complete-notes")
FIXTURE_FAMILIES = FAMILIES + CONFIGURED_FAMILIES
LEGACY_PIN = {
    "PASSAGE_PACKAGE_CHECKSUM": "4a4a2ae88a86f15ffe6069bfcefc3abd13c207cec5d7aaef52c0c59d752ade46",
    "QUERY_PACKAGE_CHECKSUM": "9e408407922b4aab26dd148cbe4b9a0e573c65591cfc799ba28e991d77d9d065",
    "QUERY_GRAPH": "seforim-embed-round2-int8.onnx", "MODEL_REPO": "otzaria/judaic-semantic-round2-onnx-zayit",
    "MODEL_REVISION": "99b8a61", "MODEL_GRAPH": "seforim-embed-round2-fp32.onnx",
}
OPT_IN_FAMILIES = [(c.split(":")[0].rsplit("/", 1)[-1], c.split(":")[1]) for c in PIN.get("OPT_IN_FAMILY_CONFIGS", "").strip('"').split()]
CATALOG_FAMILIES = [(c.split(":")[0].rsplit("/", 1)[-1], c.split(":")[1]) for c in PIN["CATALOG_FAMILY_CONFIGS"].strip('"').split()]
LEGACY, WINDOWS = FAMILIES[0][0], FAMILIES[1][0]
# family -> (recall@10, recall@50) floors pins.env sets below the validator's own
G6_FLOORS = dict((e.split("=")[0], tuple(e.split("=")[1].split(","))) for e in PIN.get("G6_FLOORS", "").strip('"').split())
G6_FLOORS["meivin-round2-windows-onnx"] = ("0.97", "0.97")
# family -> the G6 sample size pins.env sets above the validator's 200
G6_QUERIES = dict(e.split("=") for e in PIN.get("G6_QUERIES", "").strip('"').split())
G6_QUERIES["meivin-round2-windows-onnx"] = "2000"
ROTATION_KEY = f"{FAMILIES[1][0]}.fp32-4a4a2ae8"   # the windows family's rotation, fitted on the stub warehouse
CHUNKING_IDENTITY = {"meivin-round2-onnx": 2685558872390372738, "meivin-round2-windows-onnx": 320260894818558297}
CHUNKING_IDENTITY.update({"meivin-qa491-onnx": 2685558872390372738, "meivin-qa491-windows-onnx": 320260894818558297})
CHUNKING_IDENTITY["pardesqa491-windows-onnx"] = 13334152532150206612
CHUNKING_IDENTITY["daas-p256-e4l8-v2"] = 320260894818558297
CHUNKING_IDENTITY["meivin-qa491-complete-notes-onnx"] = 12470596585207933847


# The one download a published family's skip check makes: the stored index's ~1 KB provenance,
# whose record of the released application's models is part of the skip key.
PROVENANCE_PEEK = "--pattern otzaria-library-index.provenance.json --clobber"


def input_download(call):
    return "release download" in call and not call.rstrip().endswith(PROVENANCE_PEEK)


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

    def test_it_runs_after_the_index_workflow_or_by_hand_and_on_nothing_else(self):
        on = self.doc[True]
        self.assertEqual(set(on), {"workflow_run", "workflow_dispatch"})
        self.assertEqual(on["workflow_run"]["workflows"], [self.index["name"]])
        self.assertEqual(on["workflow_run"]["types"], ["completed"])
        inputs = on["workflow_dispatch"]["inputs"]
        self.assertEqual(set(inputs), {"release_tag", "mode", "family", "resume", "keyed", "retrieval_pilot", "index_run"})
        self.assertEqual(inputs["retrieval_pilot"]["options"], ["auto", "false"])
        self.assertEqual(inputs["retrieval_pilot"]["default"], "auto")
        # A run after the index workflow has no inputs: the pilot stays automatic.
        self.assertEqual(self.job["env"]["VECTORS_RETRIEVAL_PILOT"], "${{ inputs.retrieval_pilot || 'auto' }}")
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
            with tempfile.TemporaryDirectory() as d:
                out = Path(d) / "out"
                env = {**os.environ, "GITHUB_OUTPUT": str(out), "EVENT": "workflow_run",
                       "RUN_CONCLUSION": conclusion, "RUN_TITLE": f"library-index {TAG}",
                       "RUN_URL": "https://example/run/1", "PUBLISH": "true"}
                p = subprocess.run(["bash", "-c", run_text(self.gate)], env=env, capture_output=True, text=True)
                return p.returncode, p.stdout, out.read_text() if out.exists() else ""

        for conclusion in ("failure", "timed_out"):
            code, log, _ = gate(conclusion)
            self.assertEqual(code, 1, conclusion)
            self.assertIn(f"::error::The index build https://example/run/1 concluded '{conclusion}'", log)
        for conclusion in ("cancelled", "skipped"):
            code, _, output = gate(conclusion)
            self.assertEqual(code, 0, conclusion)
            self.assertIn("proceed=false", output)
        self.assertEqual(self.gate["steps"][0]["env"]["RUN_URL"], "${{ github.event.workflow_run.html_url }}")

    @unittest.skipIf(sys.platform == "win32" or not shutil.which("bash"), "needs a Linux bash")
    def test_an_index_dry_run_ends_the_gate_quietly_whatever_its_conclusion(self):
        def gate(title, conclusion):
            with tempfile.TemporaryDirectory() as d:
                out = Path(d) / "out"
                env = {**os.environ, "GITHUB_OUTPUT": str(out), "EVENT": "workflow_run", "RUN_CONCLUSION": conclusion,
                       "RUN_TITLE": title, "RUN_URL": "https://example/run/1", "PUBLISH": "true"}
                p = subprocess.run(["bash", "-c", run_text(self.gate)], env=env, capture_output=True, text=True)
                return p.returncode, p.stdout, out.read_text() if out.exists() else ""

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
            with tempfile.TemporaryDirectory() as d:
                root = Path(d)
                gh = root / "gh"
                payload = "" if record is None else json.dumps(record)
                gh.write_text(textwrap.dedent(f"""\
                    #!/usr/bin/env bash
                    if [ "$1" = run ] && [ "$2" = download ]; then
                      [ -n {shlex.quote(payload)} ] || exit 1
                      while [ $# -gt 0 ]; do [ "$1" = --dir ] && dir=$2; shift; done
                      mkdir -p "$dir"; printf '%s' {shlex.quote(payload)} > "$dir/library-index-target.json"; exit 0
                    fi
                    exit 1
                    """))
                gh.chmod(0o755)
                out = root / "out"
                env = {**os.environ, "PATH": f"{root}:{os.environ['PATH']}", "GITHUB_OUTPUT": str(out),
                       "GITHUB_REPOSITORY": "o/r", "GITHUB_SHA": "0" * 40, "EVENT": "workflow_run",
                       "RUNNER_TEMP": str(root), "RUN_ID": "77", "RUN_URL": "https://example/run/77",
                       "RUN_CONCLUSION": "success", "RUN_TITLE": title, "PUBLISH": ""}
                p = subprocess.run(["bash", "-c", run_text(self.gate)], env=env, capture_output=True, text=True)
                return p.returncode, p.stdout, out.read_text() if out.exists() else ""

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

    def test_publishing_is_opt_in(self):
        gate = run_text(self.gate)
        self.assertIn("MODE=dry-run", gate)
        self.assertIn('[ "$PUBLISH" != true ] || MODE=auto', gate)
        self.assertEqual(self.gate["steps"][0]["env"]["PUBLISH"], "${{ vars.LIBRARY_VECTORS_PUBLISH }}")

    @unittest.skipIf(sys.platform == "win32" or not shutil.which("bash"), "needs a Linux bash")
    def test_release_names_never_replace_authoritative_driver_verification(self):
        first, second = CONFIGURED_FAMILIES[0][1], CONFIGURED_FAMILIES[1][1]

        def gate(releases):
            with tempfile.TemporaryDirectory() as d:
                root = Path(d)
                (root / "releases").write_text("".join(f"{n}={s}\n" for n, s in releases.items()))
                gh = root / "gh"
                gh.write_text(textwrap.dedent(f"""\
                    #!/usr/bin/env bash
                    if [ "$1" = api ]; then cat {shlex.quote(str(PINS))}; exit; fi
                    state=$(sed -n "s/^$3=//p" {root / "releases"})
                    [ -n "$state" ] || exit 1
                    case " $* " in *" --json "*) [ "$state" = draft ] && echo true || echo false ;; esac
                    """))
                gh.chmod(0o755)
                out = root / "out"
                env = {**os.environ, "PATH": f"{root}:{os.environ['PATH']}", "GITHUB_OUTPUT": str(out),
                       "GITHUB_REPOSITORY": "o/r", "GITHUB_SHA": "0" * 40, "EVENT": "workflow_run",
                       "RUN_CONCLUSION": "success", "RUN_TITLE": f"library-index {TAG}", "PUBLISH": "true"}
                p = subprocess.run(["bash", "-c", run_text(self.gate)], env=env, capture_output=True, text=True)
                self.assertEqual(p.returncode, 0, p.stderr)
                return out.read_text(), p.stdout

        # Metadata classification cannot authenticate full identities or data assets.
        # Every valid trigger reaches the driver's authoritative pre-input inspection;
        # a complete driver-level no-op is covered by a stateful integration test.
        cases=({}, {f"{first}-{TAG}":"published"},
               {f"{first}-{TAG}":"published",f"{second}-{TAG}":"draft"},
               {f"{first}-{TAG}":"published",f"{second}-{TAG}":"published",f"{second}-delta-{TAG}":"draft"},
               {**{f"{prefix}-{TAG}":"published" for _,prefix in CONFIGURED_FAMILIES},
                f"vectors-ledger-{TAG}":"published"})
        for releases in cases:
            with self.subTest(releases=releases):
                output,log=gate(releases)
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

    def test_only_manual_recovery_can_run_the_gate_on_the_local_runner(self):
        self.assertEqual(self.gate["runs-on"],
                         "${{ github.event_name == 'workflow_dispatch' && inputs.resume && "
                         "fromJSON('[\"self-hosted\",\"otzaria-db\",\"amd-gpu\"]') || 'ubuntu-latest' }}")
        self.assertFalse(any("uses" in step for step in self.gate["steps"]))
        self.assertEqual(self.gate["timeout-minutes"], 5)
        self.assertIn("set -euo pipefail", run_text(self.gate))

    def test_a_manual_run_builds_every_family_or_one_alone(self):
        family = self.doc[True]["workflow_dispatch"]["inputs"]["family"]
        self.assertEqual(family["options"], ["all"] + [name for name, _ in CONFIGURED_FAMILIES + OPT_IN_FAMILIES + CATALOG_FAMILIES])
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
            if name == "vectors":
                self.assertEqual(job.get("timeout-minutes"),
                                 "${{ (inputs.family == 'pardesqa491-windows-onnx' || inputs.family == 'daas-p256-e4l8-v2' || inputs.family == '' || inputs.family == 'all') && 4320 || 720 }}")
            else:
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

    def test_a_publish_is_a_prerelease_unless_the_repository_says_otherwise(self):
        # a keyed run is one whatever the repository says
        self.assertEqual(self.job["env"]["LIBRARY_VECTORS_PRERELEASE"],
                         "${{ inputs.keyed && 'true' || vars.LIBRARY_VECTORS_PRERELEASE || 'true' }}")

    def test_only_a_manual_run_asks_for_the_keyed_layout_and_an_old_engines_application_is_not_told(self):
        keyed = self.doc[True]["workflow_dispatch"]["inputs"]["keyed"]
        self.assertEqual((keyed["type"], keyed["default"]), ("boolean", False))
        # a triggered run has no inputs, and no repository variable turns it on
        self.assertEqual(self.job["env"]["LIBRARY_VECTORS_KEYED"], "${{ inputs.keyed && 'true' || 'false' }}")
        self.assertNotIn("vars.LIBRARY_VECTORS_KEYED", VECTORS.read_text(encoding="utf-8"))
        self.assertEqual(self.job["outputs"], {"index_engine": "${{ steps.families.outputs.index_engine }}"})
        condition = self.doc["jobs"]["refresh_assistant"]["if"]
        for expression, python in (("&&", "and"), ("||", "or"), ("!inputs.keyed", "not keyed"), ("needs.vectors.result", "result"),
                                   ("needs.gate.outputs.mode", "mode"), ("needs.vectors.outputs.index_engine", "engine")):
            condition = condition.replace(expression, python)
        for result, mode, keyed, engine, told in (("success", "auto", None, "old", True), ("success", "auto", None, "new", True),
                                                  ("success", "base", True, "old", False), ("success", "base", True, "new", True),
                                                  ("success", "dry-run", True, "new", False), ("failure", "base", True, "new", False)):
            with self.subTest(result=result, mode=mode, keyed=keyed, engine=engine):
                self.assertIs(bool(eval(condition, {"result": result, "mode": mode, "keyed": keyed, "engine": engine})), told)

    @unittest.skipIf(sys.platform == "win32" or not shutil.which("bash"), "needs a Linux bash")
    def test_a_keyed_run_names_one_family(self):
        env = self.gate["steps"][0]["env"]
        self.assertEqual((env["INPUT_FAMILY"], env["INPUT_KEYED"]), ("${{ inputs.family }}", "${{ inputs.keyed }}"))
        for keyed, family, code in (("true", "all", 1), ("true", "", 1), ("true", "daas-p256-e4l8-v2", 0),
                                    ("false", "all", 0), ("", "", 0)):
            with self.subTest(keyed=keyed, family=family), tempfile.TemporaryDirectory() as d:
                out = Path(d) / "out"
                run = {**os.environ, "GITHUB_OUTPUT": str(out), "EVENT": "workflow_dispatch", "INPUT_TAG": TAG,
                       "INPUT_MODE": "base", "INPUT_FAMILY": family, "INPUT_KEYED": keyed}
                p = subprocess.run(["bash", "-c", run_text(self.gate)], env=run, capture_output=True, text=True)
                self.assertEqual(p.returncode, code, p.stdout + p.stderr)
                self.assertEqual(out.exists(), code == 0)

    @unittest.skipIf(sys.platform == "win32" or not shutil.which("bash"), "needs a Linux bash")
    def test_the_released_index_chooses_the_engine_and_a_manual_input_does_not(self):
        self.assertNotIn("OTZARIA_INDEX_ENGINE", json.dumps([self.job["env"], self.doc[True], self.gate]))
        step = next(s for s in self.job["steps"] if s.get("name") == "Select the families the released application requires")
        family = "daas-p256-e4l8-v2"
        for index_format, prefix, engine in (("otzaria-search-index", "vectors-daas-p256-windows-", "old"),
                                             ("otzaria_search", "vectors-daas-p256-keyed-", "new")):
            with self.subTest(engine), tempfile.TemporaryDirectory() as d:
                release = Path(d) / "assets" / TAG
                release.mkdir(parents=True)
                (release / "otzaria-library-index.provenance.json").write_text(json.dumps({
                    "channel": "released", "indexFormat": index_format, "requiredSemanticModels": [family],
                    "semanticModels": {family: {"releasePrefix": prefix}}}))
                (Path(d) / "gh").write_text(STUB_GH)
                (Path(d) / "gh").chmod(0o755)
                env = {**os.environ, "PATH": d + os.pathsep + os.environ["PATH"], "CALLS": f"{d}/calls", "UPLOADED": f"{d}/uploaded",
                       "ASSETS": f"{d}/assets", "GITHUB_ENV": f"{d}/env", "GITHUB_OUTPUT": f"{d}/output", "RUNNER_TEMP": d, "RELEASE_TAG": TAG, "GITHUB_REPOSITORY": "o/r"}
                p = subprocess.run(["bash", "-c", step["run"]], cwd=SCRIPTS.parent.parent, env=env, capture_output=True, text=True)
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                entry = next(c for c in PIN["CATALOG_FAMILY_CONFIGS"].strip('"').split() if family in c)
                self.assertEqual(Path(d, "env").read_text(), f"OTZARIA_RELEASED_FAMILY_CONFIGS={entry}\nOTZARIA_INDEX_ENGINE={engine}\n")
                self.assertEqual(Path(d, "output").read_text(), f"index_engine={engine}\n")

    @unittest.skipIf(sys.platform == "win32" or not shutil.which("bash"), "needs a Linux bash")
    def test_an_index_dry_run_is_named_by_a_dry_run_alone(self):
        self.assertEqual(self.gate["steps"][0]["env"]["INPUT_INDEX_RUN"], "${{ inputs.index_run }}")
        self.assertEqual(self.job["env"]["OTZARIA_INDEX_RUN"], "${{ inputs.index_run }}")
        for mode, index_run, code in (("dry-run", "123", 0), ("auto", "123", 1), ("base", "123", 1), ("base", "", 0)):
            with self.subTest(mode=mode, index_run=index_run), tempfile.TemporaryDirectory() as d:
                out = Path(d) / "out"
                run = {**os.environ, "GITHUB_OUTPUT": str(out), "EVENT": "workflow_dispatch", "INPUT_TAG": TAG,
                       "INPUT_MODE": mode, "INPUT_FAMILY": "all", "INPUT_KEYED": "false", "INPUT_INDEX_RUN": index_run}
                p = subprocess.run(["bash", "-c", run_text(self.gate)], env=run, capture_output=True, text=True)
                self.assertEqual((p.returncode, out.exists()), (code, code == 0), p.stdout + p.stderr)

    def test_a_prerelease_stays_out_of_the_release_manifest_and_the_history(self):
        # Why the default is a prerelease: every published release that is not one starts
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
                                                  ("vectors-qa491-" + TAG, False, False),
                                                  ("vectors-qa491-windows-" + TAG, False, False)]]
        result = subprocess.run(["jq", "-r", query], input=json.dumps(releases),
                                text=True, capture_output=True, check=True)
        self.assertEqual([json.loads(line)["tagName"] for line in result.stdout.splitlines()], [TAG])


class Pins(unittest.TestCase):
    def test_a_keyed_layout_never_takes_a_prefix_applications_read_segments_under(self):
        prefixes = dict(entry.split("=") for entry in PIN["KEYED_RELEASE_PREFIXES"].strip(chr(34)).split())
        segments = {prefix for _, prefix in CONFIGURED_FAMILIES + OPT_IN_FAMILIES + CATALOG_FAMILIES}
        self.assertEqual(prefixes, {"daas-p256-e4l8-v2": "vectors-daas-p256-keyed"})
        for prefix in prefixes.values():
            self.assertRegex(prefix, r"^vectors-[a-z0-9][a-z0-9-]*$")
            self.assertFalse([s for s in segments if f"{prefix}-{TAG}".startswith(f"{s}-")
                              or f"{s}-{TAG}".startswith(f"{prefix}-")])

    def test_qa491_uses_its_immutable_profile_and_restores_default_packages(self):
        profile = dict(line.split("=", 1) for line in (HERE / "model-pins/qa491.env").read_text().splitlines()
                       if line and not line.startswith("#") and "=" in line)
        self.assertRegex(profile["MODEL_REVISION"], r"^[0-9a-f]{40}$")
        self.assertEqual(profile["MODEL_REQUIRE_CACHE"], "true")
        self.assertEqual(profile["MODEL_REQUIRE_PRERELEASE"], "false")
        self.assertEqual(profile["MODEL_GRAPH"], "document.fp32.onnx")
        self.assertEqual(profile["QUERY_GRAPH"], "query.int8.onnx")
        script = '''HERE=$1; . "$HERE/pins.env"; . "$HERE/model_profiles.sh"
MIN_FREE_GB=7
select_model_profile meivin-qa491-onnx
printf '%s %s %s %s %s\\n' "$PASSAGE_PACKAGE_CHECKSUM" "$QUERY_GRAPH" "$MODEL_REQUIRE_CACHE" "$MODEL_REQUIRE_PRERELEASE" "$MIN_FREE_GB"
select_model_profile meivin-round2-onnx
printf '%s %s %s %s %s\\n' "$PASSAGE_PACKAGE_CHECKSUM" "$QUERY_GRAPH" "$MODEL_REQUIRE_CACHE" "$MODEL_REQUIRE_PRERELEASE" "$MIN_FREE_GB"
'''
        p = subprocess.run(["bash", "-c", script, "profiles", str(HERE)], capture_output=True, text=True, check=True)
        self.assertEqual(p.stdout.splitlines(), [profile["PASSAGE_PACKAGE_CHECKSUM"] + " query.int8.onnx true false 7",
                                                PIN["PASSAGE_PACKAGE_CHECKSUM"] + " " + PIN["QUERY_GRAPH"] + " false false 7"])

    def test_the_sidecar_and_the_planner_are_pinned_to_full_commits(self):
        pins = dict(line.split("=", 1) for line in PINS.read_text().splitlines()
                    if line and not line.startswith("#") and "=" in line)
        self.assertRegex(pins["SIDECAR_REV"], r"^[0-9a-f]{40}$")
        self.assertRegex(pins["PLUGIN_REV"], r"^[0-9a-f]{40}$")
        self.assertRegex(pins["PASSAGE_PACKAGE_CHECKSUM"], r"^[0-9a-f]{64}$")
        self.assertRegex(pins["MODEL_REVISION"], r"^[0-9a-f]{7,40}$")   # the mirror at a commit, never a branch
        self.assertEqual(pins["PASSAGE_QUANTIZATION"], "fp32")
        self.assertRegex(pins["QUERY_PACKAGE_CHECKSUM"], r"^[0-9a-f]{64}$")      # G6 measures the int8 query model
        self.assertEqual(pins["QUERY_GRAPH"], "query.int8.onnx")

    def test_every_pinned_rotation_is_committed_at_its_digest(self):
        for entry in PIN["ROTATIONS"].strip('"').split():
            family, digest = entry.split("=")
            self.assertEqual(hashlib.sha256((HERE / "rotation" / f"{family}.bin").read_bytes()).hexdigest(), digest)

    def test_the_family_released_applications_install_is_built_first_under_its_own_tag(self):
        self.assertEqual(CONFIGURED_FAMILIES, [("meivin-qa491-onnx", "vectors-qa491"),
                                    ("meivin-qa491-windows-onnx", "vectors-qa491-windows")])
        self.assertEqual(OPT_IN_FAMILIES, [("pardesqa491-windows-onnx", "vectors-pardesqa491-windows")])
        self.assertEqual(len({name for name, _ in CONFIGURED_FAMILIES}), len(CONFIGURED_FAMILIES))
        for _, prefix in CONFIGURED_FAMILIES[1:]:
            self.assertIsNone(re.match(r"^v(\d+)-", f"{prefix}-{TAG}"))
            self.assertNotEqual(f"{prefix}-{TAG}", f"vectors-{TAG}")
        self.assertNotIn("FAMILY_CONFIG", PIN)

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

STUB_EXPORT = r"""#!/usr/bin/env bash
echo "export $*" >> "$CALLS"
arg() { local wanted=$1; shift; while [ $# -gt 0 ]; do [ "$1" != "$wanted" ] || { echo "$2"; return; }; shift; done; }
if [[ " $* " = *" --identity-only "* ]]; then
  model=$(arg --model "$@"); [ -f "$model" ] || exit 1
  digest=$(sha256sum < "$model" | cut -d' ' -f1); family=${digest:0:16}
  jq -n --arg family "$family" --arg digest "$digest" --arg text "${PLAN_IDENTITY:-stub}" --arg codec "$(arg --codec "$@")" \
    '{identity:{family:$family,text:$text},identityDigest:$digest}'
  exit
fi
catalog=$(arg --source-catalog-out "$@")
if [ -n "$catalog" ]; then
  index=$(arg --index "$@"); db=$(arg --seforim-db "$@")
  [ -f "$index/meta.json" ] && [ -s "$db" ] || exit 1
  mkdir -p "$(dirname "$catalog")"
  jq -n --arg source "$(sha256sum < "$db" | cut -d' ' -f1)" '{version:1,sourceIdentity:$source,books:{}}' > "$catalog"
  result=$(jq -n --arg sha "$(sha256sum < "$catalog" | cut -d' ' -f1)" '{version:1,catalogSha256:$sha,books:0,elapsedMs:0}')
  metrics=$(arg --metrics "$@"); [ -z "$metrics" ] || echo "$result" > "$metrics"
  echo "$result"; exit
fi
metrics=$(arg --metrics "$@"); [ -z "$metrics" ] || echo '{"elapsedMs":0}' > "$metrics"
out_arg=$(arg --out "$@")
echo "export-work $(cd "${out_arg%/*}/.." && ls -A | tr '\n' ' ')" >> "$CALLS"
out=""; warehouse=""; db=""; model=""; previous=""
while [ $# -gt 0 ]; do case "$1" in --out) out=$2; shift 2;; --warehouse) warehouse=$2; shift 2;; --seforim-db) db=$2; shift 2;;
  --model) model=$2; shift 2;; --previous-ledger) previous=$2; shift 2;; *) shift;; esac; done
# as export_semantic_plan does: the previous ledger is opened, the only one in its directory
prev_version=null
if [ -n "$previous" ]; then
  prev_version=$(jq -e .library_version "$previous"/ledger-v*.manifest.json) || { echo "Could not open the previous ledger: $previous" >&2; exit 1; }
fi
[ -z "$model" ] || [ -f "$model" ] || { echo "Could not read the model identity $model" >&2; exit 1; }
# as export_semantic_plan does on a schema 5 index, which keeps official books' line text in the DB
[ -n "$db" ] || { echo "Planning failed: the document at DocAddress { segment_ord: 3, doc_id: 38119 } keeps its text in the library database, which cannot be read (pass --seforim-db)" >&2; exit 1; }
[ -s "$db" ] || { echo "Could not use the library database: $db" >&2; exit 1; }
# as export_semantic_plan does: a --warehouse is opened, and a directory without warehouse.json is none
if [ -n "$warehouse" ] && [ ! -f "$warehouse/warehouse.json" ]; then
  echo "Could not open the warehouse: $warehouse/warehouse.json: No such file or directory" >&2; exit 1
fi
# and trusts its index unverified: a bad one (index.fault) hides about half the library's vectors
[ -z "$warehouse" ] || [ ! -f "$warehouse/index.fault" ] || TO_EMBED=3173793
mkdir -p "$out"
: > "$out/embed.jsonl"
[ -z "$model" ] || cp "$model" "$out/model.json"   # what the stub assemble derives the identity digest from
package=$(jq -r '.passage_package_checksum // "4a4a2ae88a86f15ffe6069bfcefc3abd13c207cec5d7aaef52c0c59d752ade46"' "$model")
quantization=$(jq -r '.passage_quantization // "fp32"' "$model")
jq -n --arg checksum "$package" --arg quantization "$quantization" --argjson n "${TO_EMBED:-0}" '{format:"otzaria-embed-plan",version:2,records:$n,plan_sha256:("a"*64),passage_package:{checksum:$checksum,quantization:$quantization}}' > "$out/embed-manifest.json"
family=""; [ -z "$model" ] || family=$(sha256sum < "$model" | cut -c1-16)
jq -n --arg tag "${PLAN_TAG:-v30-20260930165019}" --arg family "$family" --arg text "${PLAN_IDENTITY:-stub}" --argjson prev "$prev_version" \
  '{format:"otzaria-vector-plan",version:1,identity:{family:$family,text:$text},library_release_tag:$tag,
    previous:(if $prev == null then null else {library_version:$prev} end),parity:{checked:9,mismatches:0},counts:{records:9}}' > "$out/plan-manifest.json"
printf 'records\n' > "$out/records.bin"
printf '[]\n' > "$out/books.json"
: > "$out/tombstones.bin"
"""

STUB_CLI = r"""#!/usr/bin/env bash
echo "cli $*" >> "$CALLS"
sub=$1; shift
out=""; files=(); verify=""; warehouse=""; create=""; model=""; shards=(); repair=""; plan=""
kind=""; previous=""; prevver=""; keep=""; codec=""; rotation=""; threshold=""; report=""; release=""
while [ $# -gt 0 ]; do case "$1" in
  --codec) codec=$2; shift 2;; --rotation) rotation=$2; shift 2;; --alias-threshold) threshold=$2; shift 2;;
  --kind) kind=$2; shift 2;; --previous) previous=$2; shift 2;; --previous-version) prevver=$2; shift 2;; --keep-epoch) keep=1; shift;;
  --out) out=$2; shift 2;; --plan) plan=$2; shift 2;; --files) files+=("$2"); shift 2;; --verify) verify=1; shift;;
  --report) report=$2; shift 2;; --out-dir) outdir=$2; shift 2;;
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
    # the identity is the family's: its digest, the hash of the model the plan was made with
    jq -n --arg d "$(sha256sum < "$plan/model.json" | cut -d' ' -f1)" --arg kind "${kind:-base}" --argjson from "${prevver:-0}" \
      --argjson identity "$(jq .identity "$plan/plan-manifest.json")" --arg params "$(echo "$epoch" | jq -r .params_sha256)" \
      --arg package "$(jq -r .passage_package.checksum "$plan/embed-manifest.json")" \
      --arg segment "$(sha256sum < "$out/segment.oxv" | cut -d' ' -f1)" --argjson keep "${keep:-false}" \
      '{format:"otzaria-vectors-release",formatVersion:1,identity:$identity,identityDigest:$d,kind:$kind,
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
  strip-vectors) [ -d "$outdir" ] || exit 91; printf 'vectorless' > "$outdir/stripped.oxv" ;;
  *) echo "stub cli: $sub" >&2; exit 90 ;;
esac
"""

STUB_PY = r"""#!/usr/bin/env bash
echo "py $*" >> "$CALLS"
script=$1; shift
case "$script" in */resume_compact.py|*/resume_complete_notes.py|*/build_ivf.py|*/retrain_ivf.py) exec "${REAL_PYTHON:-python3}" "$script" "$@";; esac
case "$script" in */ivf_check.py) echo '{"self_hit_rate": 1.0}'; exit 0;; esac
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
    backend='cpu' if flag('--model-kind')=='pardesqa491' or manifest['records']<int(flag('--cpu-limit','50000')) else 'gpu'
    print(json.dumps({'backend':backend,'measured':False,'reason':'test fixture threshold'}))
elif script.endswith('shard_jobs.py'):
    root=Path(flag('--shards')); root.mkdir(parents=True,exist_ok=True)
    window=int(flag('--window')); pilot=int(flag('--pilot-records','0')); jobs=[]; completed=0; intervals=[]; retained=[]
    for path in sorted(root.glob('*/shard-manifest.json')):
        value=json.loads(path.read_text())
        if value.get('plan_sha256')!=manifest['plan_sha256']: raise SystemExit('fixture shard belongs to another plan')
        for filename in ('vectors.f32','keys.bin'):
            if not (path.parent/filename).is_file(): raise SystemExit('fixture committed shard file missing')
        start=value['skip']; end=start+value['records']; intervals.append((start,end)); completed+=value['records']
        retained.append((start,str(path.parent)))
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
            'preserved_partial_directories':[],'retained_pilot_shard':min(retained)[1] if retained else None}
    Path(flag('--out')).write_text(json.dumps(result)); print(json.dumps(result))
else:
    jobs_file=flag('--shard-jobs')
    queue=json.loads(Path(jobs_file).read_text()) if jobs_file else None
    jobs=queue['jobs'] if queue else [{'out':flag('--out'),'skip':int(flag('--skip','0')),'take':int(flag('--take',str(manifest['records'])))}]
    pilot_config=flag('--retrieval-pilot-config'); pilot_done=False
    def qualify(path):
        # This fake checks the driver's hook/barrier only. The real helper's
        # cryptographic subsets and binary G6 interface have a separate suite.
        config=json.loads(Path(pilot_config).read_text())
        assert config['version']==1 and config['plan']==str(plan) and config['max_keys']==1024
        with open(os.environ['CALLS'],'a') as log: log.write(f'retrieval-pilot {pilot_config} {path}\n')
        if os.environ.get('PILOT_FAIL')=='1': raise SystemExit(74)
        output=Path(config['out']); output.mkdir(parents=True,exist_ok=True)
        (output/'fixture-pilot-passed.json').write_text(json.dumps({'passed':True,'publication_eligible':False}))
    if pilot_config and queue and queue.get('retained_pilot_shard'):
        qualify(queue['retained_pilot_shard']); pilot_done=True
    for number,job in enumerate(jobs):
        with open(os.environ['CALLS'],'a') as log: log.write(f"fixture-inference {job['skip']} {job['take']}\n")
        path=Path(job['out']); path.mkdir(parents=True,exist_ok=True)
        for name in ('vectors.f32','keys.bin'): (path/name).write_bytes(b'fixture')
        value={**job,'records':min(job['take'],manifest['records']-job['skip']),'plan_sha256':manifest['plan_sha256']}
        (path/'shard-manifest.json').write_text(json.dumps(value))
        if pilot_config and not pilot_done:
            qualify(path); pilot_done=True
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
  */retrieval_pilot.py)
    printf '{"applicable":%s}\n' "${PILOT_APPLICABLE:-true}" ;;
  */model_package.py)   # fetch: the verified package's directory on stdout
    if [ "${QA491_CACHE_MISSING:-}" = 1 ] && [ "$graph" = document.fp32.onnx ]; then exit 1; fi
    mkdir -p "$cache/$checksum"; : > "$cache/$checksum/$graph"; echo "$cache/$checksum" ;;
  *)                    # the GPU worker: a shard in --out
    mkdir -p "$out"; for f in vectors.f32 keys.bin shard-manifest.json; do : > "$out/$f"; done ;;
esac
"""

# As validate_semantic_vectors does: arguments that are wrong, or inputs that do not read, exit 2;
# a gate that failed or did not run (its inputs not given, and not skipped) exits 1, with the
# report written; every gate passed or skipped exits 0. VALIDATE_FAILS names gates that fail and
# VALIDATE_UNREADABLE makes the index unreadable, for the driver's tests.
STUB_VALIDATE = r"""#!/usr/bin/env bash
if [[ " $* " = *" --candidates "* ]]; then echo "validate-session $*" >> "$CALLS"
else echo "validate $*" >> "$CALLS"; fi
echo "validate-env TMPDIR=${TMPDIR:-}" >> "$CALLS"
if [[ " $* " = *" --candidates "* ]]; then
  exec "${REAL_PYTHON:-python3}" - "$0" "$@" <<'PY'
import json,subprocess,sys
from pathlib import Path
binary,*args=sys.argv[1:]
common=[]; owned={}; i=0
while i<len(args):
    if args[i] in ('--candidates','--report','--metrics'):
        owned[args[i]]=args[i+1]; i+=2
    else: common.append(args[i]); i+=1
document=json.loads(Path(owned['--candidates']).read_text())
if document.get('version')!=1 or not document.get('candidates'): raise SystemExit(2)
results=[]; code=0
for candidate in document['candidates']:
    # Preserve the legacy log's argument order for the independent gate checks;
    # validate-session above proves these checks share one production invocation.
    index_at=common.index('--index'); corpus=common[index_at:index_at+2]
    rest=common[:index_at]+common[index_at+2:]
    selected=[]
    for release in candidate.get('releases',[]): selected+=['--release',release]
    if candidate.get('vectors'): selected+=['--vectors',candidate['vectors']]
    if candidate.get('plan'):
        at=rest.index('--plan'); rest[at+1]=candidate['plan']
    current=subprocess.run([binary,*corpus,*selected,*rest,'--report',candidate['report']]).returncode
    path=Path(candidate['report']); path.parent.mkdir(parents=True,exist_ok=True)
    if current==2 or not path.exists(): path.write_text(json.dumps({'passed':False,'gates':[],'error':'unreadable candidate'}))
    passed=json.loads(path.read_text()).get('passed') is True
    results.append({'name':candidate['name'],'passed':passed,'report':candidate['report']})
    code=max(code,current)
aggregate={'version':1,'passed':all(r['passed'] for r in results),'candidates':results}
if '--report' in owned: Path(owned['--report']).write_text(json.dumps(aggregate))
if '--metrics' in owned: Path(owned['--metrics']).write_text(json.dumps({'passed':aggregate['passed'],'elapsedMs':0}))
raise SystemExit(code)
PY
fi
wrong() { echo "$1" >&2; exit 2; }
given=" "; releases=0; skips=""
index=""; db=""; vectors=""; plan=""; warehouse=""; model=""; identity=""; ort=""; report=""; threads=""; last_release=""
while [ $# -gt 0 ]; do
  flag=$1
  case "$flag" in
    --release) [ $# -ge 2 ] || wrong "--release needs a value"
      { [ -f "$2/segment.oxv" ] && [ -f "$2/release.json" ]; } || wrong "the releases do not install as a device installs them: $2"
      last_release=$2; releases=$((releases + 1)); shift 2; continue ;;
    --skip) case "${2:-}" in G3|G4|G6) skips="$skips $2"; shift 2; continue ;; *) wrong "--skip needs a gate" ;; esac ;;
    --index|--seforim-db|--vectors|--plan|--max-stale-hints|--warehouse|--model|--model-identity|--onnx-runtime|--queries|\
    --sample-queries|--min-recall-10|--min-recall-50|--threads|--report|--source-cache|--source-catalog|--source-catalog-sha256|--query-batch) ;;
    *) wrong "unknown argument $flag" ;;
  esac
  [ $# -ge 2 ] || wrong "$flag needs a value"
  case "$given" in *" $flag "*) wrong "$flag is given twice" ;; esac
  given="$given$flag "
  case "$flag" in
    --index) index=$2 ;; --seforim-db) db=$2 ;; --vectors) vectors=$2 ;; --plan) plan=$2 ;; --warehouse) warehouse=$2 ;; --model) model=$2 ;;
    --model-identity) identity=$2 ;; --onnx-runtime) ort=$2 ;; --report) report=$2 ;; --threads) threads=$2 ;;
  esac
  shift 2
done
n=0; for g in G3 G4 G6; do case "$skips" in *$g*) n=$((n + 1)) ;; esac; done
[ "$n" -lt 3 ] || wrong "--skip names every gate, which leaves nothing to validate"
[ -n "$index" ] || wrong "--index is required"
if [ -n "$vectors" ] && [ "$releases" -gt 0 ]; then wrong "give --vectors, or one --release or more, and not both"; fi
if [ -z "$vectors" ] && [ "$releases" -eq 0 ]; then wrong "give --vectors, or one --release or more, and not both"; fi
[ "$threads" != 0 ] || wrong "--threads is 0, and a scan needs one"
g6=""; [ -z "$warehouse" ] || g6=${g6}w; [ -z "$model" ] || g6=${g6}m; [ -z "$identity" ] || g6=${g6}i
case "$g6" in ""|wmi) ;; *) wrong "G6 needs --warehouse, --model and --model-identity together" ;; esac
{ [ -d "$index" ] && [ -z "${VALIDATE_UNREADABLE:-}" ]; } || wrong "could not validate against the index $index"
# a schema 5 index keeps official books' line text in the DB
[ -n "$db" ] || wrong "the index keeps line text in the library database: --seforim-db is required"
[ -s "$db" ] || wrong "could not use the library database $db"
[ -z "$plan" ] || [ -f "$plan/plan-manifest.json" ] || wrong "could not read the plan $plan"
if [ "$g6" = wmi ]; then
  [ -f "$warehouse/warehouse.json" ] || wrong "could not open the warehouse $warehouse"
  [ -f "$model" ] || wrong "loading the query model $model"
  [ -f "$identity" ] || wrong "could not read the model identity $identity"
  [ -z "$ort" ] || [ -f "$ort" ] || wrong "could not load ONNX Runtime from $ort"
fi
verdict() {
  case "$skips" in *$1*) echo skipped; return ;; esac
  case "${VALIDATE_FAILS:-}" in *$1*) echo failed; return ;; esac
  # VALIDATE_FAILS_FOR: the family (a part of its --model-identity path) whose G4 fails
  if [ "$1" = G4 ] && [ -n "${VALIDATE_FAILS_FOR:-}" ]; then case "$identity" in *"/${VALIDATE_FAILS_FOR}/"*) echo failed; return ;; esac; fi
  if [ "$1" = G6 ] && [ "$g6" != wmi ]; then echo notRun; return; fi
  echo passed
}
g3=$(verdict G3); g4=$(verdict G4); g6v=$(verdict G6); passed=true
for v in $g3 $g4 $g6v; do case "$v" in passed|skipped) ;; *) passed=false ;; esac; done
# VALIDATE_FAILS_FROM: a set of that many releases or more fails (a delta, or a delta's chain)
if [ -n "${VALIDATE_FAILS_FROM:-}" ] && [ "$releases" -ge "$VALIDATE_FAILS_FROM" ]; then passed=false; fi
release_identity=$(jq -r .identityDigest "$last_release/release.json" 2>/dev/null) || release_identity=""
[ -z "$report" ] || jq -n --argjson passed "$passed" --arg g3 "$g3" --arg g4 "$g4" --arg g6 "$g6v" \
  --arg digest "$release_identity" --argjson segments "$releases" --arg skipped "$skips" \
  '{tool: "validate_semantic_vectors", reportVersion: 1, passed: $passed, skipped:($skipped|split(" ")|map(select(length>0))),
    set:{identityDigest:$digest,libraryVersion:30,libraryReleaseTag:"v30-20260930165019",segments:$segments,slotsDead:0,slotsLive:9},
    gates: [{gate: "G3", status: $g3, metrics: {standaloneTextChars: 10000, windowedStandaloneChars: 8700,
      unwindowedStandaloneChars: 1300, partiallyWindowedStandaloneLines: 2, unwindowedStandaloneLines: 0, borrowedContextLines: 3}},
      {gate: "G4", status: $g4}, ({gate: "G6", status: $g6} + (if $g6 == "notRun" or $g6 == "skipped" then {} else
        {metrics: {queries: 2000, recallAt10: 0.991, recallAt50: 0.987, minRecallAt10: 0.98, minRecallAt50: 0.98}} end))]}' > "$report"
[ "$passed" = true ]
"""

STUB_ZSTD = r"""#!/usr/bin/env bash
echo "zstd $*" >> "$CALLS"
# ZSTD_FAIL fails the second streaming decode (the database), after the index.
if [ "$1" = "-dc" ]; then case " $* " in *" --memory=2048MB "*) [ -z "${ZSTD_FAIL:-}" ] || [ "$(awk '/^zstd -dc / {n++} END {print n+0}' "$CALLS")" != 2 ] || exit 1 ;; esac; cat; exit 0; fi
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
        for path, body in ((r / "bin" / "gh", STUB_GH), (r / "bin" / "export", STUB_EXPORT), (r / "bin" / "cli", STUB_CLI),
                           (r / "bin" / "py", STUB_PY), (r / "bin" / "zstd", STUB_ZSTD), (r / "bin" / "validate", STUB_VALIDATE),
                           (r / "net" / "curl", STUB_CURL)):
            path.write_text(body)
            path.chmod(path.stat().st_mode | stat.S_IEXEC)
        # a release whose index archive is two parts of a tar (the zstd stub passes it through)
        assets = r / "assets" / TAG
        assets.mkdir(parents=True)
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w") as tar:
            data = b'{"segments": []}'
            self.fixture_index_bytes = len(data)
            info = tarfile.TarInfo("index/meta.json"); info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
        archive = buf.getvalue()
        half = len(archive) // 2
        parts = {"otzaria-library-index.tar.zst.part-000": archive[:half], "otzaria-library-index.tar.zst.part-001": archive[half:]}
        for name, b in parts.items():
            (assets / name).write_bytes(b)
        self.archive_sha = hashlib.sha256(archive).hexdigest()
        self.manifest = assets / "otzaria-library-index.tar.zst.manifest.json"
        self.manifest.write_text(json.dumps({
            "schemaVersion": 1, "archive": "otzaria-library-index.tar.zst", "size": len(archive), "sha256": self.archive_sha,
            "parts": [{"name": n, "size": len(b), "sha256": hashlib.sha256(b).hexdigest()} for n, b in parts.items()]}))
        # the full DB the index was built from: the provenance is held to its digest, and so is its download
        db = b"a stand-in for the release's full database"
        self.db_bytes = db
        (assets / "seforim-schema6.db.zst").write_bytes(db)
        self.db_sha = hashlib.sha256(db).hexdigest()
        self.provenance = assets / "otzaria-library-index.provenance.json"
        self.write_provenance()
        self.state = r / "state"
        (self.state / "bin").mkdir(parents=True)
        for name, _ in FIXTURE_FAMILIES + OPT_IN_FAMILIES + CATALOG_FAMILIES + [RECOVERY_FAMILY]:
            family = self.state / "bin" / "families" / name
            family.mkdir(parents=True)
            model = {"family_id": "stub", "chunking_identity": CHUNKING_IDENTITY[name]}
            if name.startswith("meivin-qa491"):
                model["passage_package_checksum"] = "5f80c47d3310a21fcc0c2f541fbb5732ba254555ef45afc2712cab63c8a33059"
            if name == "daas-p256-e4l8-v2":
                model["passage_package_checksum"] = "42ef8fd6b4c75d5fae2831c7b685113809f660d33aba8be1326e0ed674864842"
            if name == "pardesqa491-windows-onnx":
                model["passage_package_checksum"] = "edb0b74909ef0ae63ddaa1f47e909c18dc1584908a926471636f759e2de43365"
                model["passage_quantization"] = "int8"
            (family / "model.json").write_text(json.dumps(model))
            (family / "chunking.json").write_text(json.dumps({"chunking_version": 2 if "windows" in name else 1}))
        # a runner that has built before: its warehouse (the driver's path for the fp32 package)
        self.warehouse = self.state / "warehouse" / "fp32-4a4a2ae8"
        self.warehouse.mkdir(parents=True)
        self.warehouse_manifest = json.dumps({"format": "otzaria-vector-warehouse", "version": 1,
                                               "identity": {}, "records": 0, "batches": []})
        (self.warehouse / "warehouse.json").write_text(self.warehouse_manifest)
        qa491_warehouse = self.state / "warehouse/fp32-5f80c47d"
        qa491_warehouse.mkdir(parents=True)
        (qa491_warehouse / "warehouse.json").write_text(self.warehouse_manifest)
        self.ort = self.state / "venv/lib/python3.12/site-packages/onnxruntime/capi/libonnxruntime.so.1.28.0"
        self.ort.parent.mkdir(parents=True)
        self.ort.write_bytes(b"")

    def tearDown(self):
        self.tmp.cleanup()

    def write_provenance(self, **changes):
        """The index provenance, shaped as v30's (build-library-index.yml); a change to None drops the field."""
        prov = {"schemaVersion": 1, "libraryReleaseTag": TAG, "seforimDbZstSha256": self.db_sha,
                "indexArchive": "otzaria-library-index.tar.zst", "indexArchiveSha256": self.archive_sha,
                "indexUncompressedBytes": self.fixture_index_bytes, "seforimDbUncompressedBytes": len(self.db_bytes),
                "catalogueBooks": 7803, "indexSegments": 11,
                "talmudBavliSha256": "c" * 64, "talmudVolumesDigest": "e" * 64, "talmudVolumes": 39,
                "includesPdfBooks": False, "searchEngineVersion": "0.8.7",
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
            args = (*args, "--family", LEGACY, "--family", WINDOWS)
        e = dict(os.environ, CALLS=str(self.calls), ASSETS=str(self.root / "assets"), UPLOADED=str(self.root / "uploaded.tsv"),
                 RELEASE_FILE_ARGS=str(self.root / "release-file-args.json"),
                 OTZARIA_SEMANTIC_CLI=str(self.root / "bin" / "cli"), EXPORT_SEMANTIC_PLAN=str(self.root / "bin" / "export"),
                 VECTOR_PYTHON=str(self.root / "bin" / "py"), GH=str(self.root / "bin" / "gh"), ZSTD=str(self.root / "bin" / "zstd"),
                 VALIDATE_SEMANTIC_VECTORS=str(self.root / "bin" / "validate"),
                 VECTORS_CAPACITY_RESERVE_GIB="0", VECTORS_OVERLAP_UPLOADS="false",
                 # Existing orchestration cases isolate their own behavior. The
                 # explicit auto/true pilot cases below exercise the new default.
                 VECTORS_RETRIEVAL_PILOT="false", VECTORS_PILOT_RECORDS="0",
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
            shutil.rmtree(self.state / "ledger", ignore_errors=True)
        for path in [self.calls, self.root / "uploaded.tsv", self.root / "release-file-args.json",
                     *self.root.glob("uploaded.tsv.notes.*")]:
            path.unlink(missing_ok=True)

    def model(self, name):
        return self.state / "bin" / "families" / name / "model.json"

    def install_host_df_stub(self):
        df = self.root / "net/df"
        df.write_text(STUB_DF); df.chmod(0o755)
        return {"DF_COUNT": str(self.root / "df-count"), "DF_FREE_KB": " ".join(["999999999"] * 20)}

    def candidate_builder(self):
        builder = self.root / "bin/build_semantic_index"
        builder.write_text('''#!/usr/bin/env bash
set -eu
echo "build_semantic_index $*" >> "$CALLS"
out=""; while [ $# -gt 0 ]; do case "$1" in --out) out=$2; shift 2;; *) shift;; esac; done
mkdir -p "$out"
echo '{"segments":[]}' > "$out/meta.json"
echo "{\\"semantic_projection_version\\":${REBUILT_PROJECTION:-1}}" > "$out/otzaria_index_meta.json"
''')
        builder.chmod(0o755)
        return {"BUILD_SEMANTIC_INDEX": str(builder)}

    def test_complete_notes_rebuilds_private_index_and_keeps_gpu_token_audits(self):
        name = "meivin-qa491-complete-notes-onnx"
        p, calls = self.run_driver(TO_EMBED=100000, args=("--family", name), **self.candidate_builder())
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        work = self.state / "work" / (TAG + "-complete-notes-v1")
        builder = next(c for c in calls if c.startswith("build_semantic_index "))
        self.assertIn("--source-index " + str(work / "index/index"), builder)
        self.assertIn("--seforim-db " + str(work / "seforim.db"), builder)
        export = next(c for c in calls if c.startswith("export "))
        self.assertIn("--index " + str(work / "complete-notes-index"), export)
        gpu = next(c for c in calls if "embed_worker.py" in c)
        self.assertIn("--audit-tokens", gpu)
        base = next(c for c in calls if "cli assemble --kind base" in c)
        self.assertIn("--codec i8-sym-vec", base)
        self.assertNotIn("--alias-threshold", base)
        self.assertFalse(any("cli fit-rotation" in c for c in calls))
        self.assertTrue((work / name / "shards").is_dir())
        self.assertFalse(any("release upload" in c or "release create" in c for c in calls))

    def test_complete_notes_refuses_rebuild_without_semantic_provenance(self):
        p, calls = self.run_driver(TO_EMBED=100000,
            args=("--family", "meivin-qa491-complete-notes-onnx"),
            REBUILT_PROJECTION=0, **self.candidate_builder())
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("lacks semantic note provenance", p.stdout)
        self.assertFalse(any(c.startswith("export ") for c in calls))

    def test_complete_notes_retry_preserves_completed_shards_before_any_download(self):
        name = "meivin-qa491-complete-notes-onnx"
        work = self.state / "work" / (TAG + "-complete-notes-v1")
        kept = work / name / "shards/s000/vectors.f32"
        kept.parent.mkdir(parents=True)
        kept.write_bytes(b"paid-for completed vectors")
        p, calls = self.run_driver(args=("--family", name), **self.candidate_builder())
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("retained complete-notes work exists", p.stdout)
        self.assertEqual(kept.read_bytes(), b"paid-for completed vectors")
        self.assertFalse(any("release download" in c for c in calls))

    def test_complete_notes_requires_an_isolated_run(self):
        p, calls = self.run_driver(args=("--family", LEGACY,
            "--family", "meivin-qa491-complete-notes-onnx"))
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("requires its own fresh-index run", p.stdout)
        self.assertFalse(calls)

    def test_low_windows_host_space_preserves_retained_work_before_any_download(self):
        df_env = self.install_host_df_stub()
        work = self.state / "work" / TAG
        kept = work / "pardesqa491-windows-onnx/shards/s000/vectors.f32"
        kept.parent.mkdir(parents=True); kept.write_bytes(b"retained completed work")
        p, calls = self.run_driver(mode="base", args=("--family", "pardesqa491-windows-onnx", "--resume"),
                                   VECTORS_HOST_FREE_PATH=str(self.root), VECTORS_CAPACITY_RESERVE_GIB=1, HOST_FREE_KB=0, **df_env)
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("Windows host", p.stdout)
        self.assertEqual(kept.read_bytes(), b"retained completed work")
        self.assertFalse(any("release download" in c or "embed_worker.py" in c or "resume_compact.py" in c for c in calls))

    def test_compact_build_accepts_sufficient_physical_host_space(self):
        df_env = self.install_host_df_stub()
        p, calls = self.run_driver(TO_EMBED=65537, args=("--family", "pardesqa491-windows-onnx"),
                                   VECTORS_HOST_FREE_PATH=str(self.root), VECTORS_CAPACITY_RESERVE_GIB=1, HOST_FREE_KB=999999999, **df_env)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(len([c for c in calls if "embed_worker.py" in c]), 1)

    def test_a_25_gib_host_admits_a_build_whose_computed_needs_fit(self):
        # Inputs, family and each shard need their computed bytes plus a 2 GiB reserve, not a fixed 40 GiB.
        df_env = self.install_host_df_stub()
        df_env["DF_FREE_KB"] = " ".join([str(25 * 1024 * 1024)] * 20)
        p, calls = self.run_driver(TO_EMBED=65537, args=("--family", "pardesqa491-windows-onnx"),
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
        self.assertIn("states no indexUncompressedBytes/seforimDbUncompressedBytes", p.stdout)
        self.assertFalse([c for c in calls if "part-000" in c])

    def test_the_retired_absolute_floor_is_refused(self):
        p, calls = self.run_driver(VECTORS_MIN_FREE_GB=40)
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertIn("VECTORS_MIN_FREE_GB is retired", p.stdout)
        self.assertFalse([c for c in calls if "release download" in c])

    def test_compact_pardes_uses_one_exact_cpu_session_and_small_atomic_windows(self):
        name = "pardesqa491-windows-onnx"
        p, calls = self.run_driver(TO_EMBED=65537, args=("--family", name))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        workers = [c for c in calls if "embed_worker.py" in c]
        self.assertEqual(len(workers), 1)
        for arg in ("--device cpu", "--model-kind pardesqa491", "--cpu-threads 2", "--chunk 4096", "--graph model.onnx", "--shard-jobs "):
            self.assertIn(arg, workers[0])
        jobs=json.loads((self.state / "work" / TAG / name / "shard-jobs.json").read_text())
        self.assertEqual([(j["skip"],j["take"]) for j in jobs["jobs"]], [(0,65536),(65536,65536)])
        self.assertTrue((self.state / "warehouse/int8-edb0b749/warehouse.json").exists())
        self.assertTrue((self.warehouse / "warehouse.json").exists())
        self.assertFalse(any("pardes107" in c for c in calls))

    def test_compact_retry_preserves_unimported_atomic_shards(self):
        shard = self.state / "work" / TAG / "pardesqa491-windows-onnx/shards/s000/vectors.f32"
        shard.parent.mkdir(parents=True)
        shard.write_bytes(b"completed expensive shard")
        p, calls = self.run_driver(TO_EMBED=65537, args=("--family", "pardesqa491-windows-onnx"))
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("refusing to erase it", p.stdout)
        self.assertEqual(shard.read_bytes(), b"completed expensive shard")
        self.assertFalse(any("release download" in c for c in calls))

    def test_compact_resume_skips_complete_windows_and_retains_them_after_publish(self):
        from test_resume_compact import fixture
        work = self.state / "work" / TAG
        model = self.model("pardesqa491-windows-onnx")
        package = "edb0b74909ef0ae63ddaa1f47e909c18dc1584908a926471636f759e2de43365"
        add = fixture(work, model, tag=TAG, package=package)
        completed = [add(0), add(2)]
        (work/"index/index/meta.json").write_text("{}")
        # Stub assembly reads this additional diagnostic model file.
        shutil.copy(model, work / "pardesqa491-windows-onnx/plan/model.json")
        partial = work / "pardesqa491-windows-onnx/shards/s001"
        partial.mkdir(); (partial / "vectors.f32.partial").write_bytes(b"preserve partial")
        before = {str(f): (f.read_bytes(), f.stat().st_mtime_ns) for d in completed for f in d.iterdir()}
        driver = self.unpinned_driver()
        pins = driver.parent / "pins.env"
        pins.write_text(re.sub(r"^CPU_EMBED_MAX=.*$", "CPU_EMBED_MAX=0", pins.read_text(), flags=re.M))
        profile = driver.parent / "model-pins/pardesqa491.env"
        profile.write_text(profile.read_text().replace("MODEL_EMBED_WINDOW=65536", "MODEL_EMBED_WINDOW=2"))
        p, calls = self.run_driver(mode="base", driver=driver, REAL_PYTHON=sys.executable,
                                   args=("--family", "pardesqa491-windows-onnx", "--resume"))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        workers = [c for c in calls if "embed_worker.py" in c]
        self.assertEqual(len(workers), 1)
        self.assertIn("--shard-jobs ", workers[0])
        jobs=json.loads((work/"pardesqa491-windows-onnx/shard-jobs.json").read_text())["jobs"]
        self.assertEqual([(j["skip"],j["take"]) for j in jobs],[(2,2)])
        self.assertFalse(any((c.startswith("export ") and " --out " in c) or input_download(c) for c in calls))
        self.assertEqual({str(f): (f.read_bytes(), f.stat().st_mtime_ns) for d in completed for f in d.iterdir()}, before)
        self.assertEqual(next((work / "recovery-partials").rglob("vectors.f32.partial")).read_bytes(), b"preserve partial")
        self.assertTrue(any("gh release edit vectors-pardesqa491-windows-" in c for c in calls))

    def test_complete_notes_imported_recovery_never_embeds_or_imports_and_validates_all_gates(self):
        from test_resume_complete_notes import fixture
        name = "meivin-qa491-complete-notes-onnx"
        work = self.state / "work" / (TAG + "-complete-notes-v1")
        warehouse = self.state / "warehouse/fp32-5f80c47d"
        fw = fixture(work, self.model(name), warehouse, tag=TAG, window=1048576)
        shutil.copy(self.model(name), fw / "plan/model.json")  # stub assembler diagnostic
        # Preserve diagnostics from the earlier compact recovery as well.
        compact = fw / "recovery-full256-224i8-32i4.previous/release"
        compact.mkdir(parents=True)
        (compact / "validation.json").write_text('{"passed":false,"gate":"G6"}')
        before = {str(f): (f.read_bytes(), f.stat().st_mtime_ns) for f in work.rglob("*") if f.is_file()}
        kept = self.state / "ledger/rotations" / (name + ".fp32-5f80c47d.bin")
        kept.parent.mkdir(parents=True); kept.write_bytes(b"wrong legacy rotation")
        p, calls = self.run_driver(REAL_PYTHON=sys.executable, args=("--family", name, "--resume"), **self.candidate_builder())
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertFalse(any("embed_worker.py" in c or "cli embed-shard" in c or "cli warehouse-add" in c
                             or (c.startswith("export ") and " --out " in c) or "release download" in c or "build_semantic_index" in c for c in calls))
        self.assertNotIn("--repair", next(c for c in calls if "cli warehouse-verify" in c))
        self.assertFalse(any("cli fit-rotation" in c for c in calls))
        base = next(c for c in calls if "cli assemble --kind base" in c)
        self.assertIn("--codec i8-sym-vec", base); self.assertNotIn("--alias-threshold", base)
        self.assertNotIn("--rotation", base)
        self.assertIn("recovery-i8.", base)
        validate = next(c for c in calls if c.startswith("validate "))
        self.assertIn("--index " + str(work / "complete-notes-index"), validate)
        self.assertIn("--min-recall-10 0.98 --min-recall-50 0.99", validate)
        self.assertFalse(any("gh release create" in c or "gh release upload" in c for c in calls))
        after = {str(f): (f.read_bytes(), f.stat().st_mtime_ns) for f in work.rglob("*") if f.is_file()}
        self.assertEqual(before, {k: v for k, v in after.items() if k in before})
        self.assertEqual(kept.read_bytes(), b"wrong legacy rotation")
        self.assertEqual(len(list(fw.glob("recovery-i8.*/release/validation.json"))), 1)

    def test_resume_supports_every_family_with_verified_stage_reuse(self):
        args=("--family", LEGACY, "--resume")
        p, _ = self.run_driver(TO_EMBED=0, args=args)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        manifest = self.state / "work" / TAG / LEGACY / "plan/plan-manifest.json"
        before = manifest.read_bytes(), manifest.stat().st_mtime_ns
        self.calls.unlink()
        p, calls = self.run_driver(TO_EMBED=0, args=args)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual((manifest.read_bytes(), manifest.stat().st_mtime_ns), before)
        self.assertIn("checkpoint: " + LEGACY + ":plan verified; reuse", p.stdout)
        self.assertFalse(any((c.startswith("export ") and " --out " in c)
                             or "embed_worker.py" in c or "cli assemble" in c
                             or c.startswith("validate-session ") for c in calls))

    def test_interrupted_atomic_shard_resumes_only_missing_ranges_with_a_different_window(self):
        driver=self.unpinned_driver()
        pins=driver.parent/"pins.env"
        pins.write_text(re.sub(r"^CPU_EMBED_MAX=.*$","CPU_EMBED_MAX=0",pins.read_text(),flags=re.M))
        args=("--family",LEGACY)
        p,calls=self.run_driver(driver=driver,TO_EMBED=10,args=args,
                                VECTORS_SHARD_RECORDS=4,WORKER_FAIL_AFTER_SHARD=1)
        self.assertNotEqual(p.returncode,0,p.stdout+p.stderr)
        fw=self.state/"work"/TAG/LEGACY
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
        self.assertFalse(any(c.startswith("export ") and " --out " in c for c in calls))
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
                p,calls=self.run_driver(mode="base",TO_EMBED=5,args=("--family",LEGACY),
                                        VECTORS_CONTROL_PYTHON=control,PREFLIGHT_FREE_BYTES=free_bytes)
                self.assertEqual(p.returncode==0,passed,p.stdout+p.stderr)
                fw=self.state/"work"/TAG/LEGACY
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

    def test_unqualified_profile_pilots_after_a_bounded_commit_before_remaining_inference(self):
        p,calls=self.run_driver(TO_EMBED=1100,args=("--family",LEGACY),VECTORS_RETRIEVAL_PILOT="auto")
        self.assertEqual(p.returncode,0,p.stdout+p.stderr)
        fw=self.state/"work"/TAG/LEGACY
        config=json.loads((fw/"retrieval-pilot-config.json").read_text())
        self.assertEqual((config["version"],config["max_keys"],config["sample_queries"]),(1,1024,32))
        self.assertEqual(config["codec"],"i8-sym-vec")
        self.assertNotIn("rotation",config)
        self.assertNotIn("allow_sample_rotation",config)
        jobs=json.loads((fw/"shard-jobs.json").read_text())["jobs"]
        self.assertEqual(jobs[0]["take"],1024)
        first=self.index_of(calls,"fixture-inference 0 1024")
        barrier=self.index_of(calls,"retrieval-pilot ")
        remainder=self.index_of(calls,"fixture-inference 1024 ")
        self.assertLess(first,barrier)
        self.assertLess(barrier,remainder)
        self.assertLess(remainder,self.index_of(calls,"cli warehouse-add"))
        worker=next(c for c in calls if "embed_worker.py" in c)
        self.assertIn("--exact-cpu",worker)
        self.assertIn("--retrieval-pilot-config "+str(fw/"retrieval-pilot-config.json"),worker)
        self.assertFalse(any("cli embed-shard" in c for c in calls))
        qualified=json.loads((self.state/"qualifications/evidence"/(LEGACY+".json")).read_text())
        self.assertTrue(qualified["passed"])
        self.assertEqual({g["gate"] for g in qualified["gates"] if g["status"]=="passed"},{"G3","G4","G6"})

    def test_full_validation_qualification_skips_auto_pilot_on_later_work(self):
        p,_=self.run_driver(TO_EMBED=1100,args=("--family",LEGACY),VECTORS_RETRIEVAL_PILOT="auto")
        self.assertEqual(p.returncode,0,p.stdout+p.stderr)
        self.calls.unlink()
        later=self.root/"later-work"
        p,calls=self.run_driver(TO_EMBED=5,args=("--family",LEGACY,"--work",str(later)),
                                VECTORS_RETRIEVAL_PILOT="auto")
        self.assertEqual(p.returncode,0,p.stdout+p.stderr)
        self.assertIn("qualified-profile verified; reuse",p.stdout)
        self.assertFalse(any(c.startswith("retrieval-pilot ") or "--retrieval-pilot-config" in c for c in calls))
        self.assertTrue(any("cli embed-shard" in c for c in calls))
        self.assertFalse((later/LEGACY/"retrieval-pilot-config.json").exists())

    def test_explicit_pilot_rechecks_an_already_qualified_profile(self):
        p,_=self.run_driver(TO_EMBED=0,args=("--family",LEGACY),VECTORS_RETRIEVAL_PILOT="auto")
        self.assertEqual(p.returncode,0,p.stdout+p.stderr)
        self.calls.unlink()
        p,calls=self.run_driver(TO_EMBED=5,args=("--family",LEGACY,"--work",str(self.root/"explicit-work")),
                                VECTORS_RETRIEVAL_PILOT="true")
        self.assertEqual(p.returncode,0,p.stdout+p.stderr)
        self.assertEqual(len([c for c in calls if c.startswith("retrieval-pilot ")]),1)
        self.assertTrue(any("--retrieval-pilot-config" in c for c in calls))
        self.assertFalse(any("cli embed-shard" in c for c in calls))

    def test_failed_retrieval_pilot_preserves_first_shard_and_blocks_remaining_paid_work(self):
        args=("--family",LEGACY)
        p,calls=self.run_driver(mode="base",TO_EMBED=1100,args=args,
                                VECTORS_RETRIEVAL_PILOT="auto",PILOT_FAIL=1)
        self.assertNotEqual(p.returncode,0,p.stdout+p.stderr)
        fw=self.state/"work"/TAG/LEGACY
        sample=fw/"shards/s000"
        before={p.name:(p.read_bytes(),p.stat().st_mtime_ns) for p in sample.iterdir()}
        self.assertEqual(json.loads((sample/"shard-manifest.json").read_text())["records"],1024)
        self.assertFalse(any("fixture-inference 1024 " in c or "cli warehouse-add" in c
                             or "cli assemble" in c or "gh release create" in c for c in calls))
        self.assertFalse((self.state/"qualifications/evidence"/(LEGACY+".json")).exists())
        self.calls.unlink()
        p,calls=self.run_driver(mode="base",TO_EMBED=1100,args=args,VECTORS_RETRIEVAL_PILOT="auto")
        self.assertEqual(p.returncode,0,p.stdout+p.stderr)
        self.assertEqual(before,{p.name:(p.read_bytes(),p.stat().st_mtime_ns) for p in sample.iterdir()})
        self.assertLess(self.index_of(calls,"retrieval-pilot "),self.index_of(calls,"fixture-inference 1024 "))
        self.assertFalse(any("fixture-inference 0 " in c or (c.startswith("export ") and " --out " in c) for c in calls))

    def test_auxiliary_only_plan_runs_full_validation_without_a_pilot(self):
        p,calls=self.run_driver(TO_EMBED=1100,args=("--family",LEGACY),
                                VECTORS_RETRIEVAL_PILOT="auto",PILOT_APPLICABLE="false")
        self.assertEqual(p.returncode,0,p.stdout+p.stderr)
        self.assertIn("not applicable", p.stdout)
        self.assertFalse(any(c.startswith("retrieval-pilot ") for c in calls))
        self.assertTrue(any(c.startswith("validate-session ") for c in calls))
        self.assertTrue((self.state/"qualifications/evidence"/(LEGACY+".json")).is_file())

    def test_no_inference_run_keeps_full_validation_without_a_retrieval_pilot(self):
        p,calls=self.run_driver(TO_EMBED=0,args=("--family",LEGACY),VECTORS_RETRIEVAL_PILOT="auto")
        self.assertEqual(p.returncode,0,p.stdout+p.stderr)
        self.assertFalse(any(c.startswith("retrieval-pilot ") or "embed_worker.py" in c for c in calls))
        self.assertTrue(any(c.startswith("validate-session ") for c in calls))
        self.assertTrue((self.state/"qualifications/evidence"/(LEGACY+".json")).is_file())

    def test_interrupted_draft_publication_reuses_verified_work_and_matching_assets(self):
        args=("--family",LEGACY)
        p,calls=self.run_driver(mode="base",TO_EMBED=0,args=args,FAIL_UPLOAD="validation.json")
        self.assertNotEqual(p.returncode,0,p.stdout+p.stderr)
        remote=self.root/"uploaded.tsv.d"/("vectors-"+TAG)
        self.assertTrue(json.loads((remote/".release.json").read_text())["draft"])
        data=remote/(self.stem(LEGACY)+".oxv.zst")
        before=data.read_bytes(),data.stat().st_mtime_ns
        self.assertFalse((self.state/"ledger"/self.id8(LEGACY)).exists())
        self.calls.unlink()
        p,calls=self.run_driver(mode="base",TO_EMBED=0,args=args)
        self.assertEqual(p.returncode,0,p.stdout+p.stderr)
        self.assertEqual((data.read_bytes(),data.stat().st_mtime_ns),before)
        self.assertFalse(json.loads((remote/".release.json").read_text())["draft"])
        self.assertFalse(any("cli assemble" in c or c.startswith("validate-session ") or
                             (c.startswith("export ") and " --out " in c) for c in calls))
        uploads=[Path(c.split()[4]).name for c in calls if c.startswith("gh release upload ")]
        self.assertEqual(uploads,["validation.json",self.stem(LEGACY)+".manifest.json"])
        self.assertTrue((self.state/"ledger"/self.id8(LEGACY)/"published.json").is_file())

    def test_a_completed_release_is_verified_before_any_input_download_or_compute(self):
        args=("--family",LEGACY)
        p,_=self.run_driver(mode="base",TO_EMBED=0,args=args)
        self.assertEqual(p.returncode,0,p.stdout+p.stderr)
        self.calls.unlink()
        p,calls=self.run_driver(mode="base",TO_EMBED=0,args=args)
        self.assertEqual(p.returncode,0,p.stdout+p.stderr)
        self.assertIn("all requested families already verified and published",p.stdout)
        self.assertFalse(any("cli " in c or "model_package.py" in c or "embed_worker.py" in c or
                             c.startswith("validate-session ") or (c.startswith("export ") and " --out " in c)
                             or (f"gh release download {TAG} " in c and input_download(c)) or "gh release upload" in c for c in calls))
        # The skip key read the released application's identity, and nothing else.
        self.assertEqual([c for c in calls if f"gh release download {TAG} " in c],
                         [c for c in calls if c.endswith(PROVENANCE_PEEK)])

    def test_upload_overlaps_next_family_compute_but_publication_order_remains_serial(self):
        next_plan=self.state/"work"/TAG/WINDOWS/"plan/plan-manifest.json"
        p,calls=self.run_driver(mode="base",TO_EMBED=0,VECTORS_THREADS=8,VECTORS_OVERLAP_UPLOADS="true",
            UPLOAD_WAIT_TAG="vectors-"+TAG,UPLOAD_WAIT_FOR=next_plan)
        self.assertEqual(p.returncode,0,p.stdout+p.stderr)
        plan=next(i for i,c in enumerate(calls) if c.startswith("export ") and " --out " in c and str(next_plan.parent) in c)
        first=self.index_of(calls,"gh release edit vectors-"+TAG+" ")
        second=self.index_of(calls,"gh release create vectors-windows-"+TAG+" ")
        self.assertLess(plan,first)
        self.assertLess(first,second)
        capacity=json.loads((next_plan.parent.parent/"capacity-assemble.json").read_text())
        self.assertGreater(capacity["pending_publisher_reserve"],0)

    def failing_later_family(self, **env):
        """The first family's upload is held until the later one's validation has failed."""
        report = self.state / "work" / TAG / WINDOWS / "release" / "validation.json"
        return {**dict(mode="base", TO_EMBED=0, VECTORS_THREADS=8, VECTORS_OVERLAP_UPLOADS="true", VALIDATE_FAILS_FOR=WINDOWS,
                       UPLOAD_WAIT_TAG="vectors-" + TAG, UPLOAD_WAIT_FOR=report, UPLOAD_WAIT_SECONDS=120), **env}

    def test_a_later_family_that_fails_lets_the_running_upload_of_the_first_finish(self):
        p, calls = self.run_driver(**self.failing_later_family())
        self.assertEqual(p.returncode, 2, p.stdout + p.stderr)
        release = self.root / "uploaded.tsv.d" / ("vectors-" + TAG) / ".release.json"
        self.assertFalse(json.loads(release.read_text())["draft"], p.stdout + p.stderr)
        self.assertTrue((self.state / "ledger" / self.id8(LEGACY) / "published.json").is_file())
        self.assertTrue((self.state / "work" / TAG / LEGACY / "completed.json").is_file())
        self.assertIn(f"the family {WINDOWS} failed; vectors-{TAG} stay published", p.stdout)
        self.assertFalse([c for c in calls if f"release create vectors-windows-{TAG}" in c])

    def test_a_later_family_that_fails_reports_a_failed_upload_too_and_keeps_its_own_exit_status(self):
        p, _ = self.run_driver(**self.failing_later_family(FAIL_UPLOAD="validation.json"))
        self.assertEqual(p.returncode, 2, p.stdout + p.stderr)
        self.assertIn(f"::error::publisher for vectors-{TAG} stopped (exit 1)", p.stdout)
        self.assertNotIn("stay published", p.stdout)
        self.assertFalse((self.state / "ledger" / self.id8(LEGACY)).exists())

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
        p,_=self.run_driver(mode="base",TO_EMBED=0,args=("--family",LEGACY))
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
        result=mark_complete(work,TAG,[LEGACY])
        self.assertEqual(result,{"complete":False,"retained_pending_families":[WINDOWS]})
        collected=collect_work(self.state/"work",self.state/"work/next-tag",0,keep=0)
        self.assertEqual(collected["removed"],[])
        self.assertTrue((work/WINDOWS/"shards/s000/vectors.f32").is_file())

    def test_qa491_uses_a_fresh_package_warehouse_and_cache_only(self):
        shutil.rmtree(self.state / "warehouse/fp32-5f80c47d")
        p, calls = self.run_driver(TO_EMBED=4000, args=("--family", "meivin-qa491-onnx"))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        warehouse = self.state / "warehouse/fp32-5f80c47d"
        self.assertTrue((warehouse / "warehouse.json").exists())
        self.assertTrue((self.warehouse / "warehouse.json").exists())
        self.assertEqual((self.warehouse / "warehouse.json").read_text(), self.warehouse_manifest)
        self.assertIn("no warehouse yet at " + str(warehouse), p.stdout)
        self.assertTrue(all("--cache-only" in c for c in calls if "model_package.py fetch" in c))
        self.assertTrue(any("--graph document.fp32.onnx" in c for c in calls))
        self.assertTrue(any("--graph query.int8.onnx" in c for c in calls))
        self.assertFalse(any("export --index" in c and "/meivin-round2-" in c for c in calls))
        self.assertLess(self.index_of(calls, "--cache-only"), self.index_of(calls, "release download"))

    def test_qa491_accepts_stable_publication_with_cache_only_packages(self):
        for name, prefix in [("meivin-qa491-onnx", "vectors-qa491"),
                             ("meivin-qa491-windows-onnx", "vectors-qa491-windows")]:
            with self.subTest(family=name):
                p, calls = self.run_driver(mode="base", TO_EMBED=0, LIBRARY_VECTORS_PRERELEASE="false",
                                           args=("--family", name))
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                created = calls[self.index_of(calls, f"gh release create {prefix}-{TAG} ")]
                self.assertIn("--prerelease=false", created)
                self.assertTrue(any("model_package.py fetch" in c and "--cache-only" in c for c in calls))

    def assert_every_family_is_built_in_order(self, p, calls):
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        expected = ["meivin-qa491-onnx", "meivin-qa491-windows-onnx"]
        exports = [c for c in calls if c.startswith("export --index") and " --out " in c]
        self.assertEqual(len(exports), len(expected))
        for call, name in zip(exports, expected):
            self.assertIn(f"--model {self.model(name)} ", call)
        for name, prefix in [("meivin-qa491-onnx", "vectors-qa491"),
                             ("meivin-qa491-windows-onnx", "vectors-qa491-windows")]:
            self.assertTrue(any(c.startswith(f"gh release edit {prefix}-{TAG} ") for c in calls), name)
        for name in [LEGACY, WINDOWS, RECOVERY_FAMILY[0], "pardesqa491-windows-onnx"]:
            self.assertFalse(any(str(self.model(name)) in c for c in calls), name)
        self.assertFalse(any("seforim-embed-round2" in c or "pardesqa491" in c for c in calls))
        self.assertTrue((self.warehouse / "warehouse.json").exists())
        self.assertTrue((self.state / "warehouse/fp32-5f80c47d/warehouse.json").exists())

    def test_automatic_builds_only_current_qa491_families(self):
        p, calls = self.run_driver(mode="auto", TO_EMBED=5, all_families=True, driver=DRIVER)
        self.assert_every_family_is_built_in_order(p, calls)

    def test_all_builds_only_current_qa491_families(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=5, args=("--family", "all"), driver=DRIVER)
        self.assert_every_family_is_built_in_order(p, calls)

    def test_a_catalog_family_no_released_application_requires_is_built_only_by_name(self):
        name, prefix = CATALOG_FAMILIES[0]
        for mode, args, all_families in [("auto", (), True), ("base", ("--family", "all"), False)]:
            with self.subTest(mode=mode):
                self.calls.unlink(missing_ok=True)
                p, calls = self.run_driver(mode=mode, TO_EMBED=5, args=args, all_families=all_families, driver=DRIVER)
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                self.assertFalse(any(str(self.model(name)) in c or prefix in c for c in calls))
        self.calls.unlink(missing_ok=True)
        p, calls = self.run_driver(mode="base", TO_EMBED=5, args=("--family", name), driver=DRIVER)
        self.assertNotIn("is not a family of FAMILY_CONFIGS", p.stdout)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        exports = [c for c in calls if c.startswith("export --index") and " --out " in c]
        self.assertEqual(len(exports), 1)
        self.assertIn(f"--model {self.model(name)} ", exports[0])
        self.assertTrue(any(c.startswith(f"gh release edit {prefix}-{TAG} ") for c in calls))
        worker = next(c for c in calls if "--model-kind daasp256" in c and "--shard-jobs" in c)
        self.assertIn("--exact-cpu", worker)
        self.assertNotIn("--autotune", worker)

    def test_daas_large_plan_qualifies_gpu_against_the_document_graph(self):
        name, _ = CATALOG_FAMILIES[0]
        p, calls = self.run_driver(mode="base", TO_EMBED=100000, args=("--family", name), driver=DRIVER)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        worker = next(c for c in calls if "--model-kind daasp256" in c and "--shard-jobs" in c)
        for arg in ("--device cuda", "--mode fp32", "--autotune", "--graph document.fp32.onnx",
                    "--token-budget 8192", "--max-batch 64"):
            self.assertIn(arg, worker)
        self.assertNotIn("--device cpu", worker)

    def test_a_catalog_family_the_released_application_requires_is_built_automatically_once(self):
        name, prefix = CATALOG_FAMILIES[0]
        released = " ".join(PIN[key].strip('"') for key in ("FAMILY_CONFIGS", "CATALOG_FAMILY_CONFIGS"))
        p, calls = self.run_driver(mode="auto", TO_EMBED=5, all_families=True, driver=DRIVER,
                                   OTZARIA_RELEASED_FAMILY_CONFIGS=released)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        exports = [c for c in calls if c.startswith("export --index") and " --out " in c]
        self.assertEqual(sum(f"--model {self.model(name)} " in c for c in exports), 1)

    def test_removed_families_are_refused_before_export_embedding_or_download(self):
        for name in [LEGACY, WINDOWS, RECOVERY_FAMILY[0]]:
            for extra in [(), ("--family", "meivin-qa491-onnx"), ("--resume",)]:
                with self.subTest(family=name, extra=extra):
                    self.calls.unlink(missing_ok=True)
                    p, calls = self.run_driver(driver=DRIVER, args=("--family", name, *extra))
                    self.assertEqual(p.returncode, 64, p.stdout + p.stderr)
                    self.assertIn("is not a family of FAMILY_CONFIGS", p.stdout)
                    self.assertEqual(calls, [])

    def test_legacy_selection_needs_no_qa491_cache_and_keeps_its_own_packages(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=0, QA491_CACHE_MISSING=1,
                                   args=("--family", LEGACY, "--family", WINDOWS))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        exports = [c for c in calls if c.startswith("export --index") and " --out " in c]
        self.assertEqual(len(exports), 2)
        for call, name in zip(exports, [LEGACY, WINDOWS]):
            self.assertIn(f"--model {self.model(name)} ", call)
            self.assertIn(f"--warehouse {self.warehouse} ", call)
        self.assertFalse(any("document.fp32.onnx" in c or "query.int8.onnx" in c for c in calls))

    def test_automatic_requires_verified_qa491_cache_before_building(self):
        p, calls = self.run_driver(mode="auto", TO_EMBED=0, QA491_CACHE_MISSING=1, all_families=True, driver=DRIVER)
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertIn("needs a verified cache seed", p.stdout)
        self.assertFalse(any(c.startswith("export ") or "release download" in c or "embed_worker.py" in c for c in calls))

    def test_qa491_uses_the_frozen_published_rotation_without_fitting(self):
        name = "meivin-qa491-windows-onnx"
        p, calls = self.run_driver(mode="base", TO_EMBED=0, driver=DRIVER, args=("--family", name))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertFalse([c for c in calls if "fit-rotation" in c])
        self.assertIn(f"--rotation {HERE / 'rotation' / (name + '.bin')} ",
                      calls[self.index_of(calls, "cli assemble --kind base")])

    def test_qa491_windows_fits_a_new_rotation_and_preserves_old_family_ledgers(self):
        old = self.state / "ledger/abcdef01"
        old.mkdir(parents=True)
        old_bytes = json.dumps({"published": "vectors-windows-v29-20260927072953"})
        (old / "published.json").write_text(old_bytes)
        name = "meivin-qa491-windows-onnx"
        p, calls = self.run_driver(mode="base", TO_EMBED=50001, args=("--family", name))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual((old / "published.json").read_text(), old_bytes)
        fit = [c for c in calls if c.startswith("cli fit-rotation")]
        self.assertEqual(len(fit), 1)
        self.assertIn("warehouse/fp32-5f80c47d", fit[0])
        gpu = calls[self.index_of(calls, "embed_worker.py")]
        self.assertIn("--graph document.fp32.onnx", gpu)
        self.assertIn("--cache-only", gpu)
        rotation = self.state / "ledger/rotations" / (name + ".fp32-5f80c47d.bin")
        self.assertTrue(rotation.exists())
        self.assertTrue(any(c.startswith(f"gh release edit vectors-qa491-windows-{TAG} ") for c in calls))
        self.assertFalse(any(c.startswith("gh release create vectors-windows-") for c in calls))
        self.assertTrue(any("vectors-qa491-windows.rotation-" in c for c in calls if "gh release upload" in c))

    def id8(self, name):
        """The first 8 of the identity digest the stub assemble gives the family."""
        return hashlib.sha256(self.model(name).read_bytes()).hexdigest()[:8]

    def stem(self, name):
        return f"otzaria-vectors-{self.id8(name)}-v30-base"

    def test_a_dry_run_builds_and_verifies_and_publishes_and_persists_nothing(self):
        p, calls = self.run_driver(TO_EMBED=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        order = [self.index_of(calls, n) for n in ("--pattern otzaria-library-index.tar.zst.manifest.json", "export --index",
                                                   "cli assemble --kind base", "cli assemble --kind base --verify", "validate --index",
                                                   "cli release-files")]
        self.assertEqual(order, sorted(order))                 # a dry run validates too
        self.assertFalse([c for c in calls if "embed_worker.py" in c or "embed-shard" in c or "warehouse-add" in c])
        self.assertFalse([c for c in calls if "release create" in c or "release upload" in c or "release edit" in c])
        self.assertFalse((self.state / "ledger").exists())

    def keyed_tools(self, keyed=WINDOWS):
        """The engine's tools as stubs: build-plan takes the recipe of `keyed`'s family alone."""
        model = self.model(keyed)
        model.write_text(json.dumps({**json.loads(model.read_text()), "family_id": "test/keyed"}))
        (self.root / "bundled").write_text("stub\n")
        tools = self.root / "ivf"
        tools.mkdir(exist_ok=True)
        (tools / "build_ivf.py").write_text(
            "import sys\nfrom pathlib import Path\na = sys.argv[1:]\n"
            "assert '--warehouse' in a and ('--no-residual' in a) != ('--base-index' in a), a\n"
            "seg = Path(a[a.index('--segment') + 1])\n"
            "import uuid\n"
            "for ext in ('.ivf.faiss', '.ivf.json'): seg.with_suffix(ext).write_text('{\"build\": \"%s\"}' % uuid.uuid4())\n")
        (tools / "retrain_ivf.py").write_text(
            "import sys\nfrom pathlib import Path\na = sys.argv[1:]\n"
            "if a[0] == 'release':\n    assert '--keys' in a and Path(a[a.index('--extras') + 1]).is_file(), a\n"
            "    out = Path(a[a.index('--out-dir') + 1]); out.mkdir()\n"
            "    v = int(Path(a[a.index('--keys') + 1]).stem[1:]); rid = 'ab' * 16\n"
            "    for ext in ('retrain.json', 'centroids.f32', 'assign.u16', 'quantizer.ivf.faiss'): (out / f'{rid}.{ext}').write_text(ext)\n"
            "    (out / f'{rid}.quantizer.ivf.json').write_text('{\"segment\": {\"to_library_version\": %d}}' % v)\n"
            "import os\nprint('{\"retrain\": %s}' % ('true' if os.environ.get('RETRAIN') else 'false'))\n")
        stubs = {"build-plan": 'case " $* " in *" --keys-only "*) k=""; while [ $# -gt 0 ]; do [ "$1" != --keys ] || k=$2; shift; done; '
                               '[ -z "${FAIL_KEYS:-}" ] || exit 7; echo keys > "$k";; '
                               '*) m=""; while [ $# -gt 0 ]; do [ "$1" != --model ] || m=$2; shift; done; '
                               'if grep -q test/keyed "$m"; then echo "Error: could not open the warehouse: none" >&2; '
                               'else echo "Error: the model\'s chunking_identity is 1" >&2; fi; exit 1;; esac',
                 "key-delta": 'case "$1" in simulate-device) set=$2; [ ! -e "$set" ] || exit 9; shift 2; '
                              'for r in "$@"; do [ -f "$r/release.json" ] && [ -f "$r/segment.oxv" ] || exit 8; done; mkdir "$set";; '
                              'extras) [ -z "${FAIL_EXTRAS:-}" ] || exit 7; o=""; s=""; while [ $# -gt 0 ]; do '
                              '[ "$1" != --out ] || o=$2; [ "$1" != --set ] || s=$2; shift; done; [ -d "$s" ] || exit 6; echo extras > "$o";; '
                              'extras-delta) echo delta > "$4";; '
                              'delta) cp "$3" "$4";; apply) cp "$3" "$4";; esac'}
        env = {"IVF_TOOLS": tools, "BUNDLED_FAMILIES": self.root / "bundled"}
        for name, body in stubs.items():
            path = self.root / "bin" / name
            path.write_text(f'#!/usr/bin/env bash\necho "{name} $*" >> "$CALLS"\n{body}\n')
            path.chmod(0o755)
            env[name.upper().replace("-", "_")] = path
        return env

    def test_a_dry_run_builds_the_keyed_layout_of_a_family_the_engine_takes_and_publishes_nothing(self):
        p, calls = self.run_driver(TO_EMBED=0, **self.keyed_tools())
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(len([c for c in calls if c.startswith("build-plan --keys-only")]), 1)
        builds = [c for c in calls if "build_ivf.py" in c]
        self.assertEqual(len(builds), 1, builds)                  # the keyed family's alone
        self.assertIn(f"/{WINDOWS}/keyed/base/segment.oxv", builds[0])
        order = [self.index_of(calls, n) for n in ("cli release-files", "build-plan --keys-only", "key-delta verify",
                                                   "build_ivf.py", "cli release-ivf", "ivf_check.py", "retrain_ivf.py check",
                                                   "retrain_ivf.py release", "ivf_check.py --retrain")]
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
        self.assertFalse((self.state / "work" / TAG / LEGACY / "keyed").exists())
        self.assertFalse((self.state / "keys").exists() or (self.state / "ivf").exists())
        self.assertFalse([c for c in calls if "release create" in c or "release upload" in c])

    def test_a_family_whose_recipe_the_engine_lacks_is_refused_loudly(self):
        env = self.keyed_tools()
        (self.root / "bundled").write_text("someone else\n")
        p, calls = self.run_driver(TO_EMBED=0, **env)
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("needs an engine update", p.stdout + p.stderr)
        self.assertFalse([c for c in calls if "build_ivf.py" in c])

    def test_a_publishing_run_keeps_the_legacy_release_and_publishes_nothing_keyed(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=0, **self.keyed_tools())
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        for name, prefix in FAMILIES:
            uploads = [Path(c.split()[4]).name for c in calls if c.startswith(f"gh release upload {prefix}-{TAG} ")]
            self.assertEqual(uploads, [self.stem(name) + ".oxv.zst", "gates.json", "validation.json",
                                       self.stem(name) + ".manifest.json"], name)
        self.assertFalse([c for c in calls if "build_ivf.py" in c or "build-plan --keys-only" in c])   # off: not built
        self.assertFalse((self.state / "keys").exists() or (self.state / "ivf").exists())

    @staticmethod
    def keyed_uploads(calls, tag):
        return [Path(c.split()[4]).name for c in calls if c.startswith(f"gh release upload {tag} ")]

    def test_the_keyed_switch_off_keeps_every_upload_list_exactly_as_today(self):
        for env in ({}, {"LIBRARY_VECTORS_KEYED": "false"}):
            with self.subTest(env=env):
                self.reset_execution(ledger=True)
                shutil.rmtree(self.state / "keys", ignore_errors=True)
                tools = self.keyed_tools()   # before the chain: the keyed family's identity is the ledger's
                self.write_chain()
                p, calls = self.run_auto(**{**tools, **env})
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                for name, prefix in FAMILIES:
                    uploads = [Path(c.split()[4]).name for c in calls if c.startswith(f"gh release upload {prefix}-{TAG} ")]
                    self.assertEqual(uploads, [self.stem(name) + ".oxv.zst", "gates.json", "validation.json",
                                               self.stem(name) + ".manifest.json"], name)
                stem = f"otzaria-vectors-{self.id8(WINDOWS)}-v29-v30"
                uploads = [Path(c.split()[4]).name for c in calls if c.startswith(f"gh release upload vectors-windows-delta-{TAG} ")]
                self.assertEqual(uploads, [stem + ".oxv.zst", "gates.json", "validation.json", stem + ".manifest.json"])
                self.assertFalse([c for c in calls if "build_ivf.py" in c or "key-delta" in c])   # off: not even built
                self.assertFalse((self.state / "keys").exists() or (self.state / "ivf").exists())
                self.assertNotIn("keys.", (self.root / f"uploaded.tsv.notes.vectors-windows-{TAG}").read_text())

    def test_the_keyed_switch_takes_only_true_or_false(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=0, LIBRARY_VECTORS_KEYED="yes", **self.keyed_tools())
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("LIBRARY_VECTORS_KEYED must be true or false", p.stdout + p.stderr)
        self.assertFalse([c for c in calls if "release upload" in c])

    def test_the_keyed_switch_publishes_a_keyed_familys_base_in_the_keyed_layout_and_keeps_its_delta_state(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=0, LIBRARY_VECTORS_KEYED="true", **self.keyed_tools())
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        # the legacy family exactly as before
        uploads = [Path(c.split()[4]).name for c in calls if c.startswith(f"gh release upload vectors-{TAG} ")]
        self.assertEqual(uploads, [self.stem(LEGACY) + ".oxv.zst", "gates.json", "validation.json", self.stem(LEGACY) + ".manifest.json"])
        # the keyed family: the IVF parts and key files in place of the segment, the gate reports, the manifest last
        stem, tag = self.stem(WINDOWS), f"{KEYED}-{TAG}"
        files = self.state / "work" / TAG / WINDOWS / "keyed" / "files"
        parts = sorted(f.name for f in files.glob(f"{stem}.ivf.faiss.zst*"))
        self.assertTrue(parts)
        uploads = [Path(c.split()[4]).name for c in calls if c.startswith(f"gh release upload {tag} ")]
        self.assertEqual(uploads, parts + ["keys.olk", "keys.oka", "gates.json", "validation.json", f"{stem}.manifest.json"])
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
        self.assertFalse((self.state / "ivf" / LEGACY).exists())

    def keyed_chain_state(self, version=29):
        """What a keyed publish of `version` kept: its key files and quantizer."""
        (self.state / "keys").mkdir(parents=True, exist_ok=True)
        for ext in ("olk", "oka"):
            (self.state / "keys" / f"v{version}.{ext}").write_text(f"keys v{version}")
        ivf = self.state / "ivf" / WINDOWS
        ivf.mkdir(parents=True, exist_ok=True)
        for ext in ("faiss", "json"):
            (ivf / f"v{version}.ivf.{ext}").write_text("{}")

    def test_the_keyed_switch_publishes_a_keyed_delta_on_the_quantizer_of_its_chains_base(self):
        tools = self.keyed_tools()
        ledger = self.write_keyed_chain()
        self.keyed_chain_state(29)
        self.keyed_chain_state(28)   # no later delta extends it
        p, calls = self.run_keyed_auto(**tools)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        # the delta and the new base on the chain base's quantizer: a device on either base takes the next delta
        quantizer = f"--base-index {self.state / 'ivf' / WINDOWS / 'v29.ivf.faiss'} "
        builds = [c for c in calls if "build_ivf.py" in c]
        self.assertEqual([("/delta/" in c, quantizer in c + " ") for c in builds], [(True, True), (False, True)], builds)
        self.assertFalse([c for c in builds if "--no-residual" in c])
        files = self.state / "work" / TAG / WINDOWS / "keyed" / "files"
        self.assertTrue([c for c in calls if c.startswith(f"key-delta extras-delta {self.state / 'keys' / 'v29.oka'} {files / 'keys.oka'} ")])
        self.assertTrue([c for c in calls if c.startswith(f"key-delta delta {self.state / 'keys' / 'v29.olk'} ")])
        stem, dtag = f"otzaria-vectors-{self.id8(WINDOWS)}-v29-v30", f"{KEYED}-delta-{TAG}"
        files = self.state / "work" / TAG / WINDOWS / "keyed" / "files"
        parts = sorted(f.name for f in files.glob(f"{stem}.ivf.faiss.zst*"))
        self.assertTrue(parts)
        uploads = [Path(c.split()[4]).name for c in calls if c.startswith(f"gh release upload {dtag} ")]
        self.assertEqual(uploads, parts + ["keys.kdelta", "keys.okadelta", "gates.json", "validation.json", f"{stem}.manifest.json"])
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

    def test_a_cut_off_keyed_delta_upload_is_completed_by_the_next_run(self):
        run = self.keyed_tools()
        self.write_keyed_chain()
        self.keyed_chain_state(29)
        manifest = f"otzaria-vectors-{self.id8(WINDOWS)}-v29-v30.manifest.json"
        self.run_keyed_auto(FAIL_UPLOAD=manifest, **run)
        self.assertTrue((self.state / "keys" / "v30.olk").is_file())   # already kept, and the delta still a draft
        self.assertFalse((self.state / "work" / TAG / WINDOWS / "completed.json").exists())
        self.calls.unlink()
        p, calls = self.run_keyed_auto(**run)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertTrue([c for c in calls if c.startswith(f"gh release edit {KEYED}-delta-{TAG} ")])
        self.assertTrue((self.state / "work" / TAG / WINDOWS / "completed.json").is_file())

    def test_a_retrain_ships_in_the_delta_and_the_new_base_takes_its_quantizer(self):
        tools = self.keyed_tools()
        ledger = self.write_keyed_chain()
        self.keyed_chain_state(29)
        p, calls = self.run_keyed_auto(RETRAIN="1", **tools)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        rid, work = "ab" * 16, self.state / "work" / TAG / WINDOWS / "keyed"
        # made over the v30 set on the chain's quantizer: the chain's segments, then this delta
        made = calls[self.index_of(calls, "py " + str(tools["IVF_TOOLS"] / "retrain_ivf.py") + " release ")]
        self.assertIn(f"--index {self.state / 'ivf' / WINDOWS / 'v29.ivf.faiss'} ", made)
        self.assertIn(f"/{WINDOWS}/delta/segment.oxv --keys ", made)
        # the delta on the chain's quantizer, the base on the retrain's
        builds = [c for c in calls if "build_ivf.py" in c]
        self.assertIn(f"--base-index {self.state / 'ivf' / WINDOWS / 'v29.ivf.faiss'} ", next(c for c in builds if "/delta/" in c) + " ")
        self.assertIn(f"--base-index {work / 'retrain' / (rid + '.quantizer.ivf.faiss')} ", next(c for c in builds if "/keyed/base/" in c) + " ")
        # the retrain's files before the delta's gate reports and manifest; each named in the notes
        stem, dtag = f"otzaria-vectors-{self.id8(WINDOWS)}-v29-v30", f"{KEYED}-delta-{TAG}"
        retrain = [f"{rid}.retrain.json", f"{rid}.centroids.f32", f"{rid}.assign.u16"]
        uploads = self.keyed_uploads(calls, dtag)
        self.assertEqual(uploads[-8:], ["keys.kdelta", "keys.okadelta", *retrain, "gates.json", "validation.json", f"{stem}.manifest.json"])
        notes = (self.root / f"uploaded.tsv.notes.{dtag}").read_text()
        for name in retrain:
            self.assertIn(f"`{name}`, SHA-256 `{hashlib.sha256((work / 'files' / name).read_bytes()).hexdigest()}`", notes)
        self.assertFalse([n for n in self.keyed_uploads(calls, f"{KEYED}-{TAG}") if rid in n])   # not in the base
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
        tools = self.keyed_tools()
        self.write_keyed_chain()
        self.keyed_chain_state(29)
        ivf = self.state / "ivf" / WINDOWS
        (ivf / "cd.quantizer.ivf.faiss").write_text("q")
        (ivf / "cd.quantizer.ivf.json").write_text(json.dumps({"segment": {"to_library_version": 29}}))
        (ivf / "ef.quantizer.ivf.faiss").write_text("q")   # an older chain's
        (ivf / "ef.quantizer.ivf.json").write_text(json.dumps({"segment": {"to_library_version": 27}}))
        p, calls = self.run_keyed_auto(**tools)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        quantizer = f"--base-index {ivf / 'cd.quantizer.ivf.faiss'} "
        builds = [c for c in calls if "build_ivf.py" in c]
        self.assertEqual([quantizer in c + " " for c in builds], [True, True], builds)
        # the lists checked are v29's whole set, not the retrain's empty quantizer
        balance = calls[self.index_of(calls, "py " + str(tools["IVF_TOOLS"] / "retrain_ivf.py") + " check ")]
        self.assertIn(f" check {ivf / 'v29.ivf.faiss'} ", balance)
        self.assertFalse((ivf / "ef.quantizer.ivf.faiss").exists())   # pruned: before the chain's base
        self.assertTrue((ivf / "cd.quantizer.ivf.faiss").exists())

    def test_the_keyed_switch_publishes_a_base_alone_when_no_delta_state_is_kept(self):
        tools = self.keyed_tools()
        self.write_keyed_chain()
        p, calls = self.run_keyed_auto(**tools)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn(f"::warning::{KEYED}: no keyed delta from v29", p.stdout)
        self.assertFalse([c for c in calls if f"{KEYED}-delta-{TAG}" in c and c.startswith(("gh release create", "gh release upload"))])
        self.assertEqual(self.keyed_uploads(calls, f"{KEYED}-{TAG}")[-3:], ["gates.json", "validation.json", self.stem(WINDOWS) + ".manifest.json"])
        published = json.loads((self.state / "ledger-keyed" / self.id8(WINDOWS) / "published.json").read_text())
        self.assertEqual((published["kind"], published["to"]), ("base", 30))
        self.assertTrue((self.state / "keys" / "v30.olk").is_file())

    def test_the_keyed_release_leaves_the_segments_names_ledger_and_backup_alone(self):
        tools = self.keyed_tools()
        ledger = self.write_chain()   # what the family's last segment publish kept, of the same identity
        before = {f.relative_to(ledger): f.read_bytes() for f in ledger.rglob("*") if f.is_file()}
        p, calls = self.run_auto(LIBRARY_VECTORS_KEYED="true", args=("--family", WINDOWS), **tools)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        changed = {c.split()[3] for c in calls if c.startswith(("gh release create ", "gh release upload ", "gh release edit "))}
        self.assertEqual(changed, {f"{KEYED}-{TAG}"})
        self.assertEqual({f.relative_to(ledger): f.read_bytes() for f in ledger.rglob("*") if f.is_file()}, before)
        self.assertEqual(json.loads((self.state / "ledger-keyed" / self.id8(WINDOWS) / "published.json").read_text())["published"],
                         f"{KEYED}-{TAG}")
        self.assertIn("The keyed layout", (self.root / f"uploaded.tsv.notes.{KEYED}-{TAG}").read_text())

    def test_the_keyed_switch_needs_a_prefix_of_its_own_a_prerelease_and_a_keyed_family(self):
        tools = self.keyed_tools()
        driver = self.unpinned_driver()
        pins = driver.parent / "pins.env"
        text = pins.read_text()
        for value in ("", f"{WINDOWS}=vectors-windows"):
            with self.subTest(prefixes=value):
                pins.write_text(text + f'KEYED_RELEASE_PREFIXES="{value}"\n')
                p, calls = self.run_driver(mode="base", TO_EMBED=0, args=("--family", WINDOWS), LIBRARY_VECTORS_KEYED="true", **tools)
                self.assertNotEqual(p.returncode, 0)
                self.assertIn("names no release prefix of its own", p.stdout)
                self.assertFalse([c for c in calls if "release create" in c or "release upload" in c])
        pins.write_text(text)
        for args, env, why in ((WINDOWS, {"LIBRARY_VECTORS_PRERELEASE": "false"}, "as a prerelease alone"),
                               (LEGACY, {}, "is a family the engine publishes in the keyed layout")):
            with self.subTest(why=why):
                p, calls = self.run_driver(mode="base", TO_EMBED=0, args=("--family", args), LIBRARY_VECTORS_KEYED="true", **env, **tools)
                self.assertNotEqual(p.returncode, 0)
                self.assertIn(why, p.stdout)
                self.assertFalse([c for c in calls if "release create" in c or "release upload" in c])

    def test_a_cut_off_keyed_upload_resumes_with_the_very_files_its_draft_holds(self):
        run = dict(mode="base", TO_EMBED=0, args=("--family", WINDOWS), LIBRARY_VECTORS_KEYED="true", **self.keyed_tools())
        p, calls = self.run_driver(FAIL_UPLOAD="validation.json", **run)
        self.assertNotEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertFalse([c for c in calls if c.startswith("gh release edit ")])   # still a draft
        self.assertFalse((self.state / "ledger-keyed").exists() or (self.state / "keys").exists())
        first = self.keyed_uploads(calls, f"{KEYED}-{TAG}")
        files = self.state / "work" / TAG / WINDOWS / "keyed" / "files"
        built = {f.name: f.read_bytes() for f in files.iterdir()}
        self.calls.unlink()
        p, calls = self.run_driver(**run)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual({f.name: f.read_bytes() for f in files.iterdir()}, built)
        self.assertFalse([c for c in calls if "build_ivf.py" in c])
        again = self.keyed_uploads(calls, f"{KEYED}-{TAG}")
        self.assertEqual(again, ["validation.json", self.stem(WINDOWS) + ".manifest.json"])
        self.assertIn("keys.olk", first)
        self.assertTrue([c for c in calls if c.startswith(f"gh release edit {KEYED}-{TAG} ")])

    def test_a_published_keyed_release_rebuilt_differently_keeps_no_quantizer_for_a_delta(self):
        run = dict(mode="base", TO_EMBED=0, args=("--family", WINDOWS), LIBRARY_VECTORS_KEYED="true", **self.keyed_tools())
        p, _ = self.run_driver(**run)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        # the machine lost the keyed layout it had built, and what it kept of it; the segment is still here
        work = self.state / "work" / TAG / WINDOWS
        for path in (self.state / "ledger-keyed", self.state / "keys", self.state / "ivf", work / "keyed"):
            shutil.rmtree(path)
        (work / "completed.json").unlink()
        (work / f"publication-{KEYED}-{TAG}.json").unlink()
        self.calls.unlink()
        p, calls = self.run_driver(**run)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("is published with another build of its keyed layout", p.stdout)
        self.assertFalse(self.keyed_uploads(calls, f"{KEYED}-{TAG}"))
        self.assertFalse((self.state / "keys").exists() or (self.state / "ivf").exists())

    def test_a_key_file_of_another_engine_is_not_reused(self):
        stale = self.state / "work" / TAG / "keys" / "v30.olk"
        stale.parent.mkdir(parents=True)
        stale.write_text("another engine's")
        p, calls = self.run_driver(TO_EMBED=0, args=("--family", WINDOWS), **self.keyed_tools())
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual((self.state / "work" / TAG / WINDOWS / "keyed" / "files" / "keys.olk").read_text(), "keys\n")

    def test_a_keyed_publication_without_room_for_its_ledger_is_refused_before_its_upload(self):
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
        p, calls = self.run_driver(mode="base", TO_EMBED=0, args=("--family", WINDOWS), LIBRARY_VECTORS_KEYED="true",
                                   VECTORS_CONTROL_PYTHON=control, **self.keyed_tools())
        self.assertNotEqual(p.returncode, 0)
        self.assertFalse([c for c in calls if "release create" in c or "release upload" in c], calls)

    def test_each_layout_of_a_family_keeps_its_own_completion_evidence(self):
        tools = self.keyed_tools()
        for switch in ({}, {"LIBRARY_VECTORS_KEYED": "true"}):
            p, _ = self.run_driver(mode="base", TO_EMBED=0, args=("--family", WINDOWS), **switch, **tools)
            self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        for switch in ({}, {"LIBRARY_VECTORS_KEYED": "true"}):
            with self.subTest(switch=switch):
                self.calls.unlink()
                p, calls = self.run_driver(mode="base", TO_EMBED=0, args=("--family", WINDOWS), **switch, **tools)
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                self.assertIn("all requested families already verified and published", p.stdout)

    def test_a_layout_is_not_complete_by_the_evidence_of_the_other(self):
        run = dict(mode="base", TO_EMBED=0, args=("--family", WINDOWS), **self.keyed_tools())
        p, _ = self.run_driver(LIBRARY_VECTORS_KEYED="true", **run)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        # the keyed run died between its publication and its ledger
        shutil.rmtree(self.state / "ledger-keyed")
        (self.state / "work" / TAG / WINDOWS / "completed.json").unlink()
        for switch in ({}, {"LIBRARY_VECTORS_KEYED": "true"}):
            p, _ = self.run_driver(**switch, **run)
            self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertTrue((self.state / "ledger-keyed" / self.id8(WINDOWS) / "published.json").is_file())

    def deltas_of_both_layouts(self, *order):
        """Runs `segment` and `keyed` of one tag in this order, a keyed chain alone behind them: the delta tags each created."""
        tools = self.keyed_tools()
        self.write_keyed_chain()
        self.keyed_chain_state(29)
        created = {}
        for layout in order:
            switch = {"LIBRARY_VECTORS_KEYED": "true"} if layout == "keyed" else {}
            p, calls = self.run_driver(mode="auto", TO_EMBED=0, PUBLISHED_TAGS=f"{KEYED}-{self.PREV}",
                                       args=("--family", WINDOWS), **switch, **tools)
            self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
            created[layout] = [c.split()[3] for c in calls if c.startswith("gh release create ") and "-delta-" in c.split()[3]]
            self.calls.unlink()
        return created

    def test_a_segment_run_does_not_cost_the_keyed_layout_its_delta(self):
        self.assertEqual(self.deltas_of_both_layouts("segment", "keyed"), {"segment": [], "keyed": [f"{KEYED}-delta-{TAG}"]})

    def test_a_keyed_run_does_not_lend_its_chain_to_the_segment_layout(self):
        self.assertEqual(self.deltas_of_both_layouts("keyed", "segment"), {"keyed": [f"{KEYED}-delta-{TAG}"], "segment": []})

    def engine_stubs(self):
        """keyed_tools with a build-plan that plans, and with keyed_gates.py; the family's model.json is one the engine reads."""
        env = self.keyed_tools()
        model = self.model(WINDOWS)
        model.write_text(json.dumps({"family_id": "test/keyed", "chunking_identity": 320260894818558297,
                                     "query_packages": [{"checksum": "7" * 64, "quantization": "fp32"}]}))
        self.wrap_stubs({
            # build-plan writes the plan the plugin's exporter does, under the engine's own identity
            "build-plan": """case " $* " in *" --out "*/plan" "*) ;; *) exec "$0.probe" "$@";; esac
echo "build-plan $*" >> "$CALLS"
out=""; for ((i=1; i<=$#; i++)); do [ "${!i}" != --out ] || { j=$((i+1)); out=${!j}; }; done
CALLS=/dev/null "$EXPORT_STUB" "$@"
identity=$("$REAL_PYTHON" "$SCRIPTS/plan_identity.py" --model "$out/model.json" --passage-quantization fp32)
jq --argjson i "$identity" --arg other "${ANOTHER_IDENTITY:-}" '.identity = $i.identity | .parity = {checked: 0, mismatches: 0}
  | if $other == "" then . else .identity.text.line_text_version = 5 end' "$out/plan-manifest.json" > "$out/m"
mv "$out/m" "$out/plan-manifest.json"
""",
            "py": """case "$1" in */keyed_gates.py) ;; *) exec "$0.probe" "$@";; esac
echo "py $*" >> "$CALLS"
report=""; releases=0; last=""; work=""
for ((i=1; i<=$#; i++)); do j=$((i+1)); k=$((i+2))
  case "${!i}" in --report) report=${!j};; --work) work=${!j};; --release) releases=$((releases+1)); last=${!j}; [ -f "${!k}" ] || exit 2;; --keys|--extras|--extras-delta|--retrain|--query-model) [ -f "${!j}" ] || exit 2;; esac
done
[ "$releases" != "${GATES_ERROR:-}" ] || exit "${GATES_EXIT:-2}"
mkdir -p "$work"; printf 'a query\\nanother\\n' > "$work/queries.txt"
passed=true; [ "$releases" -lt "${GATES_FAIL_FROM:-99}" ] || passed=false
jq -n --argjson passed $passed --argjson segments $releases --slurpfile m "$last" '{tool: "keyed_gates", reportVersion: 1, passed: $passed, skipped: [],
  set: {identityDigest: $m[0].identityDigest, libraryVersion: 30, libraryReleaseTag: $m[0].libraryReleaseTag, segments: $segments, slotsDead: 0, slotsLive: 9},
  gates: [{gate: "G3", status: "passed"}, {gate: "G4", status: "passed"}, {gate: "G6", status: (if $passed then "passed" else "failed" end),
    metrics: {queries: 200, recallAt10: 0.991, recallAt50: 0.987, minRecallAt10: 0.98, minRecallAt50: 0.98}}]}' > "$report"
[ $passed = true ]
"""})
        return {**env, "EXPORT_STUB": self.root / "bin/export", "SCRIPTS": HERE, "REAL_PYTHON": sys.executable, "args": ("--family", WINDOWS)}

    def wrap_stubs(self, wrap):
        """Each stub of `wrap` runs its body, and calls the one it replaces as "$0.probe"."""
        for name, body in wrap.items():
            path = self.root / "bin" / name
            path.rename(self.root / "bin" / (name + ".probe"))
            path.write_text("#!/usr/bin/env bash\n" + body)
            path.chmod(0o755)

    def new_engine(self):
        """A release whose application holds the new engine, on a machine with none of the plugin's tools."""
        env = self.engine_stubs()
        self.write_provenance(channel="released", indexFormat="otzaria_search", indexArchive="search.zip", indexArchiveSha256="9" * 64,
                              semanticModels={WINDOWS: {"familyId": "test/keyed", "chunkingIdentity": "320260894818558297",
                                                        "releasePrefix": KEYED + "-"}})
        (self.root / "assets" / TAG / "otzaria-library-index.tar.zst.manifest.json").unlink()
        self.wrap_stubs({
            # the engine's identity of the codec, in place of the plan's and the hash of the model file
            "cli": """"$0.probe" "$@" || exit
[ "$1" = assemble ] || exit 0
out=""; for ((i=1; i<=$#; i++)); do [ "${!i}" != --out ] || { j=$((i+1)); out=${!j}; }; done
jq --argjson i "$RELEASE_IDENTITY" '. + $i' "$out/release.json" > "$out/r" && mv "$out/r" "$out/release.json"
"""})
        identity = plan_identity.identity_of(json.loads(self.model(WINDOWS).read_text()), "rot192-i8i4")
        self.digest = plan_identity.digest_of(identity)
        exporter = self.root / "bin/stub-planner"
        (self.root / "bin/export").rename(exporter)
        (self.root / "bin/validate").unlink()
        return {**env, "OTZARIA_INDEX_ENGINE": "new", "EXPORT_STUB": exporter,
                "RELEASE_IDENTITY": json.dumps({"identity": identity, "identityDigest": self.digest})}

    def new_engine_chain(self, env, **changes):
        """What a keyed release of the previous library left, under the engine's identity."""
        identity = json.loads(subprocess.run([sys.executable, HERE / "plan_identity.py", "--model", self.model(WINDOWS), "--passage-quantization",
                                              "fp32"], capture_output=True, text=True, check=True).stdout)["identity"]
        text = json.dumps(identity, sort_keys=True, separators=(",", ":")) + "\n"
        self.write_keyed_chain(plan_identity_sha256=hashlib.sha256(text.encode()).hexdigest(), **changes)
        self.keyed_chain_state(29)
        return {**env, "mode": "auto", "PUBLISHED_TAGS": f"{KEYED}-{self.PREV}"}

    def published_kind(self):
        return json.loads((self.state / "ledger-keyed" / self.digest[:8] / "published.json").read_text())["kind"]

    def test_a_keyed_dry_run_of_an_old_engine_release_reports_the_new_path_beside_it(self):
        summary = self.root / "summary.md"
        env = {**self.engine_stubs(), "LIBRARY_VECTORS_KEYED": "true", "GITHUB_STEP_SUMMARY": summary}
        p, calls = self.run_driver(TO_EMBED=0, **env)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        fw = self.state / "work" / TAG / WINDOWS
        report = summary.read_text()
        self.assertIn((fw / "compare-new-engine/report.md").read_text(), report)
        for line in ("| `records.bin` | yes |", "| `embed.jsonl` | yes |", "| recallAt10 | 0.991 | 0.991 | 0 |", "the same 2 queries",
                     f"- `keys.olk`: SHA-256 `{hashlib.sha256((fw / 'keyed/files/keys.olk').read_bytes()).hexdigest()}`"):
            self.assertIn(line, report)
        old = next(c for c in calls if c.startswith("validate ") and "--queries" in c)
        self.assertIn(f"--queries {fw}/keyed/gates/queries.txt --skip G3 --skip G4", old)
        self.assertFalse((fw / "compare-new-engine/plan").exists())
        # A publishing run, and a dry run of the segment, compare nothing
        for mode, keyed in (("base", "true"), ("dry-run", "false")):
            self.reset_execution()
            p, calls = self.run_driver(mode=mode, TO_EMBED=0, **{**env, "LIBRARY_VECTORS_KEYED": keyed})
            self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
            self.assertFalse([c for c in calls if "keyed_gates.py" in c or "compare-new-engine" in c])

    def test_the_comparison_never_changes_the_runs_result(self):
        env = {**self.engine_stubs(), "LIBRARY_VECTORS_KEYED": "true"}
        planner = self.root / "bin/build-plan"
        works = planner.read_text()
        du = self.root / "net/du"
        full = f'#!/usr/bin/env bash\n[ "$1" = -sb ] || exec {shlex.quote(shutil.which("du"))} "$@"\nprintf "9000000000000000\\t%s\\n" "$2"\n'
        for label, plan, space, why in (("no plan", works.replace("jq --argjson", "exit 7; jq --argjson"), "", "stopped (exit 7)"),
                                        ("another plan", works + 'echo more >> "$out/records.bin"\n', "", "| `records.bin` | **no** |"),
                                        ("no room", works, full, "comparison with the new engine: skipped, only ")):
            with self.subTest(label):
                self.reset_execution()
                planner.write_text(plan)
                du.write_text(space or f'#!/usr/bin/env bash\nexec {shlex.quote(shutil.which("du"))} "$@"\n')
                du.chmod(0o755)
                p, _ = self.run_driver(TO_EMBED=0, GATES_FAIL_FROM=1, VALIDATE_FAILS="", **env)
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                self.assertIn(why, p.stdout)
                self.assertNotIn("::error::", p.stdout)
                self.assertIn("dry run: built and verified", p.stdout)

    def test_the_new_engines_vectors_come_from_the_database_alone(self):
        env = self.new_engine()
        p, calls = self.run_driver(mode="base", TO_EMBED=0, **env)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        # neither the plugin's tools nor the index, which no tool here opens
        self.assertFalse([c for c in calls if c.startswith(("export ", "validate"))])
        self.assertFalse([c for c in calls if "release download" in c and "otzaria-library-index.tar" in c])
        self.assertFalse((self.state / "work" / TAG / "index").exists())
        plan = calls[self.index_of(calls, "/plan")]
        self.assertTrue(plan.startswith(f"build-plan --seforim-db {self.state / 'work' / TAG / 'seforim.db'} --library-version 30 --release-tag {TAG} "), plan)
        self.assertNotIn("--index", plan)
        self.assertIn("--threads ", plan)
        # the published index is what the gates are given, before anything is uploaded
        fw, stem, tag = self.state / "work" / TAG / WINDOWS, f"otzaria-vectors-{self.digest[:8]}-v30-base", f"{KEYED}-{TAG}"
        gates = [c for c in calls if "keyed_gates.py" in c]
        self.assertEqual(len(gates), 1, gates)
        self.assertIn(f"--release {fw}/keyed/files/{stem}.manifest.json {fw}/keyed/base/segment.ivf.faiss ", gates[0])
        self.assertIn(f"--plan {fw}/plan ", gates[0])
        self.assertNotIn("--retrain", gates[0])
        self.assertLess(calls.index(gates[0]), self.index_of(calls, f"gh release create {tag} "))
        self.assertIn("(validation.json): recall@10 0.991, recall@50 0.987, 200 queries", p.stdout)
        self.assertEqual({c.split()[3] for c in calls if c.startswith("gh release create ")}, {tag})
        uploads = self.keyed_uploads(calls, tag)
        self.assertEqual(uploads[-5:], ["keys.olk", "keys.oka", "gates.json", "validation.json", f"{stem}.manifest.json"])
        self.assertIn("--prerelease=true", calls[self.index_of(calls, f"gh release create {tag} ")])
        built_by = re.search(r"--built-by (\{.*?\})", calls[self.index_of(calls, "cli assemble --kind base")]).group(1)
        self.assertEqual((json.loads(built_by)["sidecar"], "plugin" in json.loads(built_by)), (PIN["SIDECAR_REV"], False))
        self.assertIn("(keyed_gates.py on the installed index: G3, G4, G6)", (self.root / f"uploaded.tsv.notes.{tag}").read_text())
        # and a second run finds the release verified
        self.calls.unlink()
        p, calls = self.run_driver(mode="base", TO_EMBED=0, **env)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("all requested families already verified and published", p.stdout)

    def old_engines_release(self, env):
        """A keyed base published for the released index, its report the old engine's tool's: (release, its files)."""
        p, _ = self.run_driver(mode="base", TO_EMBED=0, **env)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        release = self.root / f"uploaded.tsv.d/{KEYED}-{TAG}"
        report = release / "validation.json"
        report.write_text(json.dumps({**json.loads(report.read_text()), "tool": "validate_semantic_vectors"}))
        with (self.root / "uploaded.tsv").open("a") as sizes:
            sizes.write(f"{release.name}\t{report.name}\t{report.stat().st_size}\n")
        self.calls.unlink()
        return release, {f.name: f.read_bytes() for f in release.iterdir()}

    def test_a_published_release_the_new_gates_have_not_seen_is_gated_as_it_is_published(self):
        env = {**self.new_engine(), "mode": "base", "TO_EMBED": 0}
        run = {k: v for k, v in env.items() if k not in ("mode", "TO_EMBED")}
        release, files = self.old_engines_release(run)
        work, stem = self.state / "work" / TAG, f"otzaria-vectors-{self.digest[:8]}-v30-base"
        for label, before in (("where it was built", lambda: None), ("on a machine that kept nothing of it", lambda: shutil.rmtree(work))):
            with self.subTest(label):
                before()
                p, calls = self.run_driver(**env, PUBLISHED_TAGS=f"{KEYED}-delta-{TAG}")
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                self.assertIn(f"::warning::{KEYED}-delta-{TAG} was checked by the old engine's tool alone", p.stdout)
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
        run = self.new_engine()
        release, files = self.old_engines_release(run)
        self.wrap_stubs({"gh": """"$0.probe" "$@" || exit
case " $* " in " release download "*"/published/files "*) [ -z "${SPOIL:-}" ] || echo more >> "$(echo "${*}" | sed 's/.*--dir \\([^ ]*\\) .*/\\1/')/$SPOIL";; esac
"""})
        for fault, why in (({"GATES_FAIL_FROM": 1}, "did not pass the gates of the new engine (exit 1)"), ({"GATES_ERROR": 1}, "(exit 2)"),
                           ({"TO_EMBED": 5}, "the warehouse lacks 5 text(s)"), ({"SPOIL": "keys.olk"}, "are not the published ones")):
            with self.subTest(fault):
                p, calls = self.run_driver(mode="base", **{"TO_EMBED": 0, **fault}, **run)
                self.assertNotEqual(p.returncode, 0, p.stdout + p.stderr)
                self.assertIn(why, p.stdout)
                self.assertFalse([c for c in calls if c.startswith(("gh release upload", "gh release create", "gh release delete", "gh release edit"))])
                self.assertEqual({f.name: f.read_bytes() for f in release.iterdir()}, files)
                self.calls.unlink()

    def test_an_unfinished_publication_of_the_old_engine_is_gated_and_then_finished(self):
        run = self.new_engine()
        release, files = self.old_engines_release(run)
        fw = self.state / "work" / TAG / WINDOWS
        (fw / "completed.json").unlink()
        shutil.rmtree(self.state / "ledger-keyed")
        (fw.parent / "checkpoints" / pipeline_state.receipt_path(fw.parent / "checkpoints", f"{WINDOWS}:persist").name).unlink()
        p, calls = self.run_driver(mode="base", TO_EMBED=0, **run)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(self.keyed_uploads(calls, release.name), ["validation-keyed.json"])
        self.assertTrue((fw / "completed.json").is_file())
        self.assertEqual(self.published_kind(), "base")

    def test_the_applications_release_sync_finds_a_keyed_release_ready(self):
        env = self.new_engine()
        self.write_provenance(**{**json.loads(self.provenance.read_text()), "requiredSemanticModels": [WINDOWS]})
        driver = self.unpinned_driver()   # the index in two parts, as a real one of over 1.9 GB
        driver.write_text(driver.read_text().replace("PART_SIZE=1992294400", "PART_SIZE=40"))
        p, _ = self.run_driver(mode="base", TO_EMBED=0, driver=driver, **env)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        remote = self.root / "uploaded.tsv.d"
        stem = f"otzaria-vectors-{self.digest[:8]}-v30-base"
        release = remote / f"{KEYED}-{TAG}"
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

    def test_the_new_engine_embeds_with_no_retrieval_pilot(self):
        p, calls = self.run_driver(TO_EMBED=100000, VECTORS_RETRIEVAL_PILOT="true", **self.new_engine())
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("retrieval pilot: not run for the new engine", p.stdout)
        self.assertEqual(len([c for c in calls if "embed_worker.py" in c]), 1)
        self.assertFalse([c for c in calls if "retrieval_pilot" in c or "retrieval-pilot" in c or c.startswith("gh release create")])
        self.assertEqual(len([c for c in calls if "keyed_gates.py" in c]), 1)   # a dry run is checked too

    def test_the_new_engines_delta_is_checked_after_the_previous_base_and_at_the_end_of_the_chain(self):
        env = self.new_engine_chain(self.new_engine(), chain=2)
        self.keyed_chain_state(27)   # the chain's base
        p, calls = self.run_driver(TO_EMBED=0, RETRAIN=1, **env)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        fw, dtag = self.state / "work" / TAG / WINDOWS, f"{KEYED}-delta-{TAG}"
        gates = [c for c in calls if "keyed_gates.py" in c]
        self.assertEqual([c.count("--release ") for c in gates], [1, 2, 4])
        extras = f"--extras-delta {self.state}/keys/v29.oka {fw}/keyed/files/keys.okadelta "
        self.assertEqual([extras in c for c in gates], [False, True, True])
        kept, retrain = self.state / "ivf" / WINDOWS, f"--retrain {fw}/keyed/files/{'ab' * 16}.retrain.json "
        delta = f"--release {fw}/keyed/files/otzaria-vectors-{self.digest[:8]}-v29-v30.manifest.json {fw}/keyed/delta/segment.ivf.faiss "
        self.assertIn(f"{retrain}--release {fw}/keyed/installed/previous/release.ivf.json {kept}/v29.ivf.faiss {delta}", gates[1])
        # a chain's deltas keep no index, and are made again on its quantizer; its base's is kept
        self.assertIn(f"{retrain}--release {fw}/keyed/installed/chain-0/release.ivf.json {kept}/v27.ivf.faiss "
                      f"--release {fw}/keyed/installed/chain-1/release.ivf.json {fw}/keyed/installed/chain-1/segment.ivf.faiss "
                      f"--release {fw}/keyed/installed/chain-2/release.ivf.json {fw}/keyed/installed/chain-2/segment.ivf.faiss {delta}", gates[2])
        rebuilt = [c for c in calls if "build_ivf.py" in c and "/installed/" in c]
        self.assertEqual([f"--base-index {kept}/v27.ivf.faiss " in c for c in rebuilt], [True, True], rebuilt)
        self.assertFalse((fw / "keyed" / "installed").exists())
        self.assertEqual(self.keyed_uploads(calls, dtag)[-4:], ["gates.json", "validation.json", "validation-chain.json",
                                                                f"otzaria-vectors-{self.digest[:8]}-v29-v30.manifest.json"])
        self.assertIn("(keyed_gates.py on the installed index, the delta installed after the base of", (self.root / f"uploaded.tsv.notes.{dtag}").read_text())
        self.assertEqual(self.published_kind(), "delta")

    def test_a_new_engine_run_that_died_after_its_key_files_were_kept_is_finished_by_the_next(self):
        env = self.new_engine_chain(self.new_engine(), chain=1)
        self.keyed_chain_state(28)
        fw, dtag = self.state / "work" / TAG / WINDOWS, f"{KEYED}-delta-{TAG}"
        manifest = f"otzaria-vectors-{self.digest[:8]}-v29-v30.manifest.json"
        build_ivf = self.root / "ivf/build_ivf.py"   # the real one writes over no index
        build_ivf.write_text(build_ivf.read_text().replace("import uuid\n", "import uuid\nassert not seg.with_suffix('.ivf.faiss').exists(), seg\n"))
        gates = []
        for cut in (manifest, manifest, ""):
            p, calls = self.run_driver(TO_EMBED=0, RETRAIN=1, FAIL_UPLOAD=cut, **env)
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
        env = self.new_engine_chain(self.new_engine(), chain=1)
        self.keyed_chain_state(28)
        ivf = self.state / "ivf" / WINDOWS
        (ivf / "cd.quantizer.ivf.faiss").write_text("q")
        (ivf / "cd.quantizer.ivf.json").write_text(json.dumps({"segment": {"to_library_version": 29}}))
        p, calls = self.run_driver(TO_EMBED=0, **env)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        rebuilt = [c for c in calls if "build_ivf.py" in c and "/installed/" in c]
        self.assertEqual([("/chain-0/" in c, f"--base-index {ivf}/cd.quantizer.ivf.faiss " in c) for c in rebuilt], [(True, True), (False, True)])
        self.assertIn(f"/installed/previous/release.ivf.json {ivf}/v29.ivf.faiss ", next(c for c in calls if "keyed_gates.py" in c and "/previous/" in c))

    def test_a_delta_that_fails_the_new_gates_leaves_the_base_alone(self):
        for fault in ({"GATES_FAIL_FROM": 2}, {"GATES_FAIL_FROM": 3}):
            with self.subTest(fault):
                self.tearDown(); self.setUp()
                env = self.new_engine_chain(self.new_engine(), chain=1)
                self.keyed_chain_state(28)
                p, calls = self.run_driver(TO_EMBED=0, **fault, **env)
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                self.assertIn(f"::warning::{KEYED}-{TAG} is published as a base alone, with no delta: the delta, installed as a device installs it", p.stdout)
                self.assertEqual({c.split()[3] for c in calls if c.startswith("gh release create ")}, {f"{KEYED}-{TAG}"})
                self.assertEqual(self.published_kind(), "base")

    def test_gates_of_a_delta_that_gave_no_verdict_stop_the_run_and_the_next_publishes_both(self):
        for label, chain, fault, why in (("no space for a chain's index", 2, {}, "the index of v28, to check the chain"),
                                         ("no space for a retrain", 1, {"RETRAIN": 1}, "the retrain of "),
                                         ("a chain's index that fails", 2, {"NO_INDEX_FOR": "/installed/"}, "AssertionError: no index"),
                                         ("a tool's error", 1, {"GATES_ERROR": 2}, "the gates of the delta ended without a verdict (exit 2)"),
                                         ("a crash", 1, {"GATES_ERROR": 3, "GATES_EXIT": 1}, "the gates of the delta ended without a verdict (exit 1)")):
            with self.subTest(label):
                self.tearDown(); self.setUp()
                env = self.new_engine_chain(self.new_engine(), chain=chain)
                self.keyed_chain_state(29 - chain)
                build_ivf = self.root / "ivf/build_ivf.py"
                build_ivf.write_text("import os, sys\nassert os.environ.get('NO_INDEX_FOR', 'none') not in ' '.join(sys.argv), 'no index'\n" + build_ivf.read_text())
                if label.startswith("no space"):   # none from the base's verdict on
                    fault = {**fault, "GATED": self.state / "work" / TAG / WINDOWS / "release/validation.json"}
                df = self.root / "net/df"
                df.write_text('#!/usr/bin/env bash\nfree=999999999; [ ! -f "${GATED:-/none}" ] || free=0\n'
                              'printf "Filesystem 1024-blocks Used Available Capacity Mounted on\\nstub 1 1 $free 1%% /\\n"\n')
                df.chmod(0o755)
                p, calls = self.run_driver(TO_EMBED=0, **fault, **env)
                self.assertNotEqual(p.returncode, 0, p.stdout + p.stderr)
                self.assertIn(why, p.stdout + p.stderr)
                self.assertNotIn("is published as a base alone", p.stdout)
                self.assertFalse([c for c in calls if c.startswith("gh release create ")])
                self.calls.unlink()
                p, calls = self.run_driver(TO_EMBED=0, **env, **{k: v for k, v in fault.items() if k == "RETRAIN"})
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                self.assertEqual({c.split()[3] for c in calls if c.startswith("gh release create ")}, {f"{KEYED}-{TAG}", f"{KEYED}-delta-{TAG}"})
                self.assertFalse([c for c in calls if "cli assemble" in c])

    def test_a_base_that_fails_the_new_gates_publishes_nothing(self):
        env = self.new_engine_chain(self.new_engine())
        for fault in ({"GATES_FAIL_FROM": 1}, {"GATES_ERROR": 1}):
            with self.subTest(fault):
                p, calls = self.run_driver(TO_EMBED=0, **fault, **env)
                self.assertNotEqual(p.returncode, 0)
                self.assertIn("base validation failed; nothing is published", p.stdout)
                self.assertFalse([c for c in calls if c.startswith(("gh release create", "gh release upload"))])

    def test_another_build_of_the_index_is_gated_again(self):
        env, keyed = self.new_engine(), self.state / "work" / TAG / WINDOWS / "keyed"
        for gated, after in ((1, lambda: shutil.rmtree(keyed)), (1, lambda: None), (0, lambda: None)):
            p, calls = self.run_driver(TO_EMBED=0, **env)
            self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
            self.assertEqual(len([c for c in calls if "keyed_gates.py" in c]), gated)
            self.calls.unlink()
            after()

    def test_the_new_engines_identity_is_held_at_the_plan_and_in_the_release(self):
        env = self.new_engine()
        p, calls = self.run_driver(TO_EMBED=0, ANOTHER_IDENTITY=1, **env)
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertIn("build-plan wrote another identity than plan_identity.py", p.stdout)
        self.assertFalse([c for c in calls if "cli assemble" in c])
        self.reset_execution()
        p, _ = self.run_driver(TO_EMBED=0, **{**env, "RELEASE_IDENTITY": json.dumps({"identityDigest": "0" * 64})})
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertIn("was assembled under another identity than plan_identity.py's", p.stdout)

    def test_the_engine_of_a_run_is_the_released_indexs(self):
        env = self.new_engine()
        for mode in ("dry-run", "base"):
            for index_format, engine, why in (("otzaria-search-index", "new", "is the old engine's, and OTZARIA_INDEX_ENGINE is new"),
                                              ("tantivy", "new", "names no engine known here")):
                with self.subTest(mode=mode, index_format=index_format):
                    self.reset_execution()
                    self.write_provenance(channel="released", semanticModels={}, indexFormat=index_format)
                    p, calls = self.run_driver(mode=mode, TO_EMBED=0, **{**env, "OTZARIA_INDEX_ENGINE": engine})
                    self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
                    self.assertIn(why, p.stdout)
                    self.assertFalse([c for c in calls if c.startswith("build-plan ") and "--out " in c and "/.none" not in c])
        p, _ = self.run_driver(**{**env, "OTZARIA_INDEX_ENGINE": "both"})
        self.assertEqual(p.returncode, 64)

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
        env = {**self.new_engine(), **self.index_dry_run()}
        self.provenance.unlink()
        p, calls = self.run_driver(TO_EMBED=0, **env)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("gh run download 123 --repo o/r --name library-index-dry-run-log ", "\n".join(calls))
        self.assertEqual(len([c for c in calls if "keyed_gates.py" in c]), 1)
        # a run that publishes, or one for the old engine, refuses it before anything
        for mode, engine in (("base", "new"), ("auto", "new"), ("dry-run", "old")):
            with self.subTest(mode=mode, engine=engine):
                self.calls.unlink(missing_ok=True)
                p, calls = self.run_driver(mode=mode, TO_EMBED=0, **{**env, "OTZARIA_INDEX_ENGINE": engine})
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

    def test_a_run_for_the_old_engine_refuses_the_new_engines_index(self):
        self.write_provenance(channel="released", semanticModels={}, indexFormat="otzaria_search")
        for mode in ("dry-run", "base"):
            p, calls = self.run_driver(mode=mode, TO_EMBED=0)
            self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
            self.assertIn("is the new engine's, and OTZARIA_INDEX_ENGINE is old", p.stdout)
            self.assertFalse([c for c in calls if c.startswith("export ") and "--out" in c])

    def test_the_new_engine_takes_no_family_installed_from_its_segment(self):
        env = self.new_engine()
        (self.root / "bundled").write_text("test/keyed\n")
        p, calls = self.run_driver(mode="base", TO_EMBED=0, **env)
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertIn(f"{WINDOWS} is installed from its segment, and the application of {TAG} reads the keyed layout alone", p.stdout)
        self.assertFalse([c for c in calls if "gh release" in c])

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
        env = {**self.keyed_tools(), **self.host_without_room_for_the_keyed_layout()}
        p, calls = self.run_driver(TO_EMBED=5, args=("--family", WINDOWS), **env)
        self.assert_refused_before_work_for_the_keyed_layout(p, calls)

    def test_with_every_vector_in_the_warehouse_the_keyed_shortage_is_refused_before_assembly(self):
        # run 50734154492: "To embed: 0", so no cold preflight; it failed at step 6 after assembly and validation
        env = {**self.keyed_tools(), **self.host_without_room_for_the_keyed_layout()}
        p, calls = self.run_driver(TO_EMBED=0, args=("--family", WINDOWS), **env)
        self.assert_refused_before_work_for_the_keyed_layout(p, calls)

    def test_a_resume_is_not_charged_again_for_the_release_and_package_it_keeps(self):
        # Step 6 failed after the release and its package were built. The next run reuses both, so a
        # host with room for the keyed layout alone is enough: neither gate charges what is on disk.
        tools, args = self.keyed_tools(), ("--family", WINDOWS, "--resume")
        p, calls = self.run_driver(TO_EMBED=0, args=args, FAIL_KEYS=1, **tools)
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
        p, calls = self.run_driver(TO_EMBED=0, args=args, VECTORS_CONTROL_PYTHON=control, **tools)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertFalse([c for c in calls if "cli assemble" in c or "artifact_io.py pack" in c and "/release/segment.oxv" in c], calls)
        self.assertTrue([c for c in calls if "build_ivf.py" in c], calls)

    def test_the_keyed_gate_admits_only_a_keyed_layout_that_step_6_builds(self):
        # the bundled (legacy) family on the same host: no keyed layout, so no keyed gate refuses it
        env = {**self.keyed_tools(), **self.host_without_room_for_the_keyed_layout()}
        p, calls = self.run_driver(TO_EMBED=0, args=("--family", LEGACY), **env)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertFalse((self.state / "work" / TAG / LEGACY / "capacity-keyed.json").exists())
        # a publishing run builds the keyed layout only behind LIBRARY_VECTORS_KEYED, and admits it only then
        tools, fw = self.keyed_tools(), self.state / "work" / TAG / WINDOWS
        for switch, built in (({}, False), ({"LIBRARY_VECTORS_KEYED": "true"}, True)):
            with self.subTest(switch=switch):
                self.reset_execution(ledger=True)
                p, calls = self.run_driver(mode="base", TO_EMBED=0, args=("--family", WINDOWS), **tools, **switch)
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                self.assertEqual((fw / "capacity-keyed.json").exists(), built)
                self.assertEqual(bool([c for c in calls if "build_ivf.py" in c]), built)
                if built:
                    self.assertTrue(json.loads((fw / "capacity-keyed.json").read_text())["passed"])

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
                package = self.state / "model-cache" / LEGACY_PIN["PASSAGE_PACKAGE_CHECKSUM"]
                fetch = calls[self.index_of(calls, "model_package.py fetch")]
                for arg in ("--cache " + str(self.state / "model-cache"), "--checksum " + LEGACY_PIN["PASSAGE_PACKAGE_CHECKSUM"],
                            "--graph " + LEGACY_PIN["MODEL_GRAPH"], "--repo " + LEGACY_PIN["MODEL_REPO"], "--revision " + LEGACY_PIN["MODEL_REVISION"]):
                    self.assertIn(arg + " ", fetch + " ")
                embed = self.index_of(calls, "cli embed-shard")
                self.assertGreater(embed, self.index_of(calls, "model_package.py fetch"))
                for arg in ("--plan ", "--model-file " + str(package / LEGACY_PIN["MODEL_GRAPH"]),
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
        def export(*args):
            return subprocess.run([str(self.root / "bin" / "export"), *args, "--out", str(self.root / "p")],
                                  env=env, capture_output=True, text=True)
        self.assertNotEqual(export("--seforim-db", str(db), "--warehouse", str(missing)).returncode, 0)
        # a schema 5 index cannot be planned without the DB, nor with one that does not read
        no_db = export("--warehouse", str(self.warehouse))
        self.assertNotEqual(no_db.returncode, 0)
        self.assertIn("pass --seforim-db", no_db.stderr)
        self.assertNotEqual(export("--seforim-db", str(self.root / "nowhere.db"), "--warehouse", str(self.warehouse)).returncode, 0)
        self.assertEqual(export("--seforim-db", str(db), "--warehouse", str(self.warehouse)).returncode, 0)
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
        self.assertNotIn("--warehouse", calls[self.index_of(calls, "--library-version ")])   # every text is planned
        add = self.index_of(calls, "cli warehouse-add")
        for arg in ("--create", "--model " + str(self.model(LEGACY)), "--passage-quantization fp32",
                    "--plan "):
            self.assertIn(arg, calls[add])
        self.assertLess(add, self.index_of(calls, "cli assemble --kind base"))
        self.assertTrue((self.warehouse / "warehouse.json").exists())
        # the next family plans against the warehouse the first one created, and adds to it
        exports = [c for c in calls if c.startswith("export --index") and " --out " in c]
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
            self.assertIn(f"--repo {LEGACY_PIN['MODEL_REPO']} --revision {LEGACY_PIN['MODEL_REVISION']} ", c + " ")

    def test_a_runner_with_a_warehouse_plans_against_it_and_adds_to_it(self):
        p, calls = self.run_driver(TO_EMBED=2_000_000)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("--warehouse " + str(self.warehouse), calls[self.index_of(calls, "--library-version ")])
        self.assertNotIn("--create", calls[self.index_of(calls, "cli warehouse-add")])

    def test_a_warehouse_directory_without_its_manifest_is_refused_before_the_build(self):
        (self.warehouse / "warehouse.json").unlink()
        (self.warehouse / "vectors.f32").write_bytes(b"\0" * 1024)
        p, calls = self.run_driver(mode="base")
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("no warehouse.json", p.stdout)
        self.assertFalse([c for c in calls if "release download" in c or c.startswith(("export ", "cli ", "py "))])
        self.assertEqual((self.warehouse / "vectors.f32").stat().st_size, 1024)   # never recreated over

    def test_a_warehouse_is_verified_before_the_index_downloads_and_the_plan_reads_it(self):
        p, calls = self.run_driver(TO_EMBED=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        checks = [c for c in calls if "warehouse-verify" in c]
        self.assertEqual(checks, [f"cli warehouse-verify --warehouse {self.warehouse} --repair"])
        check = calls.index(checks[0])
        self.assertLess(check, self.index_of(calls, "--pattern otzaria-library-index.tar.zst.part-000"))
        self.assertLess(check, self.index_of(calls, "--library-version "))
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
        self.assertFalse([c for c in calls if (c.startswith("export ") and "--identity-only" not in c) or c.startswith("py ") or ".part-" in c or "embed-shard" in c
                          or "warehouse-add" in c or "release create" in c])

    def test_a_warehouse_index_that_is_not_its_keys_is_rebuilt_before_the_plan_and_the_build_goes_on(self):
        (self.warehouse / "index.fault").write_text("")
        p, calls = self.run_driver(TO_EMBED=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("\nIndex rebuilt:   ", p.stdout)
        self.assertFalse((self.warehouse / "index.fault").exists())
        self.assertLess(self.index_of(calls, "cli warehouse-verify"), self.index_of(calls, "--library-version "))
        # the split read a sound index: no text the warehouse holds went to be embedded
        self.assertFalse([c for c in calls if "embed_worker.py" in c or "embed-shard" in c or "warehouse-add" in c])
        self.assertIn("dry run: built and verified", p.stdout)

    def test_an_empty_plan_on_a_runner_with_no_warehouse_stops_before_assembling(self):
        shutil.rmtree(self.warehouse)
        p, calls = self.run_driver(TO_EMBED=0)
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("no warehouse", p.stdout)
        self.assertFalse([c for c in calls if "cli assemble" in c])

    def test_the_release_is_validated_on_its_index_with_every_gate_before_anything_is_published(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        work, cache = self.state / "work" / TAG, self.state / "model-cache"
        fetch = calls[self.index_of(calls, "--checksum " + LEGACY_PIN["QUERY_PACKAGE_CHECKSUM"])]
        for arg in ("model_package.py fetch", "--cache " + str(cache), "--graph " + LEGACY_PIN["QUERY_GRAPH"],
                    "--repo " + LEGACY_PIN["MODEL_REPO"], "--revision " + LEGACY_PIN["MODEL_REVISION"]):
            self.assertIn(arg + " ", fetch + " ")
        validations = [i for i,c in enumerate(calls) if c.startswith("validate --index")]
        self.assertEqual(len(validations), len(FAMILIES))
        self.assertEqual(len([c for c in calls if c.startswith("validate-session ")]),len(FAMILIES))
        for (name,prefix),i in zip(FAMILIES,validations):
            with self.subTest(family=name):
                fw=work/name
                args=calls[i].split()[1:]
                pairs=dict(zip(args[::2],args[1::2]))
                expected={"--index":str(work/"index/index"),"--seforim-db":str(work/"seforim.db"),
                    "--release":str(fw/"release"),"--plan":str(fw/"plan"),"--warehouse":str(self.warehouse),
                    "--model":str(cache/LEGACY_PIN["QUERY_PACKAGE_CHECKSUM"]/LEGACY_PIN["QUERY_GRAPH"]),
                    "--model-identity":str(self.model(name)),"--onnx-runtime":str(self.ort),
                    "--threads":pairs["--threads"],"--query-batch":"8", "--source-cache":str(self.state/"source-cache"),
                    "--source-catalog":str(work/"source-catalog.json"),
                    "--source-catalog-sha256":hashlib.sha256((work/"source-catalog.json").read_bytes()).hexdigest(),
                    "--report":str(fw/"release/validation.json")}
                if name in G6_FLOORS:
                    expected.update({"--min-recall-10":G6_FLOORS[name][0],"--min-recall-50":G6_FLOORS[name][1]})
                if name in G6_QUERIES:
                    expected["--sample-queries"]=G6_QUERIES[name]
                self.assertEqual(pairs,expected)
                self.assertGreater(int(pairs["--threads"]),0)
                self.assertEqual(calls[i+1],"validate-env TMPDIR="+str(fw))
                assemble=next(j for j,c in enumerate(calls) if c.startswith("cli assemble --kind base --verify") and str(fw/"plan") in c)
                files=next(j for j,c in enumerate(calls) if c.startswith("cli release-files") and str(fw/"release") in c)
                publish=self.index_of(calls,"gh release create "+prefix+"-"+TAG)
                self.assertTrue(assemble<i<files<publish)

    def test_a_release_the_validator_does_not_pass_is_never_published(self):
        for env, code in (({"VALIDATE_FAILS": "G6"}, 1), ({"VALIDATE_FAILS": "G3 G4"}, 1), ({"VALIDATE_UNREADABLE": "1"}, 2)):
            with self.subTest(env=env):
                self.reset_execution(ledger=True)
                p, calls = self.run_driver(mode="base", TO_EMBED=0, **env)
                self.assertNotEqual(p.returncode, 0)
                self.assertIn(f"base validation failed (exit {code})", p.stdout)
                after = calls[self.index_of(calls, "validate --index"):]
                self.assertFalse([c for c in after if c.startswith("gh ") or "release-files" in c])
                self.assertFalse([c for c in calls if "gh release create" in c or "gh release upload" in c
                                  or "gh release edit" in c])
                self.assertFalse((self.state / "ledger").exists())

    def test_a_dry_run_the_validator_does_not_pass_fails_too(self):
        p, calls = self.run_driver(TO_EMBED=0, VALIDATE_FAILS="G4")
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("base validation failed (exit 1)", p.stdout)
        self.assertFalse([c for c in calls if "release-files" in c])

    def test_a_missing_validator_stops_the_build_before_it_starts(self):
        p, calls = self.run_driver(VALIDATE_SEMANTIC_VECTORS=str(self.root / "bin" / "no-validator"))
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("validate_semantic_vectors is not at", p.stdout)
        self.assertFalse([c for c in calls if "release download" in c])

    def test_the_stub_validator_refuses_what_the_real_one_refuses(self):
        release, index, plan = self.root / "rel", self.root / "idx", self.root / "plan"
        release.mkdir(); index.mkdir(); plan.mkdir()
        for f in ("segment.oxv", "release.json"):
            (release / f).write_text("x")
        (plan / "plan-manifest.json").write_text("{}")
        model, ort = self.root / "q.onnx", self.root / "libonnxruntime.so"
        model.write_text("x"); ort.write_text("x")
        g6 = ["--warehouse", str(self.warehouse), "--model", str(model), "--model-identity", str(self.model(LEGACY))]
        db = self.root / "seforim.db"
        db.write_text("x")
        base = ["--index", str(index), "--seforim-db", str(db), "--release", str(release)]
        report = self.root / "report.json"
        for args, code in ((base + g6, 0), (base + g6 + ["--onnx-runtime", str(ort), "--plan", str(plan)], 0),
                           (["--index", str(index), "--release", str(release)] + g6, 2),   # no --seforim-db
                           (["--index", str(index), "--seforim-db", str(self.root / "nowhere.db"), "--release", str(release)] + g6, 2),
                           (base + ["--report", str(report)], 1),                       # G6 not given: not run
                           (base + g6[:2], 2),                                          # G6 half given
                           (base + g6 + ["--frobnicate", "1"], 2),
                           (base + ["--skip", "G3", "--skip", "G4", "--skip", "G6"], 2),
                           (base + ["--skip", "G6"], 0),
                           (["--release", str(release)] + g6, 2),                      # no --index
                           (["--index", str(index)] + g6, 2),                          # no set
                           (base + g6 + ["--threads", "0"], 2),
                           (["--index", str(index), "--release", str(self.root)] + g6, 2),   # not a release
                           (base + g6 + ["--plan", str(self.root / "nowhere")], 2)):
            with self.subTest(args=args):
                p = subprocess.run([str(self.root / "bin" / "validate")] + args, capture_output=True, text=True,
                                   env=dict(os.environ, CALLS=str(self.calls)))
                self.assertEqual(p.returncode, code, p.stderr)
        self.assertEqual(json.loads(report.read_text())["gates"][2], {"gate": "G6", "status": "notRun"})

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
                for arg in ("--draft", "--target " + TAG_COMMIT, "--latest=false"):
                    self.assertIn(arg, calls[create])
                uploads = [c for c in calls if c.startswith(f"gh release upload {prefix}-{TAG} ")]
                self.assertTrue(all(self.index_of(calls, u) > create for u in uploads))
                names = [Path(u.split()[4]).name for u in uploads]
                self.assertEqual(names, [self.stem(name) + ".oxv.zst", "gates.json", "validation.json",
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
                ledger = self.state / "ledger" / self.id8(name)
                expected = ["ledger-v30.keys", "ledger-v30.manifest.json", "pairs-v30.bin", "published.json", "base-state.json", "transaction.json"]
                if name == WINDOWS:
                    expected += ["occurrences-v30.bin", "release", "backup-manifest.json"]   # and the base the next delta installs after
                    self.assertEqual((ledger / "occurrences-v30.bin").read_text(), "windowed occurrence metadata\n")
                    self.assertEqual(sorted(f.name for f in (ledger / "release").iterdir()), ["release.json", "segment.oxv"])
                self.assertEqual(sorted(f.name for f in ledger.iterdir()), sorted(expected))
                published = json.loads((ledger / "published.json").read_text())
                self.assertEqual(published["published"], release)
                self.assertEqual(published["manifest"], self.stem(name) + ".manifest.json")
                codec, threshold = ("rot192-i8i4", "0.99") if name == WINDOWS else ("i8-sym-vec", "")
                self.assertEqual((published["kind"], published["from"], published["to"], published["base_tag"],
                                  published["deltas_since_base"], published["family"], published["codec"], published["alias_threshold"]),
                                 ("base", None, 30, release, 0, name, codec, threshold))
        # Chunk data and the rotation are uploaded before the backup commit manifest.
        backup=self.assert_chunked_backup()
        uploads=[(i,c) for i,c in enumerate(calls) if c.startswith(f"gh release upload vectors-ledger-{TAG} ")]
        self.assertLess(edits[-1],uploads[0][0])
        self.assertIn(backup.name,uploads[-1][1])
        self.assertTrue(any(".rotation-" in c for _,c in uploads))
        self.assertTrue(all("--clobber" not in c for _,c in uploads))
        self.assertEqual(sorted(p.name for p in (self.state/"ledger").iterdir()),
                         sorted([self.id8(n) for n,_ in FAMILIES]+["rotations"]))
        self.assertTrue((self.state/"work"/TAG/"checkpoints").exists())

    def test_a_publish_is_a_prerelease_unless_the_variable_says_false(self):
        for value, flag in ((None, "--prerelease=true"), ("", "--prerelease=true"), ("true", "--prerelease=true"),
                            ("false", "--prerelease=false")):
            self.reset_execution(ledger=True)
            (self.root / "uploaded.tsv").unlink(missing_ok=True)
            shutil.rmtree(self.state / "ledger", ignore_errors=True)
            env = {} if value is None else {"LIBRARY_VECTORS_PRERELEASE": value}
            p, calls = self.run_driver(mode="base", TO_EMBED=0, **env)
            self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
            self.assertIn(" " + flag + " ", calls[self.index_of(calls, "gh release create")], value)

    def test_a_mistyped_prerelease_value_stops_before_anything_runs(self):
        p, calls = self.run_driver(mode="base", LIBRARY_VECTORS_PRERELEASE="yes")
        self.assertEqual(p.returncode, 64)
        self.assertIn("LIBRARY_VECTORS_PRERELEASE is true or false", p.stdout)
        self.assertEqual(calls, [])

    def test_a_draft_that_does_not_hold_the_files_built_is_never_published(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=0, SHORT_UPLOAD="gates.json")
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("final release digest mismatch", p.stdout + p.stderr)
        self.assertFalse([c for c in calls if "release edit" in c])
        self.assertFalse((self.state / "ledger").exists())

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
        self.assertFalse((self.state / "ledger").exists())

    def test_an_existing_vectors_release_is_never_rebuilt_in_place(self):
        for existing in ("1", "vectors-" + TAG, "vectors-windows-" + TAG):
            with self.subTest(existing=existing):
                self.calls.unlink(missing_ok=True)
                p, calls = self.run_driver(mode="base", EXISTING=existing)
                self.assertNotEqual(p.returncode, 0)
                self.assertIn("published base lacks its required manifest or gate reports", p.stdout+p.stderr)
                self.assertFalse([c for c in calls if input_download(c)])

    def test_a_handoff_an_earlier_run_left_partial_is_replaced_and_nothing_is_downloaded(self):
        inputs = self.root / "producer"
        (inputs / "index").mkdir(parents=True)
        (inputs / "index" / "meta.json").write_bytes(b'{"segments": []}')
        (inputs / "seforim.db").write_bytes(self.db_bytes)
        handoff = [sys.executable, str(HERE / "input_handoff.py")]
        common = ["--cache", str(self.state / "input-cache"), "--tag", TAG, "--provenance", str(self.provenance)]
        env = dict(os.environ, VECTORS_CAPACITY_RESERVE_GIB="0")
        subprocess.run([*handoff, "publish", *common, "--index", str(inputs / "index"), "--db", str(inputs / "seforim.db")],
                       check=True, capture_output=True, env=env)
        work = self.state / "work" / TAG

        def killed_restore():
            # SIGTERM while the first file is copied, as a cancelled run's descendants get it
            stub = self.root / "killed"
            stub.mkdir()
            (stub / "cp").write_text('#!/usr/bin/env bash\nprintf half > "${!#}"\nkill -TERM "$PPID"\n')
            (stub / "cp").chmod(0o755)
            p = subprocess.run([*handoff, "restore", *common, "--out", str(work / "handoff")], capture_output=True,
                               env=dict(env, PATH=str(stub) + os.pathsep + os.environ["PATH"]))
            self.assertEqual(p.returncode, -signal.SIGTERM, p.stderr)
            self.assertEqual((work / "handoff" / "index" / "index" / "meta.json").read_bytes(), b"half")

        def crash_between_the_moves():
            subprocess.run([*handoff, "restore", *common, "--out", str(work / "handoff")], check=True, env=env)
            (work / "handoff" / "index").rename(work / "index")

        for leave in (killed_restore, crash_between_the_moves):
            with self.subTest(leave.__name__):
                self.reset_execution()
                leave()
                p, calls = self.run_driver(TO_EMBED=0, args=("--family", LEGACY))
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                self.assertNotIn("handoff destination already exists", p.stderr)
                self.assertEqual([c for c in calls if ".part-" in c or "seforim-schema6.db.zst" in c], [])
                self.assertEqual((work / "seforim.db").read_bytes(), self.db_bytes)
                self.assertEqual((work / "index" / "index" / "meta.json").read_bytes(), b'{"segments": []}')
                self.assertFalse((work / "handoff").exists())

    def test_a_damaged_index_part_is_refused(self):
        part = self.root / "assets" / TAG / "otzaria-library-index.tar.zst.part-001"
        part.write_bytes(part.read_bytes() + b"x")
        p, calls = self.run_driver()
        self.assertNotEqual(p.returncode, 0)
        self.assertFalse([c for c in calls if c.startswith("export ") and "--identity-only" not in c])

    def assert_refused_before_the_parts(self, p, calls, needle="provenance"):
        self.assertNotEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn(needle, p.stdout)
        self.assertFalse([c for c in calls if ".part-" in c and ("release download" in c or c.startswith("curl "))])   # nothing large is fetched
        self.assertFalse([c for c in calls if (c.startswith("export ") and "--identity-only" not in c) or "release create" in c or "release edit" in c])
        self.assertFalse((self.state / "ledger").exists())

    def test_an_index_whose_provenance_is_not_this_releases_is_refused_before_its_parts_download(self):
        audit = json.dumps({"schemaVersion": 1, "libraryReleaseTag": "v29-20260801000000", "indexArchive": "unrelated.tar.zst",
                            "indexArchiveSha256": "0" * 64, "seforimDbZstSha256": "f" * 64, "searchEngineVersion": "0.8.7"})
        prov = "the index provenance"
        cases = (({"libraryReleaseTag": "v29-20260927072953"}, {}, "another release"), ({"libraryReleaseTag": None}, {}, prov),
                 ({"indexArchiveSha256": "0" * 64}, {}, prov), ({"indexArchiveSha256": None}, {}, prov),
                 ({"indexArchive": "unrelated.tar.zst"}, {}, prov), ({"indexArchive": None}, {}, prov),
                 ({"seforimDbZstSha256": "f" * 64}, {}, "another database"), ({"seforimDbZstSha256": None}, {}, prov),
                 ({"schemaVersion": 2}, {}, prov), ({"schemaVersion": None}, {}, prov),
                 (audit, {}, prov), ("not json", {}, prov), ("", {}, prov),
                 # absent on both sides is no match
                 ({"indexArchiveSha256": None}, {"sha256": None}, "the index manifest"),
                 ({"indexArchive": None}, {"archive": None}, "the index manifest"),
                 ({}, {"archive": "otzaria-library-index.tar.gz"}, "the index manifest"))
        manifest = json.loads(self.manifest.read_text())
        for changes, man, needle in cases:
            with self.subTest(provenance=changes, manifest=man):
                self.calls.unlink(missing_ok=True)
                (self.root / "uploaded.tsv").unlink(missing_ok=True)
                shutil.rmtree(self.state / "ledger", ignore_errors=True)
                if isinstance(changes, str):
                    self.provenance.write_text(changes)
                else:
                    self.write_provenance(**changes)
                self.manifest.write_text(json.dumps({k: v for k, v in {**manifest, **man}.items() if v is not None}))
                p, calls = self.run_driver(mode="base", TO_EMBED=0)
                self.assert_refused_before_the_parts(p, calls, needle)

    def test_a_rerun_from_other_code_keeps_the_inputs_and_their_catalog(self):
        args = ("--family", LEGACY)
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
            self.assertTrue([c for c in calls if c.startswith("export ") and "--model" in c and " --out " in c], "the plan was not made again")
            return ([c for c in calls if ".part-" in c or "seforim-schema6.db.zst" in c],
                    [c for c in calls if "--source-catalog-out" in c])

        def edit(name):
            path = driver.parent / name
            return lambda: path.write_text(path.read_text() + "\n# another commit\n")

        self.assertEqual(rerun(edit("embed_worker.py")), ([], []))
        downloads, catalogs = rerun(edit("artifact_io.py"))
        self.assertEqual((len(downloads), len(catalogs)), (3, 1), downloads)
        downloads, _ = rerun(lambda: (edit("embed_worker.py")(), database.write_bytes(b"damaged")))
        self.assertEqual(len(downloads), 3, downloads)

    def test_an_index_published_whole_is_built_without_a_manifest(self):
        assets = self.root / "assets" / TAG
        parts = sorted(assets.glob("otzaria-library-index.tar.zst.part-*"))
        (assets / "otzaria-library-index.tar.zst").write_bytes(b"".join(p.read_bytes() for p in parts))
        for path in (*parts, self.manifest):
            path.unlink()
        p, calls = self.run_driver(TO_EMBED=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertTrue([c for c in calls if "--pattern otzaria-library-index.tar.zst " in c+" "])
        self.assertFalse([c for c in calls if "otzaria-library-index.tar.zst.manifest.json" in c])
        self.assert_the_planner_and_the_validator_read_the_database(calls)
        (assets / "otzaria-library-index.tar.zst").write_bytes(b"not the archive")
        self.reset_execution()
        p, calls = self.run_driver(TO_EMBED=0)
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("artifact I/O", p.stdout + p.stderr)

    def assert_the_planner_and_the_validator_read_the_database(self, calls):
        db = self.state / "work" / TAG / "seforim.db"
        self.assertEqual(db.read_bytes(), self.db_bytes)   # the stub zstd passes it through
        self.assertTrue([c for c in calls if c.startswith("zstd -dc --long=31 --memory=2048MB")])
        for tool in ("export --index", "validate --index"):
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
        self.assertFalse(any("cli warehouse-add" in c or "export --index" in c for c in calls))
        self.reset_execution()
        models = {name: {"familyId": "otzaria/Other", "chunkingIdentity": "1"} for name in (LEGACY, WINDOWS)}
        self.write_provenance(channel="released", semanticModels=models, lineTextVersion=4)
        p, calls = self.run_driver()
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("would not install in the released application", p.stdout)
        self.assertFalse(any("export --index" in c for c in calls))

    def test_an_index_whose_provenance_is_this_releases_is_built_with_the_database_held_to_that_digest(self):
        p, calls = self.run_driver(TO_EMBED=0)   # a dry run keeps its work directory
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("0.8.7 engine", p.stdout)
        self.assertTrue(self.index_of(calls, "gh api repos/o/r/releases/tags/" + TAG)
                        < self.index_of(calls, "--pattern otzaria-library-index.tar.zst.part-000"))
        db = next(i for i, c in enumerate(calls) if "--pattern seforim-schema6.db.zst " in c+" ")
        self.assertLess(self.index_of(calls, "--pattern otzaria-library-index.tar.zst.part-001"), db)
        self.assertLess(db, self.index_of(calls, "--library-version "))
        self.assert_the_planner_and_the_validator_read_the_database(calls)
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
                 # refused on the manifest alone, before any part (the index's or the DB's) downloads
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
                shutil.rmtree(self.state / "ledger", ignore_errors=True)
                (assets / "seforim-schema6.db.zst.manifest.json").write_text(
                    json.dumps({k: v for k, v in manifest.items() if v is not None}))
                p, calls = self.run_driver(TO_EMBED=0)
                self.assertTrue([c for c in calls if "--pattern seforim-schema6.db.zst.manifest.json" in c])
                if needle is None:
                    self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                    for name in chunks:
                        self.assertTrue([c for c in calls if "--pattern " + name + " " in c+" "])
                    self.assert_the_planner_and_the_validator_read_the_database(calls)
                elif when == "before":
                    self.assert_refused_before_the_parts(p, calls, needle)
                else:
                    self.assertNotEqual(p.returncode, 0, p.stdout + p.stderr)
                    self.assertIn(needle, p.stdout+p.stderr)
                    self.assertFalse([c for c in calls if c.startswith("export ") or c.startswith("validate ")])
                    self.assertFalse((self.state / "work" / TAG / "seforim.db").exists())

    def test_the_database_the_release_build_kept_on_this_machine_is_not_downloaded(self):
        kept = self.root / "input-cache" / (self.db_sha + ".blob")
        kept.parent.mkdir()
        kept.write_bytes(self.db_bytes)
        p, calls = self.run_driver(TO_EMBED=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertFalse([c for c in calls if "--pattern seforim-schema6.db.zst " in c + " "])
        self.assert_the_planner_and_the_validator_read_the_database(calls)
        self.assertTrue(kept.exists())
        # a damaged copy is never used
        self.reset_execution(ledger=True)
        kept.chmod(0o644)
        kept.write_bytes(b"damaged")
        p, calls = self.run_driver(TO_EMBED=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertTrue([c for c in calls if "--pattern seforim-schema6.db.zst " in c + " "])
        self.assert_the_planner_and_the_validator_read_the_database(calls)

    def test_a_database_that_does_not_expand_is_refused_before_the_plan(self):
        p, calls = self.run_driver(TO_EMBED=0, ZSTD_FAIL=1)
        self.assertNotEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("could not expand seforim-schema6.db.zst", p.stdout+p.stderr)
        self.assertTrue(any("--pattern seforim-schema6.db.zst " in c+" " for c in calls))
        self.assertFalse([c for c in calls if c.startswith("export ") and "--identity-only" not in c])

    def test_a_release_that_states_no_digest_of_its_database_is_refused(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=0, NO_DIGEST=1)
        self.assert_refused_before_the_parts(p, calls, "no sha256")
        (self.root / "assets" / TAG / "seforim-schema6.db.zst").unlink()
        self.calls.unlink()
        p, calls = self.run_driver(mode="base", TO_EMBED=0)
        self.assert_refused_before_the_parts(p, calls, "no full DB")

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
                    self.assertTrue((odd / "ledger" / self.id8(name) / "published.json").exists())
        work = self.root / "work with spaces & 'quotes' |pipes|"
        p, calls = self.run_driver(TO_EMBED=5, args=("--work", str(work)))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertTrue((work / "index" / "index" / "meta.json").exists())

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
                self.assertEqual(files, [[str(work / name / "files" / (self.stem(name) + ".oxv.zst"))] for name, _ in FAMILIES])
                self.assertTrue(all(Path(f[0]).is_file() for f in files))

    def test_work_overlapping_state_or_persistent_paths_is_refused_without_changes(self):
        alias = self.root / "state-alias"
        alias.symlink_to(self.state, target_is_directory=True)
        for persistent in ("ledger", "ledger.next", "ledger.prev", "model-cache"):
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
        works += [self.state / name for name in ("ledger", "ledger.next", "ledger.prev")]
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
        self.assertTrue((work / LEGACY / "files" / (self.stem(LEGACY) + ".oxv.zst")).is_file())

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

    def test_an_index_manifest_that_names_no_part_of_its_archive_is_refused(self):
        manifest = json.loads(self.manifest.read_text())
        part = manifest["parts"][0]
        for parts, needle in (([dict(part, name="../otzaria-library-index.tar.zst.part-000")], "unexpected part"),
                              ([dict(part, name="otzaria-library-index.tar.zst.part-000 x")], "unexpected part"),
                              ([dict(part, name="seforim-schema6.db.zst")], "unexpected part"),
                              ([], "lists no parts")):
            with self.subTest(parts=parts):
                self.calls.unlink(missing_ok=True)
                self.manifest.write_text(json.dumps(dict(manifest, parts=parts)))
                p, calls = self.run_driver()
                self.assert_refused_before_the_parts(p, calls, needle)
                self.assertFalse([c for c in calls if "release download" in c and "seforim-schema6.db.zst" in c])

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
                                         ("the audit's v29 provenance", {"libraryReleaseTag": "v29-20260801000000"}, {}, "another release"),
                                         ("no digest", {}, {"NO_DIGEST": 1}, "no sha256"),
                                         ("the release API fails", {}, {"CURL_FAIL": "api"}, "could not read the release"),
                                         ("no published_at", {}, {"NO_PUBLISHED_AT": 1}, "could not read when")):
            with self.subTest(label):
                self.write_provenance(**prov)
                p, calls = run(**env)
                if needle:
                    self.assert_refused_before_the_parts(p, calls, needle)
                    self.assertFalse([c for c in calls if c.endswith(download + "seforim-schema6.db.zst")])
                    continue
                self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
                self.assertTrue([c for c in calls if c.startswith(api)])
                self.assertTrue([c for c in calls if c.endswith(download + "otzaria-library-index.tar.zst.part-001")])
                self.assertTrue([c for c in calls if c.endswith(download + "seforim-schema6.db.zst")])
                self.assertIn("--created-at 2026-09-30T21:38:29Z", calls[self.index_of(calls, "--library-version ")])
                self.assert_the_planner_and_the_validator_read_the_database(calls)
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
            self.assert_the_planner_and_the_validator_read_the_database(calls)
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
        plan = calls[self.index_of(calls, "--library-version ")]
        for arg in ("--library-version 30", "--release-tag " + TAG, "--model ", "--passage-quantization fp32",
                    "--warehouse ", "--created-at 2026-09-30T21:38:29Z", "--out "):
            self.assertIn(arg, plan)
        self.assertNotIn("--chunking", plan)   # the recipe comes from the model
        # one planner for every family, each with its own model, into its own work directory
        exports = [c for c in calls if c.startswith("export --index") and " --out " in c]
        work = self.state / "work" / TAG
        self.assertEqual(len(exports), len(FAMILIES))
        for (name, _), c in zip(FAMILIES, exports):
            self.assertIn(f"--model {self.model(name)} ", c)
            self.assertIn(f"--out {work / name / 'plan'}", c)

    def test_every_family_is_built_in_order_and_the_first_is_published_before_the_next_runs(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        # the index and the DB are fetched once, and the warehouse verified once, for every family
        self.assertEqual(len([c for c in calls if "--pattern otzaria-library-index.tar.zst.part-000 " in c+" "]), 1)
        self.assertEqual(len([c for c in calls if "--pattern seforim-schema6.db.zst " in c+" "]), 1)
        self.assertEqual(len([c for c in calls if "warehouse-verify" in c]), 1)
        published = self.index_of(calls, f"gh release edit vectors-{TAG} ")
        self.assertLess(published,next(i for i,c in enumerate(calls) if c.startswith("export ") and " --out " in c and f"--model {self.model(WINDOWS)} " in c))
        self.assertLess(published, self.index_of(calls, f"gh release create vectors-windows-{TAG} "))
        self.assertNotEqual(self.id8(LEGACY), self.id8(WINDOWS))   # their assets are told apart by the identity
        notes = [c for c in calls if c.startswith("gh release create") and "vectors-ledger-" not in c]
        self.assertEqual([c.split()[3] for c in notes], [prefix + "-" + TAG for _, prefix in FAMILIES])

    def test_the_first_familys_notes_are_as_before_and_a_later_ones_name_it(self):
        p, _ = self.run_driver(mode="base", TO_EMBED=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        legacy = (self.root / f"uploaded.tsv.notes.vectors-{TAG}").read_text().splitlines()
        self.assertEqual(legacy[0], f"Semantic vectors for library release {TAG} (base).")
        self.assertEqual([l.split(":")[0] for l in legacy[1:] if l and not l.startswith("<!--")], ["Manifest", "Gates"])
        windows = (self.root / f"uploaded.tsv.notes.vectors-windows-{TAG}").read_text()
        self.assertIn(f"Family: `{WINDOWS}`, chunking identity `{CHUNKING_IDENTITY[WINDOWS]}`.", windows)
        self.assertIn("Standalone source text: 8700 / 10000 normalized standalone characters", windows)
        self.assertIn("1300 outside, 2 partially windowed standalone lines, 0 standalone lines with no window", windows)
        self.assertIn("3 context-borrowing lines excluded", windows)
        self.assertIn("does not certify complete source text coverage or semantic recall", windows)

    def test_each_family_retains_verified_work_for_recovery_before_the_next_starts(self):
        for mode in ("base", "dry-run"):
            with self.subTest(mode=mode):
                self.reset_execution(ledger=True)
                p,calls=self.run_driver(mode=mode,TO_EMBED=5)
                self.assertEqual(p.returncode,0,p.stdout+p.stderr)
                works=[c.split()[1:] for c in calls if c.startswith("export-work")]
                self.assertEqual(len(works),len(FAMILIES))
                self.assertEqual((LEGACY in works[0],WINDOWS in works[0]),(True,False))
                self.assertIn(LEGACY,works[1])
                self.assertEqual(len([c for c in calls if c.startswith("cli warehouse-add")]),len(FAMILIES))
                for name,_ in FAMILIES:
                    fw=self.state/"work"/TAG/name
                    for required in ("plan/plan-manifest.json","release/validation.json","shards","files","warehouse-import.json","validation-all.json"):
                        self.assertTrue((fw/required).exists(),required)
                self.assertTrue((self.state/"work"/TAG/"checkpoints").is_dir())

    def test_each_family_needs_the_free_space_when_it_starts(self):
        # a df that answers DF_FREE_KB's values in turn: the preflight's, then each family's
        df = self.root / "df-stub"
        df.mkdir()
        (df / "df").write_text(STUB_DF)
        (df / "df").chmod(0o755)
        path = os.pathsep.join([str(df), str(self.root / "net"), os.environ["PATH"]])
        p, calls = self.run_driver(mode="base", TO_EMBED=0, PATH=path, VECTORS_CAPACITY_RESERVE_GIB=1,
                                   DF_COUNT=self.root / "df-count", DF_FREE_KB="2000000 2000000 2000000 2000000 10")
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertIn("::error::only 0.0 GiB free on", p.stdout)
        self.assertIn(f"family {WINDOWS} needs 0.0 GiB plus the 1.0 GiB reserve", p.stdout)
        self.assertIn(f"vectors-{TAG} stay published", p.stdout)
        self.assertTrue([c for c in calls if c.startswith(f"gh release edit vectors-{TAG} ")])
        self.assertFalse([c for c in calls if f"--model {self.model(WINDOWS)}" in c and "--identity-only" not in c])

    def test_a_later_family_that_fails_leaves_the_first_published(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=0, VALIDATE_FAILS_FOR=WINDOWS)
        self.assertEqual(p.returncode, 2, p.stdout + p.stderr)
        self.assertIn(f"the family {WINDOWS} failed; vectors-{TAG} stay published — retry it alone with --family {WINDOWS}", p.stdout)
        self.assertTrue([c for c in calls if c.startswith(f"gh release edit vectors-{TAG} ")])
        self.assertFalse([c for c in calls if f"vectors-windows-{TAG}" in c and ("release create" in c or "release edit" in c)])
        self.assertEqual([p.name for p in (self.state / "ledger").iterdir()], [self.id8(LEGACY)])
        self.assertTrue((self.state / "work" / TAG / "seforim.db").exists())   # the work directory stays, as after any failure

    def test_a_first_family_that_fails_stops_before_the_next(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=0, VALIDATE_FAILS_FOR=LEGACY)
        self.assertEqual(p.returncode, 2, p.stdout + p.stderr)
        self.assertNotIn("stay published", p.stdout)
        self.assertFalse([c for c in calls if c.startswith("gh release create") or (f"--model {self.model(WINDOWS)}" in c and "--identity-only" not in c)])

    def test_one_family_is_built_alone_when_named(self):
        p, calls = self.run_driver(mode="base", TO_EMBED=0, EXISTING="vectors-" + TAG, args=("--family", WINDOWS))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual([c.split()[3] for c in calls if c.startswith("gh release create")],
                         [f"vectors-windows-{TAG}", f"vectors-ledger-{TAG}"])
        self.assertFalse([c for c in calls if f"--model {self.model(LEGACY)}" in c])
        self.assertFalse([c for c in calls if c.startswith(f"gh release view vectors-{TAG} ")])
        self.calls.unlink()
        p, calls = self.run_driver(TO_EMBED=0, args=("--family", "all"))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertEqual(len([c for c in calls if c.startswith("export --index") and " --out " in c]), len(FIXTURE_FAMILIES))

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

    def identity_sha(self, name, text="stub"):
        """What the driver records of the stub plan's identity: sha256 of `jq -cS .identity`."""
        family = hashlib.sha256(self.model(name).read_bytes()).hexdigest()[:16]
        line = json.dumps({"family": family, "text": text}, sort_keys=True, separators=(",", ":")) + "\n"
        return hashlib.sha256(line.encode()).hexdigest()

    def assert_chunked_backup(self, name=WINDOWS):
        """Verify the actual uploaded manifest/chunk inventory against persisted ledger bytes."""
        root=self.root/"uploaded.tsv.d"/("vectors-ledger-"+TAG)
        path=root/("vectors-windows-"+self.id8(name)+".ledger-manifest.json")
        document=json.loads(path.read_text())
        self.assertEqual(document["format"],"otzaria-ledger-backup-v1")
        self.assertEqual(document["chain_depth"],0)
        self.assertEqual(document["retention_dependencies"],[])
        self.assertEqual({row["path"] for row in document["files"]},
            {"base-state.json","ledger-v30.keys","ledger-v30.manifest.json","pairs-v30.bin","occurrences-v30.bin"})
        ledger=self.state/"ledger"/self.id8(name)
        for row in document["files"]:
            content=b""
            for chunk in row["chunks"]:
                item=chunk["object"]
                raw=(self.root/"uploaded.tsv.d"/item["tag"]/item["name"]).read_bytes()
                self.assertEqual(hashlib.sha256(raw).hexdigest(),item["sha256"])
                self.assertEqual(len(raw),item["size"])
                self.assertEqual(hashlib.sha256(raw).hexdigest(),chunk["sha256"])
                content+=raw  # test zstd is an identity codec
            self.assertEqual(content,(ledger/row["path"]).read_bytes())
            self.assertEqual(hashlib.sha256(content).hexdigest(),row["sha256"])
        self.assertNotRegex(path.name,r"^otzaria-vectors-.*\.manifest\.json$")
        return path

    def write_chain(self, keep_release=True, chain=0, prefix="vectors-windows", ledgers="ledger", **changes):
        """The windows family's ledger as a publish of PREV persisted it, with a chain of a base and
        `chain` deltas a device applied before it; changes override published.json (None drops a
        field), or with `ledger_manifest` the ledger's manifest."""
        ledger = self.state / ledgers / self.id8(WINDOWS)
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
        manifest = {"library_version": 29, "passage_package": {"checksum": LEGACY_PIN["PASSAGE_PACKAGE_CHECKSUM"]}, "deltas_since_base": 0,
                    "codec": {"name": "rot192-i8i4", "params_sha256": "e" * 64}, "alias_threshold": 0.99}
        manifest.update(changes.pop("ledger_manifest", {}))
        (ledger / "ledger-v29.manifest.json").write_text(json.dumps(manifest))
        self.prev_segment = b"the v29 base segment"
        stem = f"otzaria-vectors-{self.id8(WINDOWS)}-v29-base"
        release = {"kind": "base", "identityDigest": self.id8(WINDOWS) + "0" * 8, "fromLibraryVersion": 0, "toLibraryVersion": 29,
                   "segment": {"sha256": hashlib.sha256(self.prev_segment).hexdigest(), "size": len(self.prev_segment)}}
        if keep_release:
            (ledger / "release").mkdir()
            (ledger / "release" / "segment.oxv").write_bytes(self.prev_segment)
            (ledger / "release" / "release.json").write_text(json.dumps(release))
        # the published base, as a device downloads it (the stub zstd passes data through)
        published_manifest = json.dumps({**release, "files": [{"file": stem + ".oxv.zst", "sha256": hashlib.sha256(self.prev_segment).hexdigest()}]}).encode()
        assets = self.root / "assets" / f"{prefix}-{self.PREV}"
        assets.mkdir(parents=True, exist_ok=True)
        (assets / (stem + ".manifest.json")).write_bytes(published_manifest)
        (assets / (stem + ".oxv.zst")).write_bytes(self.prev_segment)
        published = {"published": f"{prefix}-{self.PREV}", "library_release_tag": self.PREV,
                     "manifest": stem + ".manifest.json", "manifest_sha256": hashlib.sha256(published_manifest).hexdigest(),
                     "family": WINDOWS, "to": 29, "base_tag": f"{prefix}-{self.PREV}", "codec": "rot192-i8i4",
                     "alias_threshold": "0.99", "epoch_sha256": "e" * 64,
                     "passage_package": LEGACY_PIN["PASSAGE_PACKAGE_CHECKSUM"], "plan_identity_sha256": self.identity_sha(WINDOWS),
                     "kind": "base", "from": None, "deltas_since_base": 0}
        for key, value in changes.items():
            if value is None:
                published.pop(key)
            else:
                published[key] = value
        (ledger / "published.json").write_text(json.dumps(published))
        return ledger

    def write_keyed_chain(self, **changes):
        """The chain of the family's keyed layout: its own releases and its own ledger."""
        return self.write_chain(prefix=KEYED, ledgers="ledger-keyed", **changes)

    def run_keyed_auto(self, **env):
        return self.run_auto(LIBRARY_VECTORS_KEYED="true", PUBLISHED_TAGS=f"{KEYED}-{self.PREV}",
                             args=("--family", WINDOWS), **env)

    def run_auto(self, **env):
        env.setdefault("PUBLISHED_TAGS", f"vectors-{self.PREV} vectors-windows-{self.PREV} vectors-windows-delta-{self.PREV} vectors-ledger-{self.PREV}")
        return self.run_driver(mode="auto", TO_EMBED=0, **env)

    def assert_a_base_alone(self, p, calls, why):
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        notices = [l for l in p.stdout.splitlines()
                   if l.startswith(f"::warning::vectors-windows-{TAG} is published as a base alone, with no delta: ")]
        self.assertEqual(len(notices), 1, p.stdout)
        self.assertIn(why, notices[0])
        self.assertFalse([c for c in calls if "assemble --kind delta" in c or "--keep-epoch" in c])
        self.assertFalse([c for c in calls if f"vectors-windows-delta-{TAG}" in c and c.startswith(("gh release create", "gh release upload", "gh release edit"))])
        self.assertTrue([c for c in calls if c.startswith(f"gh release edit vectors-windows-{TAG} ")])
        published = json.loads((self.state / "ledger" / self.id8(WINDOWS) / "published.json").read_text())
        self.assertEqual((published["kind"], published["published"], published["to"]), ("base", f"vectors-windows-{TAG}", 30))

    def test_auto_publishes_the_windows_familys_base_and_a_delta_from_its_last_release(self):
        ledger = self.write_chain()
        p, calls = self.run_auto()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        fw, id8 = self.state / "work" / TAG / WINDOWS, self.id8(WINDOWS)
        # the first family is a base alone, exactly as in mode base
        legacy = [c for c in calls if f"/{LEGACY}/" in c and (c.startswith("export") or c.startswith("cli assemble"))]
        self.assertFalse([c for c in legacy if "--previous" in c or "--keep-epoch" in c or "--kind delta" in c])
        self.assertTrue([c for c in calls if f"/{LEGACY}/" in c and c.startswith("cli assemble --kind base")])
        # the windows family: planned against its ledger, a delta and a base in the chain's epoch, both gated with it
        frozen = fw / "previous-ledger"
        prev = f"--previous {frozen} --previous-version 29"
        self.assertIn(f"--previous-ledger {frozen} ", next(c for c in calls if c.startswith("export ") and " --out " in c and f"--model {self.model(WINDOWS)} " in c))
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
        # validated alone, and the delta installed after the base it extends
        validations = [c for c in calls if c.startswith("validate --index") and f"/{WINDOWS}/" in c]
        self.assertEqual(len(validations), 2)
        self.assertIn(f"--release {fw / 'release'} --seforim-db", validations[0])
        self.assertIn(f"--release {frozen / 'release'} --release {fw / 'delta'} --seforim-db", validations[1])
        self.assertIn(f"--report {fw / 'delta' / 'validation.json'}", validations[1])
        # published after the base, as a prerelease of its own, through a draft
        stem = f"otzaria-vectors-{id8}-v29-v30"
        dtag = f"vectors-windows-delta-{TAG}"
        create = self.index_of(calls, f"gh release create {dtag} ")
        self.assertLess(self.index_of(calls, f"gh release edit vectors-windows-{TAG} "), create)
        for arg in ("--draft", "--target " + TAG_COMMIT, "--prerelease=true", "--latest=false"):
            self.assertIn(arg, calls[create])
        self.assertIn(f"--title Library vectors delta {TAG} --notes-file", calls[create])
        # the ledger is persisted and backed up before the delta is published
        self.assertLess(self.index_of(calls, f"gh release upload vectors-ledger-{TAG} "), create)
        uploads = [Path(c.split()[4]).name for c in calls if c.startswith(f"gh release upload {dtag} ")]
        self.assertEqual(uploads, [stem + ".oxv.zst", "gates.json", "validation.json", stem + ".manifest.json"])
        self.assertIn(f"gh release edit {dtag} --repo o/r --draft=false --latest=false", calls)
        manifest = self.root / "uploaded.tsv.d" / dtag / (stem + ".manifest.json")
        notes = (self.root / f"uploaded.tsv.notes.{dtag}").read_text()
        self.assertIn(f"Manifest: `{stem}.manifest.json`, SHA-256 `{hashlib.sha256(manifest.read_bytes()).hexdigest()}`", notes)
        self.assertIn(f"a delta from v29, on the vectors of vectors-windows-{self.PREV}", notes)
        # the base keeps its notes and names; the first family publishes no delta
        self.assertEqual([Path(c.split()[4]).name for c in calls if c.startswith(f"gh release upload vectors-windows-{TAG} ")][-1],
                         self.stem(WINDOWS) + ".manifest.json")
        self.assertFalse([c for c in calls if f"vectors-delta-{TAG}" in c])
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
        self.assert_chunked_backup()
        self.assertIn("--prerelease=true", calls[self.index_of(calls, f"gh release create vectors-ledger-{TAG} ")])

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
            ({}, {"PLAN_IDENTITY": "another recipe"}, "the identity preflight requires a new epoch"),
        )
        for changes, env, why in cases:
            with self.subTest(why=why):
                shutil.rmtree(self.state / "ledger", ignore_errors=True)
                shutil.rmtree(self.root / "assets" / f"vectors-windows-{self.PREV}", ignore_errors=True)
                self.reset_execution(ledger=True)
                (self.root / "uploaded.tsv").unlink(missing_ok=True)
                self.write_chain(**changes)
                p, calls = self.run_auto(**env)
                if "identity" in why and "records" not in why:
                    plans = [c for c in calls if f"--model {self.model(WINDOWS)} " in c and c.startswith("export") and " --out " in c]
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
        plans = [c for c in calls if c.startswith("export") and " --out " in c and f"--model {self.model(WINDOWS)} " in c]
        self.assertEqual(len(plans), 1)   # not planned again
        fw = self.state / "work" / TAG / WINDOWS
        base = calls[self.index_of(calls, f"cli assemble --kind base --verify --plan {fw / 'plan'}")]
        self.assertIn(f"--keep-epoch --previous {fw / 'previous-ledger'} --previous-version 29 --alias-threshold 0.99 --out", base)
        self.assertFalse([c for c in calls if "fit-rotation" in c or f"vectors-windows-delta-{TAG}" in c and c.startswith(("gh release create", "gh release upload", "gh release edit"))])
        self.assertEqual(len([c for c in calls if c.startswith("validate --index") and f"/{WINDOWS}/" in c]), 1)
        published = json.loads((ledger / "published.json").read_text())
        self.assertEqual((published["kind"], published["epoch_sha256"], published["published"]), ("base", "e" * 64, f"vectors-windows-{TAG}"))

    def test_a_new_rot192_epoch_fits_its_rotation_once_keeps_it_and_backs_it_up(self):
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
        legacy = calls[self.index_of(calls, f"cli assemble --kind base --verify --plan {self.state / 'work' / TAG / LEGACY / 'plan'}")]
        self.assertFalse([a for a in ("--codec", "--rotation", "--alias-threshold", "--keep-epoch") if a in legacy])
        self.assertEqual(len([c for c in calls if "fit-rotation" in c]), 1)
        epoch = hashlib.sha256(kept.read_bytes()).hexdigest()
        self.assertEqual(json.loads((self.state / "ledger" / self.id8(WINDOWS) / "published.json").read_text())["epoch_sha256"], epoch)
        self.assertEqual(json.loads((self.state / "ledger" / self.id8(LEGACY) / "published.json").read_text())["epoch_sha256"], "stub-i8-sym-vec")
        # a later new epoch takes the one kept here, and fits none
        shutil.rmtree(self.state / "ledger" / self.id8(WINDOWS))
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
        p,calls=self.run_driver(mode="base",TO_EMBED=0,args=args,VALIDATE_FAILS_FOR=WINDOWS)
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
                             or (c.startswith("export ") and " --out " in c) for c in calls))
        self.assertEqual(kept.read_bytes(),before[0])
        self.assertTrue(any(c.startswith("gh release edit vectors-windows-"+TAG+" ") for c in calls))

    def driver_with_rotation(self, pinned, copy_name="scripts"):
        """A copy of the driver whose pins.env pins rotation/<windows>.bin at `pinned` ("" pins none)."""
        copy = self.root / copy_name
        shutil.copytree(HERE, copy / "vectors")
        for name in ("db_asset_names.sh", "input_cache.py"):
            shutil.copy(SCRIPTS / name, copy / name)
        (copy / "vectors" / "rotation").mkdir(exist_ok=True)
        (copy / "vectors" / "rotation" / f"{WINDOWS}.bin").write_bytes(b"the committed rotation")
        pins = copy / "vectors" / "pins.env"
        rotations = f'ROTATIONS="{WINDOWS}={pinned}"' if pinned else 'ROTATIONS=""'
        pins.write_text(re.sub(r"^ROTATIONS=.*$", rotations, pins.read_text(), count=1, flags=re.M))
        with pins.open("a") as out:
            out.write("\n" + "\n".join(f"{key}={value}" for key, value in LEGACY_PIN.items()) + "\n")
            out.write('\nFAMILY_CONFIGS="config/models/meivin-round2-onnx:vectors '
                      'config/models/meivin-round2-windows-onnx:vectors-windows:rot192-i8i4:0.99 $FAMILY_CONFIGS"\n'
                      'OPT_IN_FAMILY_CONFIGS="$OPT_IN_FAMILY_CONFIGS '
                      'config/models/meivin-qa491-complete-notes-onnx:vectors-qa491-complete-notes:i8-sym-vec"\n'
                      'FAMILY_MODEL_PROFILES="$FAMILY_MODEL_PROFILES meivin-qa491-complete-notes-onnx:qa491"\n'
                      'DELTA_PREFIXES="$DELTA_PREFIXES vectors-windows"\n'
                      f'KEYED_RELEASE_PREFIXES="$KEYED_RELEASE_PREFIXES {WINDOWS}={KEYED}"\n'
                      'G6_FLOORS="$G6_FLOORS meivin-round2-windows-onnx=0.97,0.97 '
                      'meivin-qa491-complete-notes-onnx=0.98,0.99"\n'
                      'G6_QUERIES="$G6_QUERIES meivin-round2-windows-onnx=2000"\n')
        return copy / "vectors" / DRIVER.name

    def unpinned_driver(self):
        """The driver with no rotation pinned, so a new rot192-i8i4 epoch fits one, as the tests expect."""
        driver = self.root / "unpinned" / "vectors" / DRIVER.name
        return driver if driver.exists() else self.driver_with_rotation("", "unpinned")

    def test_the_committed_pins_start_a_new_windows_base_in_the_committed_rotation(self):
        name = "meivin-qa491-windows-onnx"
        p, calls = self.run_driver(mode="base", TO_EMBED=0, driver=DRIVER, args=("--family", name))
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertFalse([c for c in calls if "fit-rotation" in c])
        self.assertIn(f"--rotation {HERE / 'rotation' / (name + '.bin')} ", calls[self.index_of(calls, "cli assemble --kind base")])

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
        for env,code in (({},0),({"VALIDATE_FAILS":"G6"},2)):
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

    def test_a_ledger_a_runner_lost_is_restored_from_its_backup_and_its_base_downloaded(self):
        ledger = self.write_chain(keep_release=False)
        id8 = ledger.name
        backup = self.root / "assets" / f"vectors-ledger-{self.PREV}"
        backup.mkdir(parents=True)
        with tarfile.open(backup / f"vectors-windows.ledger-{id8}-v29.tar.zst", "w") as tar:   # the stub zstd passes it through
            tar.add(ledger, arcname=id8)
        rotation = b"the rotation fitted on this warehouse"
        (backup / f"vectors-windows.rotation-{ROTATION_KEY}-{hashlib.sha256(rotation).hexdigest()[:16]}.bin").write_bytes(rotation)
        shutil.rmtree(self.state / "ledger")
        p, calls = self.run_auto()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn(f"ledger: restored {ledger} from vectors-ledger-{self.PREV}", p.stdout)
        self.assertEqual((self.state / "ledger" / "rotations" / f"{ROTATION_KEY}.bin").read_bytes(), rotation)
        fw = self.state / "work" / TAG / WINDOWS
        self.assertTrue([c for c in calls if c.startswith(f"gh release download vectors-windows-{self.PREV} ")])
        chain = [c for c in calls if c.startswith("validate --index") and "/delta " in c]
        self.assertEqual(len(chain), 1)
        self.assertIn(f"--release {fw / 'previous-ledger/previous-base'} --release {fw / 'delta'} ", chain[0])
        self.assertTrue([c for c in calls if c.startswith(f"gh release edit vectors-windows-delta-{TAG} ")])

    def test_a_previous_base_larger_than_the_host_fails_with_its_computed_need(self):
        ledger = self.write_chain(keep_release=False)
        stem = f"otzaria-vectors-{ledger.name}-v29-base"
        manifest = self.root / "assets" / f"vectors-windows-{self.PREV}" / (stem + ".manifest.json")
        body = json.loads(manifest.read_text())
        body["segment"]["size"] = 15 * 1024 ** 3
        manifest.write_bytes(json.dumps(body).encode())
        published = json.loads((ledger / "published.json").read_text())
        published["manifest_sha256"] = hashlib.sha256(manifest.read_bytes()).hexdigest()
        (ledger / "published.json").write_text(json.dumps(published))
        df_env = self.install_host_df_stub()
        p, calls = self.run_auto(VECTORS_HOST_FREE_PATH=str(self.root), VECTORS_CAPACITY_RESERVE_GIB=2,
                                 HOST_FREE_KB=25 * 1024 * 1024, **df_env)
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertIn(f"; the base of vectors-windows-{self.PREV} needs 30.1 GiB plus the 2.0 GiB reserve", p.stdout)
        self.assertFalse([c for c in calls if f"--pattern {stem}.oxv.zst" in c])

    def test_a_backup_that_holds_more_than_a_ledger_or_a_base_that_does_not_hash_gives_a_base_alone(self):
        for case in ("escape", "link", "base"):
            with self.subTest(case=case):
                for d in (self.state / "ledger", self.root / "assets" / f"vectors-ledger-{self.PREV}",
                          self.root / "assets" / f"vectors-windows-{self.PREV}"):
                    shutil.rmtree(d, ignore_errors=True)
                self.reset_execution(ledger=True)
                (self.root / "uploaded.tsv").unlink(missing_ok=True)
                ledger = self.write_chain(keep_release=False)
                if case in ("escape", "link"):
                    backup = self.root / "assets" / f"vectors-ledger-{self.PREV}"
                    backup.mkdir(parents=True)
                    with tarfile.open(backup / f"vectors-windows.ledger-{ledger.name}-v29.tar.zst", "w") as tar:
                        tar.add(ledger, arcname=ledger.name)
                        if case == "escape":
                            info = tarfile.TarInfo(f"{ledger.name}/../escaped"); info.size = 1
                            tar.addfile(info, io.BytesIO(b"x"))
                        else:
                            info = tarfile.TarInfo(f"{ledger.name}/escaped"); info.type = tarfile.SYMTYPE
                            info.linkname = str(self.state / "escaped")
                            tar.addfile(info)
                    shutil.rmtree(self.state / "ledger")
                    why = "no ledger of vectors-windows here, and none backed up in vectors-ledger-" + self.PREV
                else:
                    (self.root / "assets" / f"vectors-windows-{self.PREV}" / f"otzaria-vectors-{ledger.name}-v29-base.oxv.zst").write_bytes(b"other")
                    why = f"the base of vectors-windows-{self.PREV} could not be had"
                p, calls = self.run_auto()
                self.assert_a_base_alone(p, calls, why)
                self.assertFalse((self.state / "escaped").exists() or (self.state / "ledger" / "escaped").exists())

    def test_a_delta_that_fails_a_gate_or_a_validation_leaves_a_base_in_the_chains_epoch(self):
        for env, why in (({"DELTA_VERIFY_EXIT": "2"}, "a gate of the delta failed (assemble --verify exited 2)"),
                         ({"VALIDATE_FAILS_FROM": "2"}, "the independently validated delta failed"),
                         ({"VALIDATE_FAILS_FROM": "3"}, "the independently validated chain failed")):
            with self.subTest(why=why):
                shutil.rmtree(self.state / "ledger", ignore_errors=True)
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

    def test_the_delta_is_checked_at_the_end_of_the_chain_devices_applied_and_the_chain_grows(self):
        ledger = self.write_chain(chain=2)   # a device at the v27 base, with the v28 and v29 deltas
        p, calls = self.run_auto()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        fw = self.state / "work" / TAG / WINDOWS
        chained = [c for c in calls if c.startswith("validate --index") and "validation-chain.json" in c]
        self.assertEqual(len(chained), 1)
        chain = ledger / "chain"
        self.assertIn(f"--release {fw / 'previous-ledger/chain/base'} --release {fw / 'previous-ledger/chain/delta-1'} --release {fw / 'previous-ledger/chain/delta-2'} --release {fw / 'delta'} --seforim-db",
                      chained[0])
        dtag = f"vectors-windows-delta-{TAG}"
        uploads = [Path(c.split()[4]).name for c in calls if c.startswith(f"gh release upload {dtag} ")]
        self.assertEqual(uploads[-2:], ["validation-chain.json", f"otzaria-vectors-{self.id8(WINDOWS)}-v29-v30.manifest.json"])
        self.assertIn("installed at the end of a chain of 4 releases from the base of v27", (self.root / f"uploaded.tsv.notes.{dtag}").read_text())
        self.assertEqual(sorted(f.name for f in chain.iterdir()), ["base", "delta-1", "delta-2", "delta-3"])
        self.assertEqual(json.loads((chain / "base" / "release.json").read_text())["toLibraryVersion"], 27)

    def test_a_chain_as_long_as_a_device_applies_starts_again_from_the_last_base(self):
        ledger = self.write_chain(chain=7)
        p, calls = self.run_auto()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        chained = [c for c in calls if c.startswith("validate --index") and "validation-chain.json" in c]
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
        self.assertTrue([c for c in calls if c.startswith(f"gh release upload vectors-ledger-{TAG} ")])

    def test_thresholds_are_compared_as_numbers(self):
        self.write_chain(alias_threshold="0.990")
        p, calls = self.run_auto()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertTrue([c for c in calls if c.startswith(f"gh release edit vectors-windows-delta-{TAG} ")])

    def test_an_earlier_epoch_of_the_family_is_pruned_once_a_new_one_is_published(self):
        old = self.state / "ledger" / "0badc0de"
        old.mkdir(parents=True)
        (old / "published.json").write_text(json.dumps({"published": f"vectors-windows-{self.PREV}"}))
        anchor = self.state / "ledger" / "abcdef01"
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

    def write_single_ledger(self, manifest):
        """The ledger as a build of one family persisted it: its files in ledger/ itself."""
        ledger = self.state / "ledger"
        ledger.mkdir()
        for f in ("ledger-v29.keys", "pairs-v29.bin", "ledger-v29.manifest.json"):
            (ledger / f).write_text(f)
        (ledger / "published.json").write_text(json.dumps({"published": "vectors-v29-20260927072953", "manifest": manifest}))

    def test_the_single_ledger_moves_under_its_familys_identity_once(self):
        for manifest in ("otzaria-vectors-abcdef01-v28-v29.manifest.json", "otzaria-vectors-abcdef01-v29-base.manifest.json"):
            with self.subTest(manifest=manifest):
                shutil.rmtree(self.state / "ledger", ignore_errors=True)
                self.calls.unlink(missing_ok=True)
                (self.root / "uploaded.tsv").unlink(missing_ok=True)
                self.assert_the_single_ledger_moves(manifest)

    def assert_the_single_ledger_moves(self, manifest):
        self.write_single_ledger(manifest)
        p, calls = self.run_driver(TO_EMBED=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("ledger: moved to " + str(self.state / "ledger" / "abcdef01"), p.stdout)
        old = self.state / "ledger" / "abcdef01"
        self.assertEqual(sorted(f.name for f in old.iterdir()),
                         ["ledger-v29.keys", "ledger-v29.manifest.json", "pairs-v29.bin", "published.json"])
        self.assertEqual(sorted(p.name for p in (self.state / "ledger").iterdir()), ["abcdef01"])
        self.assertFalse((self.state / "ledger.migrating").exists())
        p, calls = self.run_driver(TO_EMBED=0)   # once: the next build finds the per-family layout
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertNotIn("ledger: moved", p.stdout)

    def test_a_move_cut_short_is_finished_and_an_unknown_ledger_is_refused(self):
        moved = self.state / "ledger.migrating" / "abcdef01"
        moved.mkdir(parents=True)
        (moved / "published.json").write_text("{}")
        p, _ = self.run_driver(TO_EMBED=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertTrue((self.state / "ledger" / "abcdef01" / "published.json").exists())
        self.assertFalse((self.state / "ledger.migrating").exists())
        shutil.rmtree(self.state / "ledger")
        self.calls.unlink()
        for manifest in ("seforim-vectors.manifest.json", "otzaria-vectors-abcdef01-v-base.manifest.json",
                         "otzaria-vectors-abcdef01-v29x-base.manifest.json", None):
            with self.subTest(manifest=manifest):
                shutil.rmtree(self.state / "ledger", ignore_errors=True)
                self.calls.unlink(missing_ok=True)
                self.write_single_ledger(manifest or "")
                if manifest is None:
                    (self.state / "ledger" / "published.json").write_text("{not json")
                p, calls = self.run_driver(mode="base", TO_EMBED=0)
                self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
                self.assertIn("::error::" + str(self.state / "ledger" / "published.json"), p.stdout)
                self.assertIn("its family is unknown", p.stdout)
                self.assertTrue((self.state / "ledger" / "published.json").exists())   # left as it was
                self.assertFalse([c for c in calls if "release download" in c])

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
    for family in meivin-round2-onnx meivin-round2-windows-onnx meivin-qa491-onnx meivin-qa491-windows-onnx pardesqa491-windows-onnx meivin-qa491-complete-notes-onnx; do
      mkdir -p "$dest/crates/engine/config/models/$family"
      echo "{\"family_id\":\"$family\"}" > "$dest/crates/engine/config/models/$family/model.json"
      echo '{"chunking_version":1}' > "$dest/crates/engine/config/models/$family/chunking.json"
    done
    mkdir -p "$dest/crates/engine/tools/ivf" "$dest/crates/api/src"
    touch "$dest/crates/engine/tools/ivf/build_ivf.py" "$dest/crates/engine/tools/ivf/retrain_ivf.py"
    printf 'const BUNDLED_FAMILIES: [&str; 2] = [\n    "a/b",\n    "c/d@1",\n];\n' > "$dest/crates/api/src/catalog.rs" ;;
    *otzaria_search_engine*)   # the plugin's crate, its lock pinning LOCKED_SIDECAR
      mkdir -p "$dest/rust"
      echo "source = \"git+https://github.com/Otzaria/otzaria-semantic-search?rev=$LOCKED_SIDECAR#$LOCKED_SIDECAR\"" > "$dest/rust/Cargo.lock" ;;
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
    MODELS = {"meivin-qa491-windows-onnx": {"familyId": "otzaria/Meivin-Embed-QA491-native256",
                                            "chunkingIdentity": "320260894818558297"}}

    def run_helper(self, provenance, identity, family="meivin-qa491-windows-onnx", required=True, extra=()):
        with tempfile.TemporaryDirectory() as d:
            (Path(d) / "p.json").write_text(json.dumps(provenance))
            # The identity as export_semantic_plan prints it, its 64-bit integers exact.
            (Path(d) / "i.json").write_text(identity)
            args = [sys.executable, "-I", str(self.HELPER), "--provenance", str(Path(d) / "p.json"),
                    "--identity-file", str(Path(d) / "i.json"), "--family", family]
            p = subprocess.run([*args, *extra] + (["--required"] if required else []), capture_output=True, text=True)
            return p.returncode, p.stdout

    IDENTITY = ('{"identity":{"model":{"family_id":"otzaria/Meivin-Embed-QA491-native256",'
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
            "another model": self.IDENTITY.replace("native256", "native384"),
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
        self.assertEqual(self.run_helper(self.provenance(), self.IDENTITY, family="meivin-qa491-onnx")[0], 1)
        code, log = self.run_helper(self.provenance(), self.IDENTITY, family="pardesqa491-windows-onnx",
                                    required=False)
        self.assertEqual(code, 0)
        self.assertIn("built on request", log)

    def test_the_driver_holds_skip_and_build_to_it(self):
        driver = DRIVER.read_text()
        skip = driver[driver.index('SKIP_FAMILIES=" "'):driver.index("# A successful older invocation")]
        self.assertIn("--pattern otzaria-library-index.provenance.json", skip)
        self.assertLess(skip.index('released_identity "$name" "$identity_file"'), skip.index("release_transport.py\" inspect"))
        stage1 = driver[driver.index("# ─── 1 index"):]
        self.assertIn('released_identity "$name" "$WORK/released-identity-$name.json" "$provenance"', stage1)
        self.assertLess(stage1.index("this index was built from another database"), stage1.index("released_identity"))


class Bootstrap(unittest.TestCase):
    """bootstrap_runner.sh against stub git, cargo and venv: what it builds, records and hands pip."""

    PLUGIN_BUILD = "--features semantic --bin export_semantic_plan --bin validate_semantic_vectors"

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
        e = {"PATH": self.path, "CALLS": str(self.calls), "HOME": str(self.root), "SYSTEM_CA": str(self.ca),
             "LOCKED_SIDECAR": PIN["SIDECAR_REV"]}
        e.update({k: str(v) for k, v in env.items()})
        p = subprocess.run(["bash", str(BOOTSTRAP), "--state", str(self.state), *args], capture_output=True, text=True, env=e)
        return p, (self.calls.read_text().splitlines() if self.calls.exists() else [])

    def test_plugin_tools_share_one_checkout_and_dependency_target(self):
        cargo = self.root / "bin" / "cargo"
        cargo.write_text(STUB_CARGO + r"""
case "${bins[0]}" in
  otzaria-semantic-search) touch "$CARGO_TARGET_DIR/sidecar-only" ;;
  export_semantic_plan)
    [ -e "$CARGO_TARGET_DIR/sidecar-only" ] || exit 21
    [ "${bins[1]}" = validate_semantic_vectors ] || exit 22
    touch "$CARGO_TARGET_DIR/plugin-dependencies" ;;
esac
""")
        p, calls = self.run_bootstrap()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        clones = [c for c in calls if c.startswith("git clone ")]
        self.assertEqual(len(clones), 2, clones)
        self.assertEqual(sum("otzaria_search_engine.git" in c for c in clones), 1)
        self.assertEqual(len([c for c in calls if c.startswith("cargo ")]), 3)
        plugin = [c for c in calls if c.startswith("cargo ") and "export_semantic_plan" in c]
        self.assertEqual(len(plugin), 1)
        self.assertIn(self.PLUGIN_BUILD, plugin[0])
        self.assertIn('patch."https://github.com/Otzaria/otzaria-semantic-search".otzaria-semantic-search.path=', plugin[0])
        self.assertIn('/build/sidecar/crates/engine"', plugin[0])
        self.assertFalse([c for c in calls if c.startswith("cargo ") and "build_semantic_index" in c])
        self.assertFalse((self.state / "build").exists())
        self.assertTrue((self.state / "compiler-cache" / "plugin-dependencies").exists())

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
        cargo.write_text(STUB_CARGO + '\n[ "${bins[0]}" != export_semantic_plan ] || exit 19\n')
        p, calls = self.run_bootstrap()
        self.assertEqual(p.returncode, 19, p.stdout + p.stderr)
        self.assertEqual(len([c for c in calls if c.startswith("cargo ")]), 3)
        self.assertFalse((self.state / "bin" / "export_semantic_plan.rev").exists())
        self.assertFalse((self.state / "bin" / "validate_semantic_vectors.rev").exists())
        self.assertFalse((self.state / "build").exists())

    def test_a_plugin_from_another_checkout_is_refused_before_patching_or_building_it(self):
        git = self.root / "bin" / "git"
        git.write_text(STUB_GIT.replace('rev-parse) cat "$source/fixture-revision" ;;',
            'rev-parse) case "$source" in */plugin) echo 0000000000000000000000000000000000000000 ;; '
            '*) cat "$source/fixture-revision" ;; esac ;;'))
        p, calls = self.run_bootstrap()
        self.assertNotEqual(p.returncode, 0)
        self.assertIn("wrong upstream checkout for plugin", p.stderr)
        self.assertFalse([c for c in calls if c.startswith("cargo ") and "export_semantic_plan" in c])
        self.assertFalse([c for c in calls if "/plugin apply " in c])

    def test_the_validator_is_built_able_to_run_g6_and_recorded_like_every_binary(self):
        p, calls = self.run_bootstrap()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        b = self.state / "bin"
        for name, rev, build in (
                ("otzaria-semantic-search", PIN["SIDECAR_REV"], "-p otzaria-semantic-search --features onnx-backend --bin otzaria-semantic-search"),
                *((tool, PIN["SIDECAR_REV"], "-p build-plan -p key-delta --bin build-plan --bin key-delta")
                  for tool in ("build-plan", "key-delta")),
                ("export_semantic_plan", PIN["PLUGIN_REV"], self.PLUGIN_BUILD),
                ("validate_semantic_vectors", PIN["PLUGIN_REV"], self.PLUGIN_BUILD)):
            self.assertTrue(os.access(b / name, os.X_OK), name)
            self.assertEqual((b / f"{name}.rev").read_text().strip(), rev, name)
            self.assertEqual((b / f"{name}.build").read_text().strip(), build, name)
            self.assertEqual((b / f"{name}.patches").read_text().strip(),
                             hashlib.sha256((HERE / "patches" / "manifest.json").read_bytes()).hexdigest(), name)
        for name, _ in CONFIGURED_FAMILIES + OPT_IN_FAMILIES:
            self.assertEqual(json.loads((b / "families" / name / "model.json").read_text()), {"family_id": name})
            self.assertTrue((b / "families" / name / "chunking.json").exists())
        self.assertFalse((b / "family-model.json").exists() or (b / "chunking.json").exists())
        self.assertTrue((b / "ivf" / "build_ivf.py").is_file() and (b / "ivf" / "retrain_ivf.py").is_file())
        self.assertEqual((b / "bundled-families").read_text().split(), ["a/b", "c/d@1"])
        self.assertFalse((self.state / "build").exists())        # the build directory goes
        p, calls = self.run_bootstrap()                            # and a second run builds nothing
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertFalse([c for c in calls if c.startswith("cargo ")])
        self.assertFalse([c for c in calls if c.startswith("git clone ") or " -m pip install " in c])

    def test_a_run_for_the_new_engine_fetches_and_builds_nothing_of_the_plugins(self):
        p, calls = self.run_bootstrap(OTZARIA_INDEX_ENGINE="new")
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertIn("not needed for an index of the new engine", p.stdout)
        self.assertEqual(len([c for c in calls if c.startswith("git clone ")]), 1)
        self.assertEqual(len([c for c in calls if c.startswith("cargo ")]), 2)
        self.assertEqual({f.name for f in (self.state / "bin").glob("*.rev")}, {"otzaria-semantic-search.rev", "build-plan.rev", "key-delta.rev"})

    def test_a_stale_validator_receipt_rebuilds_the_plugin_pair_together(self):
        p, _ = self.run_bootstrap()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        (self.state / "bin" / "validate_semantic_vectors.patches").write_text("stale patchset")
        p, calls = self.run_bootstrap()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        builds = [c for c in calls if c.startswith("cargo ")]
        self.assertEqual(len(builds), 1)
        self.assertIn(self.PLUGIN_BUILD, builds[0])
        for name in ("export_semantic_plan", "validate_semantic_vectors"):
            self.assertEqual((self.state / "bin" / (name + ".build")).read_text().strip(), self.PLUGIN_BUILD)
            self.assertEqual((self.state / "bin" / (name + ".patches")).read_text().strip(),
                             hashlib.sha256((HERE / "patches" / "manifest.json").read_bytes()).hexdigest())

    def test_interrupted_plugin_install_invalidates_both_receipts_and_recovers_together(self):
        p, _ = self.run_bootstrap()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        (self.state / "bin" / "validate_semantic_vectors.patches").write_text("stale")
        real_mv = shutil.which("mv")
        mover = self.root / "bin" / "mv"
        mover.write_text('#!/usr/bin/env bash\n'
                         '[ "${!#}" != "${FAIL_INSTALL_TARGET:-}" ] || exit 24\n'
                         'exec "${FIXTURE_REAL_MV:?}" "$@"\n')
        mover.chmod(0o755)
        p, _ = self.run_bootstrap(FAIL_INSTALL_TARGET=self.state / "bin" / "validate_semantic_vectors", FIXTURE_REAL_MV=real_mv)
        self.assertEqual(p.returncode, 24, p.stdout + p.stderr)
        for name in ("export_semantic_plan", "validate_semantic_vectors"):
            self.assertFalse((self.state / "bin" / (name + ".patches")).exists())
        p, calls = self.run_bootstrap(FIXTURE_REAL_MV=real_mv)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        builds = [c for c in calls if c.startswith("cargo ")]
        self.assertEqual(len(builds), 1)
        self.assertIn(self.PLUGIN_BUILD, builds[0])

    def test_oversized_compiler_cache_is_removed_after_executables_are_installed(self):
        cache = self.state / "compiler-cache"
        cache.mkdir()
        (cache / "old-cache").write_bytes(b"bounded retained output")
        p, calls = self.run_bootstrap(VECTORS_COMPILER_CACHE_GIB=0)
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertFalse(cache.exists())
        for name in ("otzaria-semantic-search", "export_semantic_plan", "validate_semantic_vectors"):
            self.assertTrue(os.access(self.state / "bin" / name, os.X_OK))

    def test_the_single_familys_files_make_way_for_every_familys(self):
        b = self.state / "bin"
        b.mkdir(parents=True)
        for f in ("family-model.json", "chunking.json"):
            (b / f).write_text("{}")
        p, calls = self.run_bootstrap()
        self.assertEqual(p.returncode, 0, p.stdout + p.stderr)
        self.assertFalse((b / "family-model.json").exists() or (b / "chunking.json").exists())
        self.assertEqual(sorted(d.name for d in (b / "families").iterdir()), sorted(n for n, _ in CONFIGURED_FAMILIES + OPT_IN_FAMILIES + CATALOG_FAMILIES))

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
        (seed / PIN["MODEL_GRAPH"]).write_bytes(b"not the pinned graph")
        (seed / "tokenizer.json").write_text("{}")
        p, calls = self.run_bootstrap(args=("--seed-model-dir", str(seed)))
        sys.path.insert(0, str(HERE))
        import model_package
        got = model_package.package_checksum(seed, PIN["MODEL_GRAPH"])
        self.assertEqual(p.returncode, 1, p.stdout + p.stderr)
        self.assertIn(f"the seed package hashes to {got}, not {PIN['PASSAGE_PACKAGE_CHECKSUM']}", p.stderr)
        self.assertFalse((odd / "model-cache" / PIN["PASSAGE_PACKAGE_CHECKSUM"]).exists())

    def test_with_no_cargo_it_says_to_install_rustup_first(self):
        (self.root / "bin" / "cargo").unlink()
        p, calls = self.run_bootstrap()
        self.assertEqual(p.returncode, 69)
        self.assertIn("install rustup", p.stderr)
        self.assertFalse((self.state / "bin" / "otzaria-semantic-search").exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)
