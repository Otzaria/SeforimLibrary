"""The reviewed registry is required input to Phase 2, and every rule stays observable."""

import copy
import hashlib
import json
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from validate_linker_corrections_report import STATUSES, SUCCESS, validate


ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = ROOT / ".github/workflows/manual-generate-release.yml"
REGISTRY = Path("generator/sefariasqlite/src/jvmMain/resources/linker/approved-target-corrections.v1.json")
IMPLEMENTATION = Path(
    "generator/sefariasqlite/src/jvmMain/kotlin/io/github/kdroidfilter/"
    "seforimlibrary/sefariasqlite/ApprovedLinkerTargetCorrections.kt"
)
VALIDATOR = Path(__file__).with_name("validate_linker_corrections_report.py")


def rule(identity="review-1"):
    return {
        "id": identity,
        "source": {
            "book_key": {"source_name": "MoreBooks", "canonical_he_title": "מקור"},
            "line_index": 7, "source_hash": "0123456789abcdef",
            "start": 4, "end": 12, "offset_basis": "linker_raw_utf16",
        },
        "expected_target_ref": "Berakhot 2a", "replacement_target_ref": "Berakhot 2a:3",
        "provenance": {
            "report_url": "https://github.com/Otzaria/otzaria/issues/4614",
            "approved_by": "fixture-reviewer", "reason": "Synthetic fixture.",
        },
    }


def report(registry_bytes, rules, statuses=None):
    statuses = statuses or ["applied"] * len(rules)
    results = [{
        "id": r["id"], "status": status, "reason": "fixture",
        "expected_target_ref": r["expected_target_ref"],
        "replacement_target_ref": r["replacement_target_ref"],
        "report_url": r["provenance"]["report_url"],
        "matched_line_index": 7, "relocated": False,
    } for r, status in zip(rules, statuses)]
    return {
        "schema_version": 1, "registry_sha256": hashlib.sha256(registry_bytes).hexdigest(),
        "import_completed": True,
        "counts": {s: statuses.count(s) for s in STATUSES},
        "needs_review": sum(s not in SUCCESS for s in statuses), "results": results,
    }


class CorrectionsReportTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.registry = self.root / "registry.json"
        self.report = self.root / "report.json"
        self.rules = [rule()]
        self.reset(self.rules)

    def reset(self, rules, statuses=None):
        raw = json.dumps({"schema_version": 1, "corrections": rules}, ensure_ascii=False).encode()
        self.registry.write_bytes(raw)
        self.value = report(raw, rules, statuses)
        self.write()

    def write(self):
        self.report.write_text(json.dumps(self.value), encoding="utf-8")

    def test_success_and_review_outcomes_are_all_counted(self):
        statuses = sorted(STATUSES)
        self.reset([rule(str(i)) for i in range(len(statuses))], statuses)
        self.assertEqual(validate(self.report, self.registry), self.value)
        self.assertEqual(self.value["needs_review"], len(statuses) - len(SUCCESS))

    def test_empty_registry_still_requires_a_completed_pinned_report(self):
        self.reset([])
        self.assertEqual(validate(self.report, self.registry)["needs_review"], 0)
        self.value["import_completed"] = False
        self.write()
        with self.assertRaises(ValueError):
            validate(self.report, self.registry)

    def test_missing_extra_and_duplicate_results_fail_even_if_counts_are_plausible(self):
        for results in ([], [copy.deepcopy(self.value["results"][0])] * 2):
            with self.subTest(results=results):
                value = copy.deepcopy(self.value)
                value["results"] = results
                self.report.write_text(json.dumps(value))
                with self.assertRaises(ValueError):
                    validate(self.report, self.registry)
        for bad in ("another-rule", None, ["review-1"]):
            self.value["results"][0]["id"] = bad
            self.write()
            with self.assertRaises(ValueError):
                validate(self.report, self.registry)

    def test_changed_registry_bytes_including_whitespace_invalidate_old_report(self):
        self.registry.write_bytes(self.registry.read_bytes() + b"\n")
        with self.assertRaises(ValueError):
            validate(self.report, self.registry)

    def test_wrong_targets_provenance_counts_and_success_location_fail(self):
        mutations = [
            lambda x: x.update(schema_version=2), lambda x: x.update(schema_version=True),
            lambda x: x.update(import_completed=1), lambda x: x.update(unknown=True),
            lambda x: x.update(needs_review=1), lambda x: x.update(needs_review=False),
            lambda x: x["counts"].update(applied=2), lambda x: x["counts"].update(applied=True),
            lambda x: x["results"][0].update(expected_target_ref="Berakhot 2a:1-2"),
            lambda x: x["results"][0].update(replacement_target_ref="Berakhot 2a:4"),
            lambda x: x["results"][0].update(report_url="https://example.org/other"),
            lambda x: x["results"][0].update(reason=""),
            lambda x: x["results"][0].update(status="pending"),
            lambda x: x["results"][0].update(status=[]),
            lambda x: x["results"][0].update(matched_line_index=None),
            lambda x: x["results"][0].update(matched_line_index=-1),
            lambda x: x["results"][0].update(matched_line_index=True),
            lambda x: x["results"][0].update(relocated=True),
            lambda x: x["results"][0].update(extra=True),
        ]
        for mutation in mutations:
            value = copy.deepcopy(self.value)
            mutation(value)
            self.report.write_text(json.dumps(value))
            with self.subTest(value=value), self.assertRaises(ValueError):
                validate(self.report, self.registry)

    def test_unique_relocation_and_missing_source_are_explicit(self):
        self.value["results"][0].update(matched_line_index=19, relocated=True)
        self.write()
        validate(self.report, self.registry)
        self.reset(self.rules, ["missing"])
        self.value["results"][0].update(matched_line_index=None, relocated=False)
        self.write()
        validate(self.report, self.registry)

    def test_duplicate_json_keys_ids_and_unknown_registry_versions_fail(self):
        raw = self.report.read_text().replace('"schema_version": 1', '"schema_version": 1, "schema_version": 1')
        self.report.write_text(raw)
        with self.assertRaises(ValueError):
            validate(self.report, self.registry)
        self.reset([rule(), rule()])
        with self.assertRaises(ValueError):
            validate(self.report, self.registry)
        self.reset(self.rules)
        raw = self.registry.read_bytes().replace(b'"schema_version": 1', b'"schema_version": 2')
        self.registry.write_bytes(raw)
        self.value["registry_sha256"] = hashlib.sha256(raw).hexdigest()
        self.write()
        with self.assertRaises(ValueError):
            validate(self.report, self.registry)

    def test_cli_warns_about_review_outcomes_but_fails_on_incomplete_import(self):
        self.reset(self.rules, ["ambiguous"])
        run = subprocess.run([sys.executable, str(VALIDATOR), str(self.report), str(self.registry)],
                             capture_output=True, text=True)
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertIn("::warning::Approved LINKER corrections need review: 1", run.stdout)
        self.value["import_completed"] = False
        self.write()
        run = subprocess.run([sys.executable, str(VALIDATOR), str(self.report), str(self.registry)],
                             capture_output=True, text=True)
        self.assertNotEqual(run.returncode, 0)


class CorrectionsReleaseContractTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.workflow = WORKFLOW.read_text(encoding="utf-8")

    def step(self, name):
        marker = "      - name: " + name + "\n"
        self.assertEqual(self.workflow.count(marker), 1)
        return self.workflow.split(marker, 1)[1].split("\n      - ", 1)[0]

    @staticmethod
    def script(step):
        body = []
        for line in step.split("        run: |\n", 1)[1].splitlines():
            # The textual step helper includes comments preceding the next step;
            # YAML ends this literal at the first nonblank line indented < 10.
            if line.strip() and not line.startswith(" " * 10):
                break
            body.append(line[10:])
        return "\n".join(body) + "\n"

    def test_normal_build_fails_before_expensive_work_when_source_predates_registry(self):
        step = self.step("Preflight reviewed LINKER correction support")
        self.assertIn("if: inputs.relink_recovery_run_id == ''", step)
        self.assertLess(self.workflow.index("      - name: Preflight reviewed LINKER correction support"),
                        self.workflow.index("      - name: Generate Seforim Database"))
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            script = self.script(step)
            missing = subprocess.run(["bash", "-euo", "pipefail", "-c", script], cwd=root,
                                     capture_output=True, text=True)
            self.assertNotEqual(missing.returncode, 0)
            self.assertIn("source_commit predates", missing.stdout)
            for file in (REGISTRY, IMPLEMENTATION):
                (root / file).parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(ROOT / file, root / file)
            ready = subprocess.run(["bash", "-euo", "pipefail", "-c", script], cwd=root,
                                   capture_output=True, text=True)
            self.assertEqual(ready.returncode, 0, ready.stdout + ready.stderr)

    def test_recovery_installs_code_and_registry_into_a_historical_tree(self):
        overlay = self.step("Overlay pinned recovery Phase-2 implementation")
        script = self.script(overlay)
        files = re.search(r"files=\(\s*(.*?)\s*\)", script, re.S).group(1).split()
        self.assertIn(REGISTRY.as_posix(), files)
        self.assertIn(IMPLEMENTATION.as_posix(), files)
        # Exercise the actual shell installer; the historical destination has no
        # corrections class or resource directory. No repo/user home is changed.
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for file in files:
                destination = root / ".pipeline-control" / file
                destination.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(ROOT / file, destination)
            gradle = root / "generator/sefariasqlite/build.gradle.kts"
            gradle.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(ROOT / "generator/sefariasqlite/build.gradle.kts", gradle)
            (root / "gradle.properties").write_text("linkerHeap=12g\n")
            script = script.replace("${{ inputs.source_commit }}", "fixture-commit")
            script = script.replace("~/.gradle/gradle.properties", "./gradle.properties")
            script = "PHASE2_IMPLEMENTATION_COMMIT=fixture-commit\n" + script
            run = subprocess.run(["bash", "-euo", "pipefail", "-c", script], cwd=root,
                                 capture_output=True, text=True)
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            self.assertEqual((root / REGISTRY).read_bytes(), (ROOT / REGISTRY).read_bytes())
            self.assertEqual((root / IMPLEMENTATION).read_bytes(), (ROOT / IMPLEMENTATION).read_bytes())
        checkout = self.step("Checkout immutable pipeline control scripts")
        for file in files:
            self.assertIn(file, checkout)

    def test_phase2_pins_bytes_and_checks_report_before_required_asset_staging(self):
        phase2 = self.step("Apply LINKER links (Phase-2)")
        stage = self.step("Stage release assets")
        self.assertIn("CORRECTIONS=" + REGISTRY.as_posix(), phase2)
        self.assertIn('export LINKERCORRECTIONSSHA256="$(sha256sum "$CORRECTIONS"', phase2)
        self.assertIn('export LINKERCORRECTIONSREPORT="$PWD/build/linker-corrections-report.json"', phase2)
        self.assertLess(phase2.index("export LINKERCORRECTIONSSHA256"), phase2.index('"$GRADLE" :sefariasqlite:generateLinkerLinks'))
        self.assertLess(phase2.index('"$GRADLE" :sefariasqlite:generateLinkerLinks'),
                        phase2.index("validate_linker_corrections_report.py"))
        self.assertIn('build/linker-corrections-report.json "$CORRECTIONS"', phase2)
        self.assertIn('cp build/linker-corrections-report.json "$STAGE/"', stage)
        # Hashed with every staged asset when the stage is frozen (T31).
        self.assertLess(stage.index('cp build/linker-corrections-report.json "$STAGE/"'),
                        stage.index('release_descriptors.py freeze "$STAGE" "$DESCRIPTORS"'))
        self.assertIn('"sha256": item["sha256"]', stage)
        failed = self.step("Retain correction diagnostics after a failed import")
        self.assertIn("if: failure()", failed)
        self.assertIn("cat build/linker-corrections-report.json", failed)
        self.assertIn('"$GITHUB_STEP_SUMMARY"', failed)
        self.assertLess(self.workflow.index("      - name: Retain correction diagnostics after a failed import"),
                        self.workflow.index("      - name: Release RAM-backed build dir (tmpfs)"))

    def test_registry_commit_is_part_of_reuse_identity_and_ci_has_no_path_filter(self):
        lookup = self.step("Find and verify exact provenance")
        self.assertIn(".source_commit==$source", lookup)
        self.assertIn(".phase2_implementation_commit==$phase2", lookup)
        self.assertIn("${{ inputs.relink_recovery_run_id != '' && github.sha || inputs.source_commit }}", lookup)
        ci = (ROOT / ".github/workflows/ci.yml").read_text()
        triggers = ci.split("jobs:", 1)[0]
        self.assertIn("pull_request:", triggers)
        self.assertNotIn("paths:", triggers)
        self.assertNotIn("paths-ignore:", triggers)
        self.assertIn("test_validate_linker_corrections_report", ci)
        self.assertIn("test_validate_linker_corrections_report", self.workflow)

    def test_failed_build_preserves_complete_report_and_digest_before_cleanup(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "build").mkdir()
            raw = json.dumps({"schema_version": 1, "corrections": [rule()]}).encode()
            value = report(raw, [rule()], ["stale"])
            value["import_completed"] = False
            (root / "build/linker-corrections-report.json").write_text(json.dumps(value))
            script = "GITHUB_STEP_SUMMARY=summary.md\n" + self.script(
                self.step("Retain correction diagnostics after a failed import"))
            run = subprocess.run(["bash", "-euo", "pipefail", "-c", script], cwd=root,
                                 capture_output=True, text=True)
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            self.assertIn(json.dumps(value), run.stdout)
            summary = (root / "summary.md").read_text()
            self.assertIn(value["registry_sha256"], summary)
            self.assertIn("Import completed: False", summary)


if __name__ == "__main__":
    unittest.main()
