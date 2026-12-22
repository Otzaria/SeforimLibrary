"""Contract tests for the hosted CI workflows: ci.yml and contract.yml.

Both jobs used to report a green check that carried no evidence — no test count
appears anywhere in either CI log of cycle 33987355439 — while `contract`
re-ran on the machine-made refs the pipeline itself pushes and `CI - Tests` ran
on a deprecated Gradle action that reused nothing (67 of 67 tasks executed).
These tests pin the fixes.

Assertions read the parsed workflow, not its comment text, so a comment that
quotes a warning cannot satisfy or break them.
"""

import hashlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

try:  # PyYAML ships with the ubuntu-latest image these jobs run on.
    import yaml
except ImportError:  # pragma: no cover - only on a runner without PyYAML
    yaml = None

WORKFLOWS = Path(__file__).parents[1] / "workflows"
RELEASE = WORKFLOWS / "manual-generate-release.yml"
DELTA = WORKFLOWS / "delta-real-diff-test.yml"
CI = WORKFLOWS / "ci.yml"
CONTRACT = WORKFLOWS / "contract.yml"
VECTORS_CI = WORKFLOWS / "vectors-performance-ci.yml"
TRUNK = "otzaria"

# GitHub Actions evaluates a `run:` script as ONE template expression and
# refuses to LOAD the whole workflow file when it exceeds 21,000 characters.
# The margin below is what a step body may reach here.
EXPRESSION_CEILING = 21000
RUN_CEILING = 19000

# The lowest major of each action that runs on Node 24. Every "Node.js 20 is
# deprecated … forced to run on Node.js 24" warning in cycle 33987355439 named
# an action below one of these. Read off each action's own action.yml
# (`runs.using`) at the major tag on 2026-09-08, not from memory.
NODE24_MAJOR = {
    "actions/cache": 5,
    "actions/checkout": 5,
    "actions/download-artifact": 7,
    "actions/setup-java": 5,
    "actions/setup-python": 6,
    "actions/upload-artifact": 6,
    "gradle/actions/setup-gradle": 5,
}

# Self-hosted jobs are deliberately NOT bumped: their runner version is not
# proven in this repository and a broken action on the weekly build costs a
# release. Naming them keeps that a decision rather than an oversight, and
# stops a new HOSTED job from quietly joining the exemption.
SELF_HOSTED_JOBS = {
    ("manual-generate-release.yml", "build-and-release"),
    ("delta-real-diff-test.yml", "real-diff"),
    ("build-library-index.yml", "index"),
    ("build-library-vectors.yml", "vectors"),
    # Manual recovery's shell-only gate may use the local build runner. Its
    # alternate hosted route has no actions whose Node major could be exempted.
    ("build-library-vectors.yml", "gate"),
}

# Concrete GitHub-hosted images still run every action-major check below.
# A new runner label/expression must be reviewed rather than silently exempted.
HOSTED_RUNNERS = ("ubuntu-latest", "windows-latest")


def parsed_workflows():
    for path in sorted(WORKFLOWS.glob("*.yml")):
        yield path.name, yaml.safe_load(path.read_text(encoding="utf-8"))


def steps_of(doc):
    for job_name, job in (doc.get("jobs") or {}).items():
        for step in job.get("steps") or []:
            yield job_name, job, step


def action_major(uses):
    match = re.fullmatch(r"([^@]+)@v(\d+)", uses or "")
    return (match.group(1), int(match.group(2))) if match else (None, None)


def contract_suites(body):
    """The suite names of a `for suite in \\ … ; do` loop, in their own order."""
    inner = body.split("for suite in \\\n", 1)[1].split("; do", 1)[0]
    return [
        line.strip().rstrip("\\").strip()
        for line in inner.splitlines()
        if line.strip()
    ]


def named_step(doc, step_name):
    for _, _, step in steps_of(doc):
        if step.get("name") == step_name:
            return step
    raise AssertionError(f"no step named {step_name!r}")


@unittest.skipIf(yaml is None, "PyYAML unavailable on this runner")
class CiWorkflowTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.ci_text = CI.read_text(encoding="utf-8")
        cls.contract_text = CONTRACT.read_text(encoding="utf-8")
        cls.ci = yaml.safe_load(cls.ci_text)
        cls.contract = yaml.safe_load(cls.contract_text)

    def run_bodies(self, doc):
        return [step["run"] for _, _, step in steps_of(doc) if "run" in step]

    def uses(self, doc):
        return [step["uses"] for _, _, step in steps_of(doc) if "uses" in step]

    # ─── ci.yml ────────────────────────────────────────────────────────────

    def test_no_workflow_still_uses_the_deprecated_gradle_action(self):
        # "##[warning]This job uses deprecated functionality from the
        # 'gradle/gradle-build-action' action" on both CI runs of the cycle.
        for name, doc in parsed_workflows():
            for uses in self.uses(doc):
                self.assertFalse(
                    uses.startswith("gradle/gradle-build-action"),
                    f"{name} still pins {uses}",
                )

    def test_ci_setup_gradle_caches_writably_only_on_the_trunk(self):
        # CI got `67 actionable tasks: 67 executed` — nothing from cache —
        # while contract's setup-gradle got 7 of 16 FROM-CACHE.
        setup = [
            step
            for _, _, step in steps_of(self.ci)
            if step.get("uses", "").startswith("gradle/actions/setup-gradle@")
        ]
        self.assertEqual(len(setup), 1)
        self.assertEqual(
            setup[0]["with"]["cache-read-only"],
            "${{ github.ref != 'refs/heads/%s' }}" % TRUNK,
        )

    def test_ci_and_contract_run_one_generation_of_the_gradle_action(self):
        # Two action generations in one repo is what split the cache.
        def majors(doc):
            return {
                uses
                for uses in self.uses(doc)
                if uses.startswith("gradle/actions/setup-gradle@")
            }

        self.assertEqual(majors(self.ci), majors(self.contract))

    def test_ci_ends_with_an_explicit_test_count(self):
        # No "tests run" line exists anywhere in either CI log of the cycle,
        # and 4 of the 11 modules are `allTests NO-SOURCE`.
        body = "\n".join(self.run_bodies(self.ci))
        self.assertIn(
            'f"tests: allTests {tests - failures - errors - skipped} passed, "', body
        )
        self.assertIn("**/build/test-results/**/*.xml", body)
        self.assertIn("::error::allTests wrote no test-result XML — no test ran", body)
        # Gradle's exit status still decides the step, count or no count.
        self.assertIn(
            "./gradlew allTests --no-daemon --continue --warning-mode all || rc=$?", body
        )
        self.assertIn('exit "$rc"', body)

    def test_exactly_one_invocation_in_the_repo_asks_for_every_deprecation(self):
        # "Deprecated Gradle features were used in this build" fired 4× per
        # release run with no way to see which. This is the one invocation that
        # shows them; the self-hosted release build keeps the quiet default.
        hits = {}
        for name, doc in parsed_workflows():
            count = sum(body.count("--warning-mode all") for body in self.run_bodies(doc))
            if count:
                hits[name] = count
        self.assertEqual(hits, {"ci.yml": 1})

    def test_ci_still_only_runs_on_the_trunk(self):
        triggers = self.ci[True]  # YAML 1.1 reads a bare `on:` key as True
        self.assertEqual(triggers["push"], {"branches": [TRUNK]})
        self.assertEqual(triggers["pull_request"], {"branches": [TRUNK]})

    # ─── contract.yml ──────────────────────────────────────────────────────

    def test_contract_ignores_the_refs_the_pipeline_pushes(self):
        # Runs 34026451036 (branch lines-snapshot-sha256-2486e499…) and
        # 34030778729 (branch v27-20260906092829) were both `push` on the same
        # already-green SHA 2aadf7a7 — 4 runs for 2 distinct trees.
        triggers = self.contract[True]
        self.assertEqual(triggers["push"], {"branches": [TRUNK]})
        self.assertIn("pull_request", triggers)
        self.assertIsNone(triggers["pull_request"], "PRs stay unfiltered on purpose")
        self.assertNotIn("release", triggers)
        self.assertNotIn("tags", triggers["push"])

    def test_contract_ends_with_an_explicit_test_count(self):
        body = "\n".join(self.run_bodies(self.contract))
        self.assertIn(
            'f"tests: Kotlin patch and hash contracts {tests - failures - errors - skipped} passed, "',
            body,
        )
        self.assertIn("generator/common/build/test-results/jvmTest/*.xml", body)
        self.assertIn(
            "::error::the contract test wrote no test-result XML — nothing ran", body
        )
        self.assertIn('exit "$rc"', body)

    def test_contract_fixture_steps_say_what_they_checked(self):
        body = "\n".join(self.run_bodies(self.contract))
        declared = {key for key in self.contract["jobs"]["contract"]["env"] if key.endswith("_FIXTURE")}
        checked = re.findall(r'^test -f "\$(\w+)"$', body, re.MULTILINE)
        pairs = re.findall(r'^cmp "\$(\w+)" "\$(\w+)"$', body, re.MULTILINE)
        self.assertCountEqual(checked, declared)
        self.assertCountEqual([item for pair in pairs for item in pair], declared)
        self.assertIn(f'echo "fixtures: {len(checked)} present"', body)
        self.assertIn(f'echo "fixtures: {len(pairs)} pairs byte-identical"', body)

    def test_contract_consumer_is_reproducible_for_child_prs_and_pushes(self):
        # #228 fell back to schema-7 main because updater #53 linked #198,
        # not every child PR. A branch name or reverse PR search also changes
        # the consumer when a companion PR advances or closes.
        checkout = named_step(self.contract, "Checkout Otzaria/otzaria_library_updater (צד ה-Dart)")
        self.assertEqual(checkout["with"]["repository"], "Otzaria/otzaria_library_updater")
        self.assertRegex(checkout["with"]["ref"], r"^[0-9a-f]{40}$")

    def test_contract_rejects_missing_and_different_fixtures(self):
        environment = self.contract["jobs"]["contract"]["env"]
        verify = named_step(self.contract, "Verify both fixtures exist")["run"]
        compare = named_step(self.contract, "cmp fixtures (byte-identical)")["run"]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fixtures = {key: str(root / path) for key, path in environment.items() if key.endswith("_FIXTURE")}
            for path in fixtures.values():
                Path(path).parent.mkdir(parents=True, exist_ok=True)
                Path(path).write_text("same contract bytes\n")
            env = {**os.environ, **fixtures}

            def run(body):
                return subprocess.run(["bash", "-e", "-c", body], cwd=root, env=env,
                                      capture_output=True, text=True)

            self.assertEqual(run(verify).returncode, 0)
            self.assertEqual(run(compare).returncode, 0)
            # This is the exact file missing from schema-7 updater main.
            missing = Path(fixtures["DART_HASH8_FIXTURE"])
            missing.unlink()
            failure = run(verify)
            self.assertNotEqual(failure.returncode, 0)
            self.assertIn(str(missing), failure.stderr)
            missing.write_text("different contract bytes\n")
            self.assertNotEqual(run(compare).returncode, 0)

    def test_dart_contract_cannot_pass_on_skips_missing_inputs_or_failed_tests(self):
        step = named_step(self.contract, "Apply Kotlin-produced schema-8 deltas with the Dart updater")
        self.assertEqual(step["env"]["SEFORIM_LIBRARY_REPO"], "${{ github.workspace }}")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            dart = root / "dart"
            dart.write_text(
                '#!/usr/bin/env bash\n'
                'if [ "$1" = pub ]; then exit 0; fi\n'
                'echo "$TEST_OUTPUT"\nexit "$TEST_EXIT"\n')
            dart.chmod(0o755)
            cases = [
                ("+3: All tests passed!", "0", str(root), True),
                ("+2 ~1: All tests passed!", "0", str(root), False),
                ("Skipped: missing Kotlin deltas", "0", str(root), False),
                ("+2: All tests passed!", "17", str(root), False),
                ("", "0", str(root), False),
                ("+3: All tests passed!", "0", "", False),
            ]
            for output, status, cross_output, succeeds in cases:
                with self.subTest(output=output, status=status, cross_output=cross_output):
                    result = subprocess.run(
                        ["bash", "-c", step["run"]], cwd=root, capture_output=True, text=True,
                        env={**os.environ, "PATH": f"{root}:{os.environ['PATH']}",
                             "RUNNER_TEMP": str(root), "SCHEMA8_CROSS_OUTPUT": cross_output,
                             "TEST_OUTPUT": output, "TEST_EXIT": status})
                    self.assertEqual(result.returncode == 0, succeeds, result.stdout + result.stderr)

    def test_pull_requests_run_the_local_orchestration_contract_suites(self):
        # Those suites used to run in exactly one place: the release workflow's
        # `reconcile` job, i.e. only once the weekly build had already started.
        # Run 34195296928 never started a job — GitHub refused to load
        # manual-generate-release.yml — so a merged change went unchecked. The
        # PR job runs the same loop, and the two suite lists are pinned to each
        # other so neither can drift.
        release = yaml.safe_load(RELEASE.read_text(encoding="utf-8"))
        step_name = "Validate local orchestration boundary contracts"
        ci_loop = named_step(self.ci, step_name)["run"]
        release_loop = named_step(release, step_name)["run"]

        self.assertEqual(contract_suites(ci_loop), contract_suites(release_loop))
        self.assertGreater(len(contract_suites(ci_loop)), 0)
        # Same fail-closed shape: unittest's own count, and a suite that
        # collected nothing fails instead of reporting a green check.
        for pinned in (
            "set -euo pipefail",
            "ran=$(sed -n 's/^Ran \\([0-9][0-9]*\\) test.*/\\1/p'",
            "::error::$suite failed — see its output above",
            "::error::$suite reported no tests — it collected nothing",
            'echo "tests: local orchestration boundary contracts $total passed"',
        ):
            self.assertIn(pinned, ci_loop)
            self.assertIn(pinned, release_loop)

        # Cheap and hosted: no Gradle, no JVM, a bounded ceiling and read-only
        # credentials. The heavy `test` job already owns the JVM side.
        job = self.ci["jobs"]["contracts"]
        self.assertEqual(job["runs-on"], "ubuntu-latest")
        self.assertEqual(job["timeout-minutes"], 10)
        self.assertEqual(job["permissions"], {"contents": "read"})
        for step in job["steps"]:
            self.assertNotIn("gradle", (step.get("run") or "").lower())
            self.assertNotIn("gradle", step.get("uses", "").lower())
        # A missing PyYAML would skip most of those suites and still report a
        # green check, so the job says which interpreter it proved.
        self.assertIn("import sys, yaml;", "\n".join(self.run_bodies(self.ci)))

    def run_contract_step(self, suites):
        """The CI step's own body over stub suites; those not named in [suites] pass at once."""
        release = yaml.safe_load(RELEASE.read_text(encoding="utf-8"))
        step_name = "Validate local orchestration boundary contracts"
        body = named_step(self.ci, step_name)["run"]
        self.assertEqual(body, named_step(release, step_name)["run"])
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / ".github/scripts").mkdir(parents=True)
            (root / "ran").mkdir()
            for name in contract_suites(body):
                (root / f".github/scripts/{name}.py").write_text(
                    f"import pathlib, sys, time\npathlib.Path('ran/{name}').touch()\n"
                    + suites.get(name, "print('Ran 1 test in 0s\\n\\nOK')"), encoding="utf-8")
            (root / "nproc").write_text("#!/bin/sh\necho 2\n")
            (root / "nproc").chmod(0o755)
            result = subprocess.run(
                ["bash", "-c", body], cwd=root, capture_output=True, text=True, timeout=60,
                env={**os.environ, "PATH": f"{root}:{os.environ['PATH']}", "RUNNER_TEMP": str(root)})
            self.assertEqual({path.name for path in (root / "ran").iterdir()}, set(contract_suites(body)),
                             "a suite did not run")
        return result

    def test_a_build_reuses_only_a_passing_ci_run_on_its_own_commit(self):
        reconcile = yaml.safe_load(RELEASE.read_text(encoding="utf-8"))["jobs"]["reconcile"]
        self.assertEqual(reconcile["permissions"]["actions"], "read")
        steps = yaml.safe_load(RELEASE.read_text(encoding="utf-8"))["jobs"]["reconcile"]["steps"]
        names = [step.get("name") for step in steps]
        contracts = names.index("Validate local orchestration boundary contracts")
        self.assertEqual(names[contracts - 1], "Look for these suites' pass in CI on this commit")
        lookup = steps[contracts - 1]
        self.assertEqual(steps[contracts]["if"], f"steps.{lookup['id']}.outputs.passed != 'true'")

        sha = "f" * 40
        for reply, reused in (("echo 1", True), ("echo 0", False), ("echo '{}'; exit 1", False), (":", False)):
            with self.subTest(reply=reply), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                (root / "gh").write_text(f'#!/bin/sh\nprintf "%s\\n" "$@" > "{root}/args"\n{reply}\n')
                (root / "gh").chmod(0o755)
                (root / "output").touch()
                result = subprocess.run(
                    ["bash", "-c", lookup["run"]], capture_output=True, text=True,
                    env={**os.environ, "PATH": f"{root}:{os.environ['PATH']}", "GITHUB_SHA": sha,
                         "GITHUB_REPOSITORY": "o/r", "GITHUB_OUTPUT": str(root / "output")})
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertEqual((root / "output").read_text(), "passed=true\n" if reused else "")
                self.assertIn(
                    f"repos/o/r/actions/workflows/ci.yml/runs?head_sha={sha}&event=push&status=success",
                    (root / "args").read_text().splitlines())

    def test_the_contract_suites_run_side_by_side(self):
        # Each of the two waits for the other to start, so a serial loop fails the first.
        meet = ("deadline = time.monotonic() + 15\n"
                "while not pathlib.Path('ran/{}').exists():\n"
                "    assert time.monotonic() < deadline, 'ran alone'\n"
                "    time.sleep(0.05)\n"
                "print('Ran 3 tests in 0s\\n\\nOK (skipped=1)')\n")
        result = self.run_contract_step({
            "test_build_provenance": meet.format("test_otzaria_provenance"),
            "test_otzaria_provenance": meet.format("test_build_provenance"),
        })
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        lines = result.stdout.splitlines()
        suites = contract_suites(named_step(self.ci, "Validate local orchestration boundary contracts")["run"])
        self.assertEqual(lines[0], "tests: test_build_provenance 2 passed (1 skipped)")
        self.assertEqual([line.split()[1] for line in lines[:-1]], suites)
        self.assertEqual(
            lines[-1], f"tests: local orchestration boundary contracts {len(suites) + 2} passed")

    def test_every_failing_contract_suite_fails_the_step_with_its_whole_log(self):
        noisy = ("for i in range(200):\n    print('{0}', i, flush=True)\n"
                 "print('Ran 1 test in 0s\\n\\nFAILED')\nsys.exit(1)\n")
        result = self.run_contract_step({
            "test_build_provenance": noisy.format("first"),
            "test_otzaria_provenance": noisy.format("second"),
            "test_host_safety": "import os, signal\nprint('Ran 1 test in 0s\\n\\nOK', flush=True)\n"
                                "os.kill(os.getpid(), signal.SIGKILL)\n",
            "test_gh_retry_shim": "",
        })
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        for word, suite in (("first", "test_build_provenance"), ("second", "test_otzaria_provenance")):
            log = "".join(f"{word} {i}\n" for i in range(200))
            self.assertIn(f"{log}Ran 1 test in 0s\n\nFAILED\n::error::{suite} failed", result.stdout)
        self.assertIn("::error::test_host_safety failed", result.stdout)
        self.assertIn("::error::test_gh_retry_shim reported no tests", result.stdout)
        self.assertNotIn("boundary contracts", result.stdout)

    def test_pull_requests_run_the_synthetic_library_qa_fixtures(self):
        step = next(
            step for step in self.ci["jobs"]["contracts"]["steps"]
            if step.get("name") == "Validate synthetic library QA fixtures"
        )
        self.assertEqual(step["run"].strip(), "python3 scripts/qa/tests/test_qa_synthetic.py")
        self.assertFalse(step.get("continue-on-error", False))

    def test_vector_numerical_ci_is_hosted_read_only_and_scoped_to_pipeline_changes(self):
        doc = yaml.safe_load(VECTORS_CI.read_text(encoding="utf-8"))
        self.assertEqual(doc["permissions"], {"contents": "read"})
        self.assertEqual(doc["concurrency"], {"group": "vectors-performance-${{ github.ref }}", "cancel-in-progress": True})
        production = yaml.safe_load((WORKFLOWS / "build-library-vectors.yml").read_text())
        self.assertFalse(production["jobs"]["vectors"]["concurrency"]["cancel-in-progress"])
        self.assertNotEqual(doc["concurrency"]["group"], production["jobs"]["vectors"]["concurrency"]["group"])
        for trigger in ("push", "pull_request"):
            self.assertEqual(doc[True][trigger]["branches"], [TRUNK])
            paths = doc[True][trigger]["paths"]
            self.assertIn(".github/scripts/vectors/**", paths)
            self.assertIn(".github/workflows/vectors-performance-ci.yml", paths)
            self.assertIn(".github/workflows/build-library-index.yml", paths)
            self.assertIn(".github/workflows/build-library-vectors.yml", paths)
            self.assertNotIn("**", paths)
        for job in doc["jobs"].values():
            self.assertEqual(job["runs-on"], "ubuntu-latest")
            self.assertLessEqual(job["timeout-minutes"], 45)
        install = named_step(doc, "Install exact numerical dependencies")["run"]
        self.assertIn("torch==2.9.1 --index-url https://download.pytorch.org/whl/cpu", install)
        self.assertIn(". .github/scripts/vectors/pins.env", install)
        self.assertIn("pyyaml $PY_PINS", install)
        self.assertIn("zstd", install)

    def test_vector_job_environment_does_not_use_runner_context_before_runner_assignment(self):
        # GitHub rejects this workflow before any job starts if runner.temp is
        # used in jobs.<job_id>.env. Step-level contexts remain valid.
        doc = yaml.safe_load((WORKFLOWS / "build-library-vectors.yml").read_text())
        for name, job in doc["jobs"].items():
            for variable, value in job.get("env", {}).items():
                for expression in re.findall(r"\$\{\{(.*?)\}\}", str(value), re.S):
                    self.assertIsNone(re.search(r"\brunner\s*(?:\.|\[)", expression),
                                      f"jobs.{name}.env.{variable} uses unavailable runner context")

    def test_vector_bootstrap_exports_and_persists_metrics_before_measuring(self):
        doc = yaml.safe_load((WORKFLOWS / "build-library-vectors.yml").read_text())
        body = named_step(doc, "Bring the build machine to the pins")["run"]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            scripts = root / ".github/scripts/vectors"
            scripts.mkdir(parents=True)
            runtime = root / "runner temp with spaces"
            runtime.mkdir()
            log, exported = root / "fixture.json", root / "github env"
            (scripts / "pipeline_state.py").write_text(
                "import json,os,pathlib,subprocess,sys\n"
                "report=sys.argv[sys.argv.index('--report')+1]\n"
                "assert os.environ.get('VECTORS_METRICS') == report, 'metrics path was not exported'\n"
                "assert not pathlib.Path(report).exists(), 'stale metrics were not removed before measurement'\n"
                "assert ('VECTORS_METRICS='+report+'\\n') in pathlib.Path(os.environ['GITHUB_ENV']).read_text(), 'metrics path was not persisted before measurement'\n"
                "pathlib.Path(os.environ['FIXTURE_LOG']).write_text(json.dumps({'report':report,'phase':sys.argv[sys.argv.index('--name')+1]}))\n"
                "raise SystemExit(subprocess.run(sys.argv[sys.argv.index('--')+1:]).returncode)\n")
            (scripts / "bootstrap_runner.sh").write_text(
                '#!/usr/bin/env bash\nset -euo pipefail\n'
                '[ "$VECTORS_METRICS" = "$RUNNER_TEMP/vector-metrics.jsonl" ]\n'
                'exit "$FIXTURE_BOOTSTRAP_EXIT"\n')
            for expected in (0, 17):
                with self.subTest(bootstrap_exit=expected):
                    exported.write_text("")
                    metrics = runtime / "vector-metrics.jsonl"
                    metrics.write_text("stale prior attempt\n")
                    environment = {**os.environ, "RUNNER_TEMP": str(runtime), "GITHUB_ENV": str(exported),
                                   "FIXTURE_LOG": str(log), "FIXTURE_BOOTSTRAP_EXIT": str(expected)}
                    environment.pop("VECTORS_METRICS", None)
                    result = subprocess.run(["bash", "-c", body], cwd=root, env=environment,
                                            capture_output=True, text=True)
                    self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
                    self.assertEqual(json.loads(log.read_text()), {"report": str(metrics), "phase": "bootstrap"})
                    self.assertEqual(exported.read_text(), f"VECTORS_METRICS={metrics}\n")

    def test_vector_failure_summary_resolves_metrics_without_bootstrap_environment(self):
        doc = yaml.safe_load((WORKFLOWS / "build-library-vectors.yml").read_text())
        step = named_step(doc, "Summarize stage measurements")
        self.assertEqual(step["if"], "always()")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            scripts = root / ".github/scripts/vectors"
            scripts.mkdir(parents=True)
            log = root / "summary-args.json"
            (scripts / "metrics_summary.py").write_text(
                "import json,os,pathlib,sys\npathlib.Path(os.environ['FIXTURE_LOG']).write_text(json.dumps(sys.argv[1:]))\n")
            runtime = root / "runner temp with spaces"
            environment = {**os.environ, "RUNNER_TEMP": str(runtime), "RELEASE_TAG": "v30-fixture",
                           "GITHUB_STEP_SUMMARY": str(root / "step summary"), "FIXTURE_LOG": str(log)}
            environment.pop("VECTORS_METRICS", None)
            environment.pop("VECTORS_WORK_PATH", None)
            result = subprocess.run(["bash", "-c", step["run"]], cwd=root, env=environment,
                                    capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            arguments = json.loads(log.read_text())
            self.assertEqual(arguments[arguments.index("--metrics") + 1], str(runtime / "vector-metrics.jsonl"))

    def test_vector_discovery_gate_really_refuses_skips_failures_and_zero_tests(self):
        doc = yaml.safe_load(VECTORS_CI.read_text(encoding="utf-8"))
        body = named_step(doc, "Run every vector suite without numerical skips")["run"]
        self.assertEqual(body.strip(), "python .github/scripts/vectors/run_test_suites.py")
        runner = Path(__file__).parent / "vectors/run_test_suites.py"
        cases = {
            "pass": ("def test_ok(self): self.assertEqual(2 + 2, 4)", 0),
            "skip": ("@unittest.skip('dependency missing')\n    def test_skip(self): pass", 1),
            "failure": ("def test_failure(self): self.fail('broken contract')", 1),
            "empty": (None, 1),
            "spawn": ("def test_spawn(self):\n"
                      "        child = multiprocessing.get_context('spawn').Process(target=os.getpid)\n"
                      "        try:\n"
                      "            child.start()\n"
                      "            child.join(5)\n"
                      "            self.assertFalse(child.is_alive())\n"
                      "            self.assertEqual(child.exitcode, 0)\n"
                      "        finally:\n"
                      "            if child.is_alive(): child.terminate(); child.join(1)", 0),
            "unrun": ("def run(self, result=None): return result\n    def test_not_executed(self): pass", 1),
        }
        with tempfile.TemporaryDirectory() as tmp:
            for case, (method, expected) in cases.items():
                with self.subTest(case=case):
                    root = Path(tmp) / case
                    suites = root / ".github/scripts/vectors"
                    suites.mkdir(parents=True)
                    if method is not None:
                        (suites / "test_fixture.py").write_text(
                            "import multiprocessing, os, unittest\nclass Fixture(unittest.TestCase):\n    " + method + "\n")
                    # Execute the actual guarded file, so a spawned child can
                    # import __main__ without <stdin> or recursive discovery.
                    result = subprocess.run([sys.executable, str(runner), str(suites), "--verbosity", "0"],
                                            cwd=root, capture_output=True, text=True, timeout=15)
                    self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
                    self.assertIn("tests: vector pipeline", result.stdout)
                    final = [line for line in result.stdout.splitlines() if line.startswith("FINAL_GATE ")]
                    self.assertEqual(len(final), 1, result.stdout)
                    summary = json.loads(final[0].removeprefix("FINAL_GATE "))
                    self.assertEqual(summary["discovered"], 0 if case == "empty" else 1)
                    self.assertEqual(summary["tests"], 0 if case in ("empty", "unrun") else 1)
                    self.assertEqual(summary["skipped"], int(case == "skip"))

    def test_vector_rust_ci_tests_patched_sources_and_real_production_feature_sets(self):
        doc = yaml.safe_load(VECTORS_CI.read_text(encoding="utf-8"))
        job = doc["jobs"]["rust"]
        self.assertEqual(job["env"]["CARGO_BUILD_JOBS"], "2")
        self.assertEqual(job["env"]["CARGO_INCREMENTAL"], "0")
        step = named_step(doc, "Apply exact patches and test both dependency feature sets")["run"]
        self.assertEqual(step.strip(), "bash .github/scripts/vectors/ci_dependencies.sh")
        script = (Path(__file__).parent / "vectors/ci_dependencies.sh").read_text()
        self.assertLess(script.index('checkout -q "$revision"'), script.index('dependency_patches.py" apply'))
        self.assertLess(script.index('dependency_patches.py" apply'), script.index("cargo test"))
        self.assertIn("--locked --features mock-embedding", script)
        self.assertIn("--locked --features onnx-backend --bin otzaria-semantic-search", script)
        self.assertIn("--no-default-features --features sqlite-bundled,semantic-mock", script)
        self.assertIn("--features semantic --bin export_semantic_plan --bin validate_semantic_vectors", script)
        self.assertIn('refusing to replace existing dependency checkout', script)

    # ─── every workflow in the repository ──────────────────────────────────

    def test_no_run_script_approaches_the_max_expression_length(self):
        """Every `run:` script stays well under GitHub's 21,000-char ceiling.

        A `run:` script is one template expression, and GitHub refuses to LOAD
        a workflow whose expression exceeds 21,000 characters. Run 34195296928
        (commit 15ef349) never started a job: "Invalid workflow file:
        .github/workflows/manual-generate-release.yml — (Line: 1974, Col: 14):
        Exceeded max expression length 21000". "Produce + verify patch fan" had
        reached 22,592 characters and the relink wait 21,230; both moved into
        .github/scripts/. Nothing in the workflow file itself reports this — the
        error only appears when GitHub tries to load the file — so it is pinned
        here, with ~2,000 characters of headroom so one more paragraph of
        comment cannot walk a step over the cliff.
        """
        # parsed_workflows() globs *.yml; a *.yaml would escape the sweep.
        self.assertEqual(sorted(WORKFLOWS.glob("*.yaml")), [])
        self.assertLess(RUN_CEILING, EXPRESSION_CEILING)
        longest = ("", 0)
        checked = 0
        for name, doc in parsed_workflows():
            for job_name, _job, step in steps_of(doc):
                run = step.get("run")
                if not isinstance(run, str):
                    continue
                checked += 1
                where = (
                    f"{name}:{job_name} step "
                    f"{step.get('name') or step.get('id') or '<unnamed>'!r}"
                )
                if len(run) > longest[1]:
                    longest = (where, len(run))
                self.assertLess(
                    len(run),
                    RUN_CEILING,
                    f"{where} has a {len(run)}-character run: script; GitHub "
                    f"refuses the whole workflow at {EXPRESSION_CEILING}. Move a "
                    "cohesive block into .github/scripts/ and call or source it.",
                )
        self.assertGreater(checked, 0, f"no run: script found (longest {longest})")

    # ─── delta-real-diff-test.yml ──────────────────────────────────────────

    def lineage_pairing(self, lineage, metadata, tag, archive_sha):
        """Run the Otzaria step's lineage block for real against fixture files."""
        doc = yaml.safe_load(DELTA.read_text(encoding="utf-8"))
        body = named_step(doc, "Stage the Otzaria source")["run"]
        start = body.index('LINEAGE="${LINEAGES[0]}"\n')
        end = body.index('OTZARIA_EXTRACT_ROOT=$(dirname "$LINEAGE")')
        for tool in ("bash", "jq", "sha256sum"):
            self.assertIsNotNone(shutil.which(tool), f"{tool} is required")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "lineage.json").write_text(json.dumps(lineage), encoding="utf-8")
            (root / "meta.json").write_text(json.dumps(metadata), encoding="utf-8")
            script = (
                "set -euo pipefail\nLINEAGES=(\"$PWD/lineage.json\")\n"
                + body[start:end]
                + 'echo PAIRED\n'
            )
            return subprocess.run(
                ["bash", "-c", script], cwd=root, capture_output=True, text=True,
                env={"PATH": os.environ["PATH"],
                     "SEFARIA_TAG": tag,
                     "SEFARIA_METADATA": str(root / "meta.json"),
                     "SEFARIA_VERIFIED_ARCHIVE_SHA": archive_sha},
            )

    def test_delta_pairs_the_otzaria_lineage_with_the_staged_sefaria_export(self):
        # manual-generate-release.yml asserts this pairing; latest mode picks
        # SefariaExport and otzaria-library independently and must fail loudly.
        archive = {"sha256": "a" * 64, "size": 3, "parts": [{"name": "p", "size": 3, "sha256": "a" * 64}]}
        metadata = {"tag": "t1", "run_id": 7, "run_attempt": 1, "archive": archive}
        meta_sha = hashlib.sha256(json.dumps(metadata).encode()).hexdigest()
        good = {"sefaria": {"tag": "t1", "release_metadata_sha256": meta_sha,
                            "run_id": 7, "run_attempt": 1, "archive": archive}}
        ok = self.lineage_pairing(good, metadata, "t1", "a" * 64)
        self.assertEqual(ok.returncode, 0, ok.stderr + ok.stdout)
        self.assertIn("PAIRED", ok.stdout)
        cases = {
            "tag": (good, "t2", "a" * 64, "'t1'", "'t2'"),
            "archive digest": (good, "t1", "b" * 64, "'" + "a" * 64 + "'", "'" + "b" * 64 + "'"),
            "metadata digest": ({"sefaria": dict(good["sefaria"], release_metadata_sha256="c" * 64)},
                                "t1", "a" * 64, "'" + "c" * 64 + "'", "'" + meta_sha + "'"),
            "run id": ({"sefaria": dict(good["sefaria"], run_id=8)}, "t1", "a" * 64,
                       '"run_id":8', '"run_id":7'),
            "run attempt": ({"sefaria": dict(good["sefaria"], run_attempt=2)}, "t1", "a" * 64,
                            '"run_attempt":2', '"run_attempt":1'),
            "archive object": ({"sefaria": dict(good["sefaria"], archive=dict(archive, parts=[
                dict(archive["parts"][0], name="q")]))}, "t1", "a" * 64,
                '"name":"q"', '"name":"p"'),
        }
        for what, (lineage, tag, sha, lineage_value, staged_value) in cases.items():
            with self.subTest(what):
                bad = self.lineage_pairing(lineage, metadata, tag, sha)
                self.assertNotEqual(bad.returncode, 0, f"{what} mismatch passed")
                self.assertNotIn("PAIRED", bad.stdout)
                self.assertIn("::error::lineage", bad.stdout)
                self.assertIn(lineage_value, bad.stdout)
                self.assertIn(staged_value, bad.stdout)

    def test_delta_sefaria_step_exports_what_it_verified(self):
        doc = yaml.safe_load(DELTA.read_text(encoding="utf-8"))
        body = named_step(doc, "Stage the Sefaria export")["run"]
        self.assertIn('echo "SEFARIA_METADATA=$META"', body)
        self.assertIn('echo "SEFARIA_VERIFIED_ARCHIVE_SHA=$EXPECTED_SHA"', body)
        self.assertIn('echo "$EXPECTED_SHA  $INPUTS/sefaria-archive.tar.zst" | sha256sum -c -', body)
        # The pairing runs in both inputs_from modes.
        self.assertNotIn("if", named_step(doc, "Stage the Otzaria source"))

    def test_delta_can_pin_different_fordb_archives_for_each_build(self):
        doc = yaml.safe_load(DELTA.read_text(encoding="utf-8"))
        script = named_step(doc, "Stage the ForDB rules archive")["run"]
        v1 = named_step(doc, "Build v1 baseline with the production pipeline")["run"]
        v2 = named_step(doc, "Build v2 with the production pipeline")["run"]
        self.assertIn('-PforDbArchive="$FORDB_ARCHIVE"', v1)
        self.assertIn('-PforDbSha256="$FORDB_ARCHIVE_SHA"', v1)
        self.assertIn('-PforDbArchive="$FORDB_ARCHIVE_V2"', v2)
        self.assertIn('-PforDbSha256="$FORDB_ARCHIVE_SHA_V2"', v2)
        baseline = b"ForDB historical"
        candidate = b"ForDB with title_acronyms.txt"
        baseline_sha = hashlib.sha256(baseline).hexdigest()
        candidate_sha = hashlib.sha256(candidate).hexdigest()
        baseline_tag = "fordb-sha256-" + baseline_sha
        candidate_tag = "fordb-sha256-" + candidate_sha
        for override, corrupt in (("", False), (candidate_tag, False), (candidate_tag, True)):
            with self.subTest(override=override, corrupt=corrupt), tempfile.TemporaryDirectory() as tmp:
                root = Path(os.path.realpath(tmp))
                (root / "delta-inputs-1-1").mkdir()
                (root / baseline_tag).write_bytes(baseline)
                (root / candidate_tag).write_bytes(b"wrong bytes" if corrupt else candidate)
                gh = root / "gh"
                gh.write_text(
                    '#!/usr/bin/env bash\nset -euo pipefail\ncp "$RUNNER_TEMP/$3" "$9/$7"\n',
                    encoding="utf-8",
                )
                gh.chmod(0o755)
                env_file = root / "env"
                run = subprocess.run(
                    ["bash", "-c", script], cwd=root, capture_output=True, text=True,
                    env={**os.environ, "PATH": f"{root}{os.pathsep}{os.environ['PATH']}",
                         "GITHUB_RUN_ID": "1", "GITHUB_RUN_ATTEMPT": "1", "GITHUB_ENV": str(env_file),
                         "RUNNER_TEMP": tmp, "XDG_CACHE_HOME": tmp, "CANDIDATE_FORDB_TAG": override,
                         "FORDB_TAG": baseline_tag, "FORDB_ARCHIVE_SHA": baseline_sha},
                )
                if corrupt:
                    self.assertNotEqual(run.returncode, 0)
                    self.assertFalse(env_file.exists())
                    continue
                self.assertEqual(run.returncode, 0, run.stderr + run.stdout)
                staged = dict(line.split("=", 1) for line in env_file.read_text().splitlines())
                self.assertEqual(Path(staged["FORDB_ARCHIVE"]).read_bytes(), baseline)
                self.assertEqual(Path(staged["FORDB_ARCHIVE_V2"]).read_bytes(), candidate if override else baseline)
                self.assertEqual(staged["FORDB_ARCHIVE_SHA_V2"], candidate_sha if override else baseline_sha)

    COMPRESS_STEP = "Compress v1 + v2 line text (zstd dictionary)"
    FRAMES_STEP = "Verify both DBs hold only zstd frames of one dictionary"

    def test_delta_compresses_both_builds_before_the_patch(self):
        doc = yaml.safe_load(DELTA.read_text(encoding="utf-8"))
        names = [step.get("name") for _, _, step in steps_of(doc)]
        order = [names.index(n) for n in (
            "Build v2 with the production pipeline", "Verify v2 stamp",
            self.COMPRESS_STEP, self.FRAMES_STEP,
            "producePatchAndVerify (strict invariant)")]
        self.assertEqual(order, sorted(order))
        self.assertNotIn("if", named_step(doc, self.COMPRESS_STEP))
        body = named_step(doc, self.COMPRESS_STEP)["run"]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(os.path.realpath(tmp))
            stub = root / "gradle"
            stub.write_text('#!/usr/bin/env bash\nprintf "%s\\n" "$*" >> "$CALLS"\n', encoding="utf-8")
            stub.chmod(0o755)
            run = subprocess.run(
                ["bash", "-c", body], cwd=root, capture_output=True, text=True,
                env={"PATH": os.environ["PATH"], "GRADLE": str(stub), "CALLS": str(root / "calls")},
            )
            self.assertEqual(run.returncode, 0, run.stderr + run.stdout)
            calls = (root / "calls").read_text(encoding="utf-8").splitlines()
        self.assertEqual(calls, [
            f":generator-common:compressLineContent -PdbPath={root}/build/{db} --no-daemon --stacktrace"
            for db in ("seforim.db.v1", "seforim.db")
        ])

    def run_delta_step(self, step_name, root, workspace_version, selected_runner, has_selector=True):
        """Runs a step body against fake toolchains and a stub git; returns $GITHUB_ENV."""
        step = named_step(yaml.safe_load(DELTA.read_text(encoding="utf-8")), step_name)
        workspace = root / f"ws-{workspace_version}"
        (workspace / "gradle/wrapper").mkdir(parents=True, exist_ok=True)
        (workspace / "gradle/wrapper/gradle-wrapper.properties").write_text(
            "distributionUrl=https\\://services.gradle.org/distributions/"
            f"gradle-{workspace_version}-bin.zip\n", encoding="utf-8")
        shutil.rmtree(workspace / ".github", ignore_errors=True)
        if has_selector:
            (workspace / ".github/scripts").mkdir(parents=True)
            shutil.copy(Path(__file__).parent / "select_gradle_toolchain.sh",
                        workspace / ".github/scripts/select_gradle_toolchain.sh")
        stubs = root / "stubs"
        stubs.mkdir(exist_ok=True)
        (stubs / "git").write_text("#!/bin/sh\necho stub\n", encoding="utf-8")
        (stubs / "git").chmod(0o755)
        for version in ("9.1.0", "9.8.0"):
            gradle = root / f"tc/gradle-{version}/bin/gradle"
            gradle.parent.mkdir(parents=True, exist_ok=True)
            gradle.write_text(f"#!/bin/sh\necho 'Gradle {version}'\n", encoding="utf-8")
            gradle.chmod(0o755)
        (root / "temp").mkdir(exist_ok=True)
        env_file = root / "github_env"
        env_file.write_text("", encoding="utf-8")
        run = subprocess.run(
            ["bash", "-c", step["run"]], cwd=workspace, capture_output=True, text=True,
            env={"PATH": f"{stubs}:{os.environ['PATH']}", "GITHUB_ENV": str(env_file),
                 "GITHUB_WORKSPACE": str(workspace), "RUNNER_TEMP": str(root / "temp"),
                 "OTZARIA_GRADLE_TOOLCHAINS": str(root / "tc"), "SELECTED_RUNNER": selected_runner,
                 "BASELINE_REF": "base", "GITHUB_SHA": "head"},
        )
        self.assertEqual(run.returncode, 0, run.stderr + run.stdout)
        if selected_runner != "ARM64":
            self.assertEqual(step["env"]["SELECTED_RUNNER"], "${{ inputs.runner_selection }}")
        return env_file.read_text(encoding="utf-8").replace(str(root), "$ROOT")

    def test_delta_reselects_gradle_after_every_checkout(self):
        # AGP 8.12.3 (old trees) fails on Gradle 9.8; AGP 9.1.1 needs >= 9.3.1.
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(os.path.realpath(tmp))
            head = self.run_delta_step("Resolve the Gradle entry point", root, "9.8.0", "local")
            self.assertEqual(head, "GRADLE=$ROOT/tc/gradle-9.8.0/bin/gradle\n")
            # The baseline may lack the script; only the $RUNNER_TEMP copy runs from here on.
            base = self.run_delta_step(
                "Check out the baseline tree for v1", root, "9.1.0", "server-2", has_selector=False)
            self.assertEqual(base, "GRADLE=$ROOT/tc/gradle-9.1.0/bin/gradle\n")
            back = self.run_delta_step(
                "Restore the current tree for v2", root, "9.8.0", "local", has_selector=False)
            self.assertEqual(back, "GRADLE=$ROOT/tc/gradle-9.8.0/bin/gradle\n")
        with tempfile.TemporaryDirectory() as tmp:
            arm = self.run_delta_step("Resolve the Gradle entry point", Path(tmp), "9.8.0", "ARM64")
            self.assertEqual(arm, "GRADLE=./gradlew\n")

    def test_delta_durable_hosts_never_use_the_wrapper_or_a_path_gradle(self):
        doc = yaml.safe_load(DELTA.read_text(encoding="utf-8"))
        names = [step.get("name") for _, _, step in steps_of(doc)]
        self.assertNotIn("Verify durable Gradle 9.8.0 toolchain", names)
        for _, _, step in steps_of(doc):
            body = step.get("run") or ""
            self.assertIsNone(re.search(r"(^|[\s;(&|!])gradle\s", body, re.M), step.get("name"))
            if "uses" in step and "setup-gradle" in step["uses"]:
                self.assertEqual(step.get("if"), "inputs.runner_selection == 'ARM64'")

    def test_delta_callers_inherit_the_compressed_pipeline(self):
        # The dry run and the ARM button run this file, not their own copy.
        for caller in ("delta-pipeline-dryrun.yml", "delta-real-diff-arm.yml"):
            with self.subTest(caller):
                doc = yaml.safe_load((WORKFLOWS / caller).read_text(encoding="utf-8"))
                uses = [job.get("uses") for job in doc["jobs"].values()]
                self.assertEqual(uses, ["./.github/workflows/delta-real-diff-test.yml"])

    def frames_check(self, mutate=None, notes=False):
        """Run the frames step for real on two fixture DBs; [mutate] edits v2; [notes] adds schema-7 line_note."""
        doc = yaml.safe_load(DELTA.read_text(encoding="utf-8"))
        body = named_step(doc, self.FRAMES_STEP)["run"]
        for tool in ("bash", "sqlite3", "sha256sum"):
            self.assertIsNotNone(shutil.which(tool), f"{tool} is required")
        frame = b"\x28\xb5\x2f\xfd" + b"frame"
        with tempfile.TemporaryDirectory() as tmp:
            build = Path(tmp) / "build"
            build.mkdir()
            for name in ("seforim.db.v1", "seforim.db"):
                conn = sqlite3.connect(build / name)
                conn.executescript(
                    "CREATE TABLE zstd_dict (id INTEGER PRIMARY KEY, dict BLOB);"
                    "CREATE TABLE line_content (id INTEGER PRIMARY KEY, content TEXT);"
                    "CREATE TABLE version_line (versionId INTEGER, lineId INTEGER, content TEXT);")
                conn.execute("INSERT INTO zstd_dict VALUES (32768, ?)", (b"dict",))
                conn.executemany("INSERT INTO line_content VALUES (?, ?)", [(1, frame), (2, frame)])
                conn.executemany("INSERT INTO version_line VALUES (1, ?, ?)", [(1, None), (2, frame)])
                if notes:
                    conn.execute("CREATE TABLE line_note (lineId INTEGER, noteIndex INTEGER, body TEXT NOT NULL)")
                    conn.executemany("INSERT INTO line_note VALUES (?, 0, ?)", [(1, frame), (2, frame)])
                if mutate and name == "seforim.db":
                    mutate(conn)
                conn.commit()
                conn.close()
            return subprocess.run(
                ["bash", "-c", body], cwd=tmp, capture_output=True, text=True,
                env={"PATH": os.environ["PATH"]},
            )

    def test_delta_frames_step_accepts_two_compressed_dbs(self):
        ok = self.frames_check()
        self.assertEqual(ok.returncode, 0, ok.stderr + ok.stdout)
        self.assertIn("✓ build/seforim.db.v1: 2 line_content frames, dictionary 32768", ok.stdout)
        self.assertIn("✓ build/seforim.db: 2 line_content frames", ok.stdout)

    def test_delta_frames_step_refuses_what_the_patch_would_not_cover(self):
        cases = {
            "plain line": ("UPDATE line_content SET content = 'text' WHERE id = 2", "not zstd frames"),
            "plain edition line": ("UPDATE version_line SET content = 'text' WHERE lineId = 2", "not zstd frames"),
            "blob that is no frame": ("UPDATE line_content SET content = x'00010203' WHERE id = 1", "not zstd frames"),
            "other dictionary": ("UPDATE zstd_dict SET dict = x'00'", "different zstd dictionaries"),
            "two dictionaries": ("INSERT INTO zstd_dict VALUES (1, x'00')", "2 zstd_dict rows"),
            "no line rows": ("DELETE FROM line_content", "no line_content rows"),
        }
        for what, (sql, message) in cases.items():
            with self.subTest(what):
                bad = self.frames_check(lambda conn, sql=sql: conn.execute(sql))
                self.assertNotEqual(bad.returncode, 0, f"{what} passed")
                self.assertIn(message, bad.stdout)
        uncompressed = self.frames_check(lambda conn: conn.execute("DROP TABLE zstd_dict"))
        self.assertNotEqual(uncompressed.returncode, 0, "a DB without zstd_dict passed")

    def test_delta_frames_step_covers_schema_7_note_bodies(self):
        ok = self.frames_check(notes=True)
        self.assertEqual(ok.returncode, 0, ok.stderr + ok.stdout)
        bad = self.frames_check(lambda conn: conn.execute("UPDATE line_note SET body = 'text' WHERE lineId = 2"), notes=True)
        self.assertNotEqual(bad.returncode, 0, "a plain note body passed")
        self.assertIn("1 line_note bodies that are not zstd frames", bad.stdout)

    # ─── every hosted job in the repository ────────────────────────────────

    def test_self_hosted_exemptions_name_jobs_that_have_steps(self):
        # A `uses:` caller has no steps, so its exemption would silently exempt nothing.
        docs = dict(parsed_workflows())
        checked = 0
        for name, job_name in sorted(SELF_HOSTED_JOBS):
            checked += 1
            with self.subTest(f"{name}:{job_name}"):
                self.assertIn(name, docs)
                job = (docs[name].get("jobs") or {}).get(job_name)
                self.assertIsNotNone(job, f"{name} has no job {job_name!r}")
                self.assertTrue(job.get("steps"), f"{name}:{job_name} has no steps")
        self.assertEqual(checked, len(SELF_HOSTED_JOBS))
        self.assertGreater(checked, 0)

    def test_hosted_jobs_use_action_majors_that_run_on_node_24(self):
        checked = 0
        for name, doc in parsed_workflows():
            for job_name, job, step in steps_of(doc):
                self_hosted = (name, job_name) in SELF_HOSTED_JOBS
                self.assertEqual(
                    self_hosted,
                    job.get("runs-on") not in HOSTED_RUNNERS,
                    f"{name}:{job_name} changed runner class",
                )
                if (name, job_name) == ("build-library-vectors.yml", "gate"):
                    self.assertNotIn("uses", step, "mixed-runner gate must stay shell-only")
                if self_hosted:
                    continue
                action, major = action_major(step.get("uses"))
                if action not in NODE24_MAJOR:
                    continue
                checked += 1
                self.assertGreaterEqual(
                    major,
                    NODE24_MAJOR[action],
                    f"{name}:{job_name} pins {action}@v{major}, still Node 20",
                )
        self.assertGreater(checked, 0)


if __name__ == "__main__":
    unittest.main()
