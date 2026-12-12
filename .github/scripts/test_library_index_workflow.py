"""Contract tests for build-library-index.yml.

The library search index used to be rebuilt inside every Otzaria/otzaria
release build — 118 minutes of the 130-minute `Linux full x86_64` job of run
34779834547, with two further jobs waiting on it — although it is a pure
function of seforim.db and of the search engine. It is now built once per
database release, here, and stored on that release.

Two properties are load-bearing and invisible in a green run, so they are
pinned here:

  * this must never sit on the database release's critical path, and must never
    start on one of the per-build releases the pipeline publishes while the
    database build is still running;
  * the stored index must stay platform-neutral, which holds only while the
    bundled PDFs are kept out of it (a PDF's index key is its own absolute
    path, so indexing one on a runner would bake a runner path into an archive
    that Windows, macOS and Android clients consume).

Assertions read the parsed workflow, not its comment text.
"""

import contextlib
import hashlib
import importlib.util
import io
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

try:  # PyYAML ships with the ubuntu-latest image these jobs run on.
    import yaml
except ImportError:  # pragma: no cover - only on a runner without PyYAML
    yaml = None

SCRIPTS = Path(__file__).parent
WORKFLOWS = SCRIPTS.parent / "workflows"
INDEX = WORKFLOWS / "build-library-index.yml"
RELEASE = WORKFLOWS / "manual-generate-release.yml"
SPLIT = SCRIPTS / "split_release_asset.sh"
BOUNDED = SCRIPTS / "bounded_docker_run.sh"
EXTRACT = SCRIPTS / "extract_app_build_steps.py"
NOTE_ENGINE = SCRIPTS / "check_note_body_engine.py"
SLOTS = SCRIPTS / "library_index_slots.py"
APP_IDENTITY = SCRIPTS / "app_index_identity.py"
ORT_NUGET = SCRIPTS / "onnxruntime_from_nuget.py"

# manual-generate-release.yml composes the tag as v<dbVersion>-<utcTimestamp>
# ("Compute release tag"); the snapshot and hand-off releases it also publishes
# are named lines-snapshot-sha256-* and pipeline-result-*.
DATABASE_TAG = re.compile(r"^v[0-9]+-[0-9]{14}$")


def steps_of(job):
    return job.get("steps") or []


def body(job):
    return "\n".join(step["run"] for step in steps_of(job) if "run" in step)


def executed(job):
    """The job's shell, with comment lines removed."""
    return "\n".join(
        line for line in body(job).splitlines()
        if not line.lstrip().startswith("#")
    )


def commands(job):
    """One entry per logical shell command: `\\` continuations joined."""
    joined, pending = [], ""
    for line in executed(job).splitlines():
        stripped = line.strip()
        if stripped.endswith("\\"):
            pending += stripped[:-1].rstrip() + " "
            continue
        joined.append((pending + stripped).strip())
        pending = ""
    if pending:
        joined.append(pending.strip())
    return [c for c in joined if c]


@unittest.skipIf(yaml is None, "PyYAML unavailable on this runner")
class LibraryIndexWorkflowTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.text = INDEX.read_text(encoding="utf-8")
        cls.doc = yaml.safe_load(cls.text)
        cls.gate = cls.doc["jobs"]["gate"]
        cls.index = cls.doc["jobs"]["index"]
        cls.promote = cls.doc["jobs"]["promote"]
        cls.release = yaml.safe_load(RELEASE.read_text(encoding="utf-8"))
        cls.bounded = BOUNDED.read_text(encoding="utf-8")

    # ─── when it runs ──────────────────────────────────────────────────────

    def test_it_starts_only_after_a_release_is_already_public(self):
        triggers = self.doc[True]  # YAML 1.1 reads a bare `on:` key as True
        self.assertEqual(triggers["release"], {"types": ["published"]})
        # `created` fires on a draft and `prereleased` would double up with
        # `published`; either would put this on the release's critical path.
        self.assertEqual(set(triggers), {"release", "workflow_dispatch"})

    def test_the_gate_admits_database_releases_and_nothing_else(self):
        gate = body(self.gate)
        pattern = re.search(r"grep -Eq '(\^v.*\$)'", gate)
        self.assertIsNotNone(pattern, "the gate no longer matches a tag pattern")
        self.assertEqual(pattern.group(1), DATABASE_TAG.pattern)
        for accepted in ("v1-20260910220310", "v28-20260910220310"):
            self.assertRegex(accepted, DATABASE_TAG)
        for refused in (
            "lines-snapshot-sha256-" + "a" * 40,
            "pipeline-result-run-34535234412-1",
            "v28",
            "fordb-latest",
        ):
            self.assertNotRegex(refused, DATABASE_TAG)

    def test_the_heavy_job_runs_only_behind_the_gate(self):
        self.assertEqual(self.index["needs"], "gate")
        # Only a run whose index is not stored yet holds the database runner.
        self.assertEqual(self.index["if"], "needs.gate.outputs.action == 'build'")
        self.assertEqual(self.promote["needs"], "gate")
        self.assertEqual(self.promote["if"], "needs.gate.outputs.action == 'promote'")
        self.assertEqual(self.gate["runs-on"], "ubuntu-latest")
        self.assertEqual(self.promote["runs-on"], "ubuntu-latest")
        for name in ("Checkout SeforimLibrary", "Resolve the application revision to build",
                     "Choose the build recipe of that revision", "Decide whether the index is stored already",
                     "Record the release, revision and channel of this run", "Upload the record of this run"):
            step = next(s for s in steps_of(self.gate) if s.get("name") == name)
            self.assertEqual(step["if"], "steps.classify.outputs.proceed == 'true'", name)

    def test_a_mistyped_manual_tag_fails_instead_of_skipping(self):
        # A dispatch that silently decided "not a database release" would
        # report a green check over an index that was never built.
        self.assertIn(
            "::error::release_tag '$TAG' is not a database release tag",
            body(self.gate),
        )

    def test_a_queued_run_is_never_cancelled_or_superseded(self):
        concurrency = self.doc["concurrency"]
        self.assertEqual(concurrency["cancel-in-progress"], False)
        # GitHub keeps ONE pending run per group by default: a third release
        # would supersede the second, leaving that release with no index and
        # every later application build failing on it. Same durable queue the
        # release build uses.
        self.assertEqual(concurrency["queue"], "max")
        self.assertEqual(
            concurrency["queue"], self.release["concurrency"]["queue"]
        )

    # ─── where it runs ─────────────────────────────────────────────────────

    def test_it_offers_the_same_three_servers_as_the_database_build(self):
        choice = self.doc[True]["workflow_dispatch"]["inputs"]["runner_selection"]
        self.assertEqual(choice["default"], "local")
        self.assertEqual(choice["options"], ["local", "ARM64", "server-2"])
        # Same label sets, so "the machine the database was built on" means the
        # same machine in both workflows.
        release_runs_on = self.release["jobs"]["build-and-release"]["runs-on"]
        for labels in ("otzaria-db", "self-hosted", "ARM64", "server-2"):
            self.assertIn(labels, release_runs_on)
            self.assertIn(labels, body(self.gate))

    def test_the_index_job_resolves_its_runner_from_the_gate(self):
        self.assertEqual(
            self.index["runs-on"], "${{ fromJSON(needs.gate.outputs.runner_labels) }}"
        )

    def test_it_refuses_to_start_without_docker_or_disk(self):
        preflight = body(self.index)
        self.assertIn("::error::docker is required on this runner", preflight)
        self.assertIn("Refusing to start.", preflight)

    # ─── what it produces ──────────────────────────────────────────────────

    def test_the_catalogue_tree_matches_what_the_application_will_compute(self):
        run = body(self.index)
        # catalogueOrder is a POSITION in the whole tree and is baked into every
        # document id, while the application's staleness check compares only
        # kCatalogueOrderRevision — so a tree missing the bundled volumes ships
        # a silently mis-ordered index. They are laid down but never indexed
        # (IndexingRepository.isIndexableBook excludes them since 9b67127).
        self.assertIn("talmud_bavli_latest.tar.zst", run)
        self.assertIn("::error::books/תלמוד בבלי is missing", run)
        self.assertIn("::error::books/seforim.db is missing", run)
        # What is pinned is the volume NAME SET, not the archive bytes: names
        # decide the order, so a re-scan of the same tractates must not fail a
        # build and a changed set must. The two sides compare digests of the
        # same pipeline, so it has to appear here verbatim.
        self.assertIn("talmudVolumesDigest: $talmudVolumesDigest", run)
        pipeline = r"tar -tf - | sed 's#.*/##' | grep -i '\.pdf$'"
        self.assertIn(pipeline, run)
        self.assertIn("LC_ALL=C sort -u", run)
        # ...and the names in the archive are proved against what landed on
        # disk, which is the only thing that catches an extraction the
        # application would never see.
        self.assertIn('cmp -s "$WORK/volumes.txt" "$WORK/volumes-on-disk.txt"', run)
        # isTalmudBavliInstallInProgress hides the whole directory when .version
        # reads 'installing'; writing the digest makes that unreachable.
        self.assertIn('> "$WORK/books/תלמוד בבלי/.version"', run)
        self.assertIn("talmudBavliSha256: $talmudBavliSha256", run)

    def test_optional_vector_catalog_is_produced_before_provenance_and_uploaded_with_inputs(self):
        steps = steps_of(self.index)
        names = [step.get("name") for step in steps]
        catalog = names.index("Prepare an authenticated vector source catalog when available")
        package = names.index("Pack, describe and split the index")
        upload = names.index("Attach the index to the library release")
        self.assertLess(catalog, package)
        self.assertLess(package, upload)
        self.assertEqual(steps[catalog]["run"], 'bash .github/scripts/vectors/index_handoff.sh catalog "$WORK" "$RELEASE_TAG"')
        pack = steps[package]["run"]
        self.assertIn('--slurpfile sourceCatalog "$WORK/vector-catalog-metadata.json"', pack)
        self.assertIn('} + $sourceCatalog[0]', pack)
        self.assertIn('seforimDbUncompressedBytes: $seforimDbUncompressedBytes', pack)
        self.assertIn('$(stat -c %s "$WORK/books/seforim.db")', pack)
        self.assertIn('schemaVersion: 1', pack)
        self.assertIn('"$WORK/parts"/*', steps[upload]["run"])

    def test_verified_local_vector_handoff_runs_after_upload_before_cleanup(self):
        steps = steps_of(self.index)
        names = [step.get("name") for step in steps]
        uploaded = names.index("Attach the index to the library release")
        retained = names.index("Retain verified local inputs for the vector build")
        cleaned = names.index("Release the work directory")
        self.assertLess(uploaded, retained)
        self.assertLess(retained, cleaned)
        self.assertEqual(steps[retained]["run"], 'bash .github/scripts/vectors/index_handoff.sh publish "$WORK" "$RELEASE_TAG"')
        self.assertEqual(steps[cleaned]["if"], "always()")
        # The producer may be absent; the helper owns optional local acceleration.
        # An index runner does not bootstrap a separate Rust/GPU environment.
        self.assertNotIn("bootstrap_runner.sh", body(self.index))

    def test_the_display_is_brought_up_on_an_observable_condition(self):
        # Comments are stripped: this asserts on what runs, and the step's
        # comments name the wrapper they exist to explain the absence of.
        run = executed(self.index)
        # xvfb-run blocks in `wait` for a SIGUSR1 from Xvfb and has no ceiling
        # of its own, so when that signal does not arrive it is silent forever:
        # runs 34845248197 (2h06m), 34871116986 (2h07m) and 34886226177 (killed
        # at 150s) all died that way, while the identical command exited 0 in a
        # second in probe run 34885339600. Intermittent and unobservable is the
        # one thing this step may not be, so the wrapper is gone and the
        # display is waited for on its socket.
        self.assertNotIn("xvfb-run", run)
        self.assertIn("Xvfb :99 -screen 0 1280x1024x24 -nolisten tcp", run)
        self.assertIn("[ -e /tmp/.X11-unix/X99 ] && break", run)
        self.assertIn("export DISPLAY=:99", run)
        # A dead Xvfb must end the wait at once rather than burn the full 20s,
        # and either way its own log is what the failure prints.
        self.assertIn('kill -0 "$xvfb"', run)
        self.assertIn("cat /tmp/xvfb.log", run)
        # Nothing may be retried or guessed around it.
        self.assertNotIn("SERVERNUM", run)

    def test_every_command_that_can_stall_carries_a_bound(self):
        # The hang this job had was in a container, but it is not the only
        # place one can happen: `docker build` resolves an image and installs
        # ~40 packages over the network, and the downloads and the upload move
        # gigabytes. A socket that stays open without transferring hangs any of
        # them for as long as the job's own ceiling allows, silently.
        run = executed(self.index)
        stallers = (
            "docker build",
            "docker run",
            "gh release download",
            "gh release upload",
        )
        for command in commands(self.index):
            for staller in stallers:
                if command.startswith(staller):
                    self.fail(f"unbounded: {command}")
        for staller in stallers:
            self.assertIn(staller, run + self.bounded, f"{staller} vanished from the job")
        # Every container goes through the one helper that bounds it.
        self.assertIn('timeout --kill-after=60 "$bound" docker run', self.bounded)
        self.assertNotRegex(run, r"(?m)^\s*docker run")
        # The gate's reads of both repositories are bounded one by one.
        gate = executed(self.gate)
        reads = [line for line in gate.splitlines() if "gh api " in line]
        self.assertGreaterEqual(len(reads), 8)
        for line in reads:
            self.assertIn("timeout --kill-after=30 5m gh api", line)
        self.assertIn("timeout --kill-after=60 25m python3 .github/scripts/library_index_slots.py promote",
                      executed(self.promote))
        # curl's --retry does not fire for a connection that stays open and
        # stops transferring; only a speed floor ends that.
        self.assertIn("--speed-limit", run)
        self.assertIn("--speed-time", run)
        # zstd -19 over the whole index, and the packing it feeds.
        self.assertIn("timeout --kill-after=60 180m bash -c", run)

    def test_a_degraded_index_is_reported_but_never_refused(self):
        # It used to be a hard bound at 8. Runs 34977132429 (67 -> 10) and
        # 34978573727 (194 -> 8) came out differently on byte-identical
        # inputs — multi-threaded indexing decides the shape optimize is
        # handed — so the bound failed builds at random over a difference in
        # search speed, not in correctness. Owner's decision: report it.
        run = executed(self.index)
        self.assertIn("segments in", run)
        self.assertNotIn('exit 1', run.split("SEGMENTS=")[1].split("INDEX_SEGMENTS")[0])
        self.assertIn('::warning::the index came out in $SEGMENTS segments', run)
        # An absent optimize line must still say so, and must still leave the
        # provenance with something jq can serialise rather than an empty
        # --argjson, which would take the run down two steps later.
        self.assertIn('SEGMENTS=null', run)
        self.assertIn('::warning::the build printed no optimize line', run)
        # grep would exit 1 on no match and, under pipefail, kill the step
        # before either message could be printed.
        self.assertNotIn("SEGMENTS=$(grep", run)
        # The count is the only durable record left, so it has to ship.
        self.assertIn("indexSegments: $indexSegments", body(self.index))

    def test_a_stalled_optimize_reports_the_shape_it_stalled_on(self):
        # The count alone cannot say whether the merges optimize declined were
        # six segments worth four megabytes between them or three worth a
        # gigabyte each — which is the difference between a selector that is
        # too timid and one that is correctly protecting the index. With the
        # bound gone this listing is the only evidence a build leaves behind.
        run = executed(self.index)
        self.assertIn("segment sizes on disk", run)
        self.assertIn("-printf '%f %s", run)
        # Run 34978573727 printed eleven rows for eight segments: two sidecars
        # and an empty-named row from the .tantivy lock files. A segment id is
        # thirty-two hex characters; nothing else in that directory is.
        self.assertIn("length($1) == 32 && $1 ~ /^[0-9a-f]+$/", run)
        self.assertNotIn("! -name 'meta.json'", run)

    def test_a_long_transfer_reports_what_it_is_doing(self):
        # Step 9 of run 34893800787 took 40 minutes against 6 in the green run
        # and printed nothing at all until it was over, so a legitimately slow
        # phase could not be told from a hung one and the run was cancelled on
        # a wrong reading. gh and zstd are both silent; the growth report is
        # the only evidence either is still moving bytes.
        run = executed(self.index)
        self.assertIn("watch_growth downloading", run)
        self.assertIn("watch_growth expanding", run)
        self.assertIn("while sleep 30; do", run)
        self.assertIn("workspace apparent size", run)
        self.assertIn("not network throughput", run)
        self.assertNotIn("$rate KiB/s", run)
        # A reporter that outlived its step would keep writing into the next.
        self.assertIn(
            """trap 'kill "${WATCH:-}" 2>/dev/null || true' EXIT""", run
        )

    def test_a_silent_hang_is_impossible(self):
        # A bound without --kill-after is not a bound here: plain `timeout`
        # SIGTERMs the docker client, which forwards it and waits on a
        # container that is not listening. `timeout 120` on the preflight of
        # run 34871116986 did exactly that and never fired; with --kill-after
        # the same preflight failed loudly at 150s in run 34886226177.
        run = executed(self.index)
        bounds = re.findall(
            r"^\s*(?:\w+=\$\()?timeout([^\n]*?) (?:docker|gh|bash|grep)",
            run + "\n" + self.bounded, re.M,
        )
        self.assertTrue(bounds, "nothing is bounded any more")
        for bound in bounds:
            self.assertIn("--kill-after", bound, f"unbounded: timeout{bound}")
        # And the bound must reach the container, not only the client that
        # spoke to it: SIGTERM is swallowed by PID 1 and the SIGKILL that
        # follows cannot be proxied, so the container outlives the step.
        self.assertIn("--cidfile", self.bounded)
        self.assertIn("docker rm -f", self.bounded)
        self.assertEqual(run.count(". .github/scripts/bounded_docker_run.sh"), 2)
        self.assertIn("build-release-index --help", run)
        self.assertLessEqual(self.index["timeout-minutes"], 180)

    def test_the_container_runs_the_way_the_application_build_runs_it(self):
        run = body(self.index)
        # build_linux runs this binary in this image as root. An unmapped uid
        # with no /etc/passwd entry is an unproven deviation, so the index is
        # produced as root and the tree handed back afterwards.
        self.assertNotIn("--user", run)
        self.assertIn('sudo chown -R "$(id -u):$(id -g)" "$WORK"', run)
        # A tag plus docker's layer cache would otherwise freeze the image on
        # whatever the first build produced, differently on each runner.
        self.assertIn("docker build --pull", run)
        # The external catalogue is a separate screen and no part of the tree.
        self.assertNotIn("otzar-HB_catalog", run)

    def test_the_application_is_built_for_the_runner_architecture(self):
        # An x86_64 build on the ARM host is an exec format error; it is built
        # natively, so the gate has no architecture left to choose.
        run = body(self.index)
        self.assertIn('case "$(uname -m)" in', run)
        self.assertNotIn("raw_artifact", self.text)
        self.assertNotIn("RAW_ARTIFACT", self.text)

    def test_the_application_is_built_from_an_exact_revision(self):
        # No dependency on the application's CI artifacts: its source is built here.
        inputs = self.doc[True]["workflow_dispatch"]["inputs"]
        # Kept for the application's own auto-dispatch, which sends it (a 422 otherwise).
        self.assertEqual(inputs["otzaria_run_id"]["default"], "")
        self.assertEqual(inputs["otzaria_ref"]["default"], "")
        self.assertIn("release-triggered run builds", inputs["otzaria_ref"]["description"])
        self.assertIn("releases/latest", inputs["otzaria_ref"]["description"])
        # Empty means the latest database release; the application dispatches without one.
        self.assertEqual((inputs["release_tag"]["required"], inputs["release_tag"]["default"]), (False, ""))
        gate = executed(self.gate)
        self.assertNotIn('REF="${REF:-dev}"', gate)
        self.assertIn('REF="$RELEASE"', gate)
        self.assertIn('gh api "repos/$OTZARIA_REPO/releases/latest"', gate)
        run = executed(self.index)
        self.assertNotIn("gh run download", run)
        self.assertIn('fetch --depth 1 --no-tags', run)
        self.assertIn('rev-parse HEAD)" = "$OTZARIA_SHA"', run)
        self.assertEqual(self.index["env"]["OTZARIA_SHA"], "${{ needs.gate.outputs.otzaria_sha }}")
        # The build replays the checked-out workflow's own steps.
        self.assertIn("/scripts/extract_app_build_steps.py", run)
        self.assertIn(".github/workflows/build-and-announce.yml", run)
        # The vectors parse this title; it must stay `library-index <tag>`.
        self.assertEqual(self.doc["run-name"],
                         "library-index ${{ github.event.release.tag_name || inputs.release_tag }}")

    RELEASED_TARGET, RELEASED_TAG_SHA, RELEASE = "4" * 40, "5" * 40, "0.9.98.3+809"

    def resolve(self, ref="", run_id="", run=None, branches=None, commits=None, latest=True):
        """Run the gate's resolve step against a fake `gh`; returns (rc, outputs, log)."""
        step = [s for s in steps_of(self.gate)
                if s.get("name") == "Resolve the application revision to build"][0]
        release = latest if isinstance(latest, dict) else (
            {"tag_name": self.RELEASE, "target_commitish": self.RELEASED_TARGET} if latest else None)
        commits = {"0.9.98.3%2B809": self.RELEASED_TAG_SHA, **(commits or {})}
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            (tmp / "fixtures.json").write_text(json.dumps(
                {"run": run, "branches": branches or {}, "commits": commits, "latest": release}))
            fake = tmp / "gh"
            fake.write_text(f"""#!{sys.executable}
import json, sys
f = json.load(open({str(tmp / "fixtures.json")!r}))
path = sys.argv[2]
if path.endswith("/releases/latest") and f["latest"] is not None:
    print(json.dumps(f["latest"])); sys.exit(0)
if "/actions/runs/" in path and f["run"] is not None:
    print(json.dumps(f["run"])); sys.exit(0)
for kind, key in (("/branches/", "branches"), ("/commits/", "commits")):
    if kind in path and path.split(kind, 1)[1] in f[key]:
        print(f[key][path.split(kind, 1)[1]]); sys.exit(0)
sys.exit(1)
""")
            fake.chmod(fake.stat().st_mode | stat.S_IEXEC)
            out = tmp / "out"
            out.write_text("")
            env = dict(os.environ, PATH=f"{tmp}:{os.environ['PATH']}", RUNNER_TEMP=str(tmp),
                       GITHUB_OUTPUT=str(out), OTZARIA_REPO="Otzaria/otzaria",
                       OTZARIA_REF_INPUT=ref, OTZARIA_RUN_ID=run_id)
            done = subprocess.run(["bash", "-c", step["run"]], env=env,
                                  capture_output=True, text=True)
            outputs = dict(line.split("=", 1) for line in out.read_text().splitlines())
            return done.returncode, outputs, done.stdout + done.stderr

    def candidate(self, sha, ref):
        return {"sha": sha, "ref": ref, "channel": "candidate", "release_tag": "",
                "released_shas": f"{self.RELEASED_TARGET} {self.RELEASED_TAG_SHA}"}

    def released(self, sha, ref):
        return dict(self.candidate(sha, ref), channel="released", release_tag=self.RELEASE)

    def test_a_pinned_run_builds_exactly_its_commit_or_fails(self):
        sha, other = "a" * 40, "b" * 40
        run = {"head_sha": sha, "head_branch": "dev",
               "head_repository": {"full_name": "Otzaria/otzaria"}}
        # The application's own dispatch: run id plus its branch. Not released: a candidate.
        rc, out, _ = self.resolve(ref="dev", run_id="42", run=run)
        self.assertEqual((rc, out), (0, self.candidate(sha, "dev")))
        self.assertEqual(self.resolve(run_id="42", run=run)[1], self.candidate(sha, "dev"))
        self.assertEqual(self.resolve(ref=sha, run_id="42", run=run)[1]["sha"], sha)
        for ref in ("main", other):
            rc, _, log = self.resolve(ref=ref, run_id="42", run=run)
            self.assertEqual(rc, 1, ref)
            self.assertIn("::error::run 42 built", log)
        fork = dict(run, head_repository={"full_name": "someone/otzaria"})
        self.assertIn("not Otzaria/otzaria", self.resolve(run_id="42", run=fork)[2])
        self.assertEqual(self.resolve(run_id="4x2", run=run)[0], 1)
        self.assertEqual(self.resolve(run_id="42")[0], 1)
        # The run of the released build is the released application.
        built = dict(run, head_sha=self.RELEASED_TARGET)
        self.assertEqual(self.resolve(ref="dev", run_id="7", run=built)[1],
                         self.released(self.RELEASED_TARGET, "dev"))

    def test_without_a_run_the_ref_is_resolved_exactly(self):
        sha = "c" * 40
        self.assertEqual(self.resolve(ref="dev", branches={"dev": sha})[1], self.candidate(sha, "dev"))
        self.assertEqual(self.resolve(ref=sha, commits={sha: sha})[1]["sha"], sha)
        self.assertEqual(self.resolve(ref="nope", branches={"dev": sha})[0], 1)
        self.assertEqual(self.resolve(ref="bad ref$")[0], 1)
        self.assertEqual(self.resolve(ref="a;b")[0], 1)
        # A release tag, `+` and all, through the commits endpoint, URL-encoded.
        self.assertEqual(self.resolve(ref=self.RELEASE)[1],
                         self.released(self.RELEASED_TAG_SHA, self.RELEASE))
        self.assertEqual(self.resolve(ref="0.9.98.2+807", commits={"0.9.98.2%2B807": sha})[1],
                         self.candidate(sha, "0.9.98.2+807"))
        # Either released revision is released.
        self.assertEqual(self.resolve(ref=self.RELEASED_TARGET, commits={self.RELEASED_TARGET: self.RELEASED_TARGET})[1],
                         self.released(self.RELEASED_TARGET, self.RELEASED_TARGET))

    def test_by_default_the_released_application_is_built_never_dev(self):
        # Empty otzaria_ref (every release-triggered run): the build commit of releases/latest.
        rc, out, log = self.resolve(branches={"dev": "c" * 40})
        self.assertEqual((rc, out), (0, self.released(self.RELEASED_TARGET, self.RELEASE)), log)
        # A release whose target_commitish is a branch name: the commit its tag names.
        latest = {"tag_name": self.RELEASE, "target_commitish": "dev"}
        rc, out, _ = self.resolve(latest=latest)
        self.assertEqual(out, dict(self.released(self.RELEASED_TAG_SHA, self.RELEASE),
                                   released_shas=self.RELEASED_TAG_SHA))
        # Without the released application nothing can be classified: refused, never dev.
        rc, out, log = self.resolve(latest=False, branches={"dev": "c" * 40})
        self.assertEqual(rc, 1)
        self.assertIn("which revision is released is unknown", log)

    def test_the_builder_image_pins_its_toolchain(self):
        env = self.index["env"]
        for key in ("RUSTUP_SHA256_X86_64", "RUSTUP_SHA256_AARCH64"):
            self.assertRegex(env[key], r"^[0-9a-f]{64}$", key)
        for key in ("RUST_VERSION", "RUSTUP_VERSION"):
            self.assertRegex(env[key], r"^[0-9]+\.[0-9]+\.[0-9]+$", key)
        # Flutter and WPE are no single set any more: each recipe pins its own.
        x = self.extractor()
        for name, recipe in x.RECIPES.items():
            pins = recipe["pins"]
            for key in ("FLUTTER_COMMIT", "FLUTTER_BASE_COMMIT"):
                if key in pins:
                    self.assertRegex(pins[key], r"^[0-9a-f]{40}$", (name, key))
            if "FLUTTER_REPOSITORY" in pins:
                self.assertRegex(pins["FLUTTER_REPOSITORY"], r"^https://github\.com/[^/]+/flutter\.git$")
            for key in ("FLUTTER_SHA256_X86_64", "WPE_SHA256_X86_64", "WPE_SHA256_AARCH64"):
                if key in pins:
                    self.assertRegex(pins[key], r"^[0-9a-f]{64}$", (name, key))
            for key in ("FLUTTER_VERSION", "WPE_VERSION"):
                self.assertRegex(pins[key], r"^[0-9]+\.[0-9]+\.[0-9]+$", (name, key))
        run = body(self.index)
        # cargokit runs `rustup run stable`; anything but the pinned toolchain
        # under that name would make it download whatever stable is today.
        self.assertIn('"$RUSTUP_HOME/toolchains/stable-$APP_ARCH-unknown-linux-gnu"', run)
        # rustup, WPE, and the stock Flutter archive.
        self.assertEqual(run.count("sha256sum -c -"), 3)

    def test_the_toolchain_pins_are_the_gate_outputs_of_the_revision_recipe(self):
        # No global pin set: each one comes from the recipe the revision names, through the gate.
        x = self.extractor()
        env = self.index["env"]
        outputs = self.gate["outputs"]
        self.assertEqual(env["RECIPE"], "${{ needs.gate.outputs.recipe }}")
        self.assertEqual(outputs["recipe"], "${{ steps.recipe.outputs.RECIPE }}")
        self.assertEqual(env["BUILDER_IMAGE"], "otzaria-index-builder:bookworm-3-${{ needs.gate.outputs.recipe }}")
        for key in x.PIN_KEYS:
            self.assertEqual(env[key], "${{ needs.gate.outputs.%s }}" % key.lower(), key)
            self.assertEqual(outputs[key.lower()], "${{ steps.recipe.outputs.%s }}" % key, key)
        recipe = next(s for s in steps_of(self.gate) if s.get("name") == "Choose the build recipe of that revision")
        self.assertEqual(recipe["id"], "recipe")
        self.assertIn('extract_app_build_steps.py --recipe "$app/.github/workflows/build-and-announce.yml"',
                      recipe["run"])
        self.assertIn('contents/.github/workflows/build-and-announce.yml?ref=$OTZARIA_SHA', recipe["run"])

    def test_the_recipe_is_read_from_the_revision_workflow(self):
        x = self.extractor()
        for name in x.RECIPES:
            job = self.synthetic_job(x, name)
            with tempfile.TemporaryDirectory() as tmp:
                workflow = Path(tmp) / "app/.github/workflows/build-and-announce.yml"
                workflow.parent.mkdir(parents=True)
                workflow.write_text(yaml.safe_dump({"jobs": {"build_linux": job}}))
                done = subprocess.run([sys.executable, str(EXTRACT), "--recipe", str(workflow)],
                                      capture_output=True, text=True)
                self.assertEqual(done.returncode, 0, done.stderr)
                printed = dict(line.split("=", 1) for line in done.stdout.splitlines())
                self.assertEqual(printed["RECIPE"], name)
                self.assertEqual(set(printed), {"RECIPE", *x.PIN_KEYS})
                for key in x.PIN_KEYS:
                    self.assertEqual(printed[key], x.RECIPES[name]["pins"].get(key, ""), (name, key))
                # Another action that sets Flutter up is no recipe at all.
                step = next(s for s in job["steps"] if s["name"] == "Set up Flutter")
                step["uses"] = "someone/flutter-action@v1"
                workflow.write_text(yaml.safe_dump({"jobs": {"build_linux": job}}))
                done = subprocess.run([sys.executable, str(EXTRACT), "--recipe", str(workflow)],
                                      capture_output=True, text=True)
                self.assertEqual(done.returncode, 1)
                self.assertIn("which no recipe of the index build knows", done.stderr)

    def test_the_builder_image_installs_the_flutter_the_application_pins(self):
        # Each recipe's Flutter, exactly as the pins name it: the stock release archive (x86_64,
        # by digest) or a clone of the tag (aarch64) for legacy; for the fork, the revision its
        # .github/otzaria-sdk.json pins, verified against the upstream release tag, on both arches.
        run = executed(self.index)
        dockerfile = run.split("<<'DOCKERFILE'\n", 1)[1].split("\nDOCKERFILE", 1)[0]
        self.assertIn('case "$FLUTTER_RECIPE:$APP_ARCH" in', dockerfile)
        legacy = dockerfile.split("legacy:x86_64)", 1)[1].split("fork:*)", 1)[0]
        fork = dockerfile.split("fork:*)", 1)[1].split("esac", 1)[0]
        for fragment in (
            "flutter_infra_release/releases/stable/linux/flutter_linux_${FLUTTER_VERSION}-stable.tar.xz",
            'echo "$FLUTTER_SHA256_X86_64  /tmp/flutter.tar.xz" | sha256sum -c -',
            "legacy:aarch64)",
            'git clone --depth 1 --branch "$FLUTTER_VERSION" https://github.com/flutter/flutter.git /opt/flutter',
        ):
            self.assertIn(fragment, legacy)
        for fragment in (
            'git -C /opt/flutter remote add origin "$FLUTTER_REPOSITORY"',
            'fetch -q --no-tags --depth=64 origin "$FLUTTER_COMMIT"',
            '"+refs/tags/$FLUTTER_VERSION:refs/tags/$FLUTTER_VERSION"',
            '[ "$(git -C /opt/flutter rev-parse "refs/tags/$FLUTTER_VERSION^{commit}")" = "$FLUTTER_BASE_COMMIT" ]',
            'merge-base --is-ancestor "$FLUTTER_BASE_COMMIT" "$FLUTTER_COMMIT"',
        ):
            self.assertIn(fragment, fork)
        self.assertIn("unsupported Flutter recipe", dockerfile)
        # Whatever the recipe, the image holds exactly the pinned revision.
        self.assertIn('[ "$(git -C /opt/flutter rev-parse HEAD)" = "$FLUTTER_COMMIT" ]',
                      dockerfile.split("esac", 1)[1])
        x = self.extractor()
        self.assertIn('--build-arg FLUTTER_RECIPE="$RECIPE"', run)
        for key in x.PIN_KEYS:
            if key.startswith("FLUTTER_"):
                self.assertIn(f"--build-arg {key}", run)
                self.assertIn(f"ARG {key}", dockerfile)
            # The extraction inside the image checks the image's pins against the recipe.
            self.assertIn(f"-e {key}", run)

    def test_the_sqlite_hook_cache_is_warmed_as_the_setup_action_does(self):
        # The last step of setup-flutter (pinned by fingerprint in the fork recipe), before pub get;
        # only for a revision whose recipe runs it (the extractor says which, in recipe.env).
        run = executed(self.index)
        build = run[run.index("/scripts/extract_app_build_steps.py"):]
        self.assertIn(". /work/app-steps/recipe.env", build)
        self.assertIn('if [ "$PREPARE_SQLITE" = true ]; then', build)
        self.assertIn("python3 tool/ci/prepare_sqlite.py", build)
        self.assertLess(build.index(". /work/app-steps/recipe.env"), build.index("python3 tool/ci/prepare_sqlite.py"))
        self.assertLess(build.index("python3 tool/ci/prepare_sqlite.py"), build.index("replay pub-deps"))
        x = self.extractor()
        self.assertEqual({n: r["prepare_sqlite"] for n, r in x.RECIPES.items()}, {"legacy": False, "fork": True})

    def test_the_drift_check_reads_what_the_extractor_reads(self):
        drift = yaml.safe_load((WORKFLOWS / "index-app-build-drift.yml").read_text(encoding="utf-8"))
        job = drift["jobs"]["check"]
        run = body(job)
        self.assertIn("extract_app_build_steps.py --inputs", run)
        self.assertIn('"$app/.github/workflows/build-and-announce.yml"', run)
        x = self.extractor()
        self.assertEqual(x.WORKFLOW, ".github/workflows/build-and-announce.yml")
        # The pins are the revision's recipe's, as the index build builds its image from them.
        self.assertIn("extract_app_build_steps.py --recipe", run)
        self.assertNotIn('["jobs"]["index"]["env"]', run)
        inputs = subprocess.run([sys.executable, str(EXTRACT), "--inputs"],
                                capture_output=True, text=True, check=True).stdout.split()
        self.assertEqual(inputs, x.inputs())
        self.assertEqual(set(inputs), {x.WORKFLOW, x.SDK_MANIFEST, *(f for r in x.RECIPES.values() for f in r["files"])})

    def test_the_drift_check_blocks_on_the_released_application_and_warns_on_dev(self):
        drift = yaml.safe_load((WORKFLOWS / "index-app-build-drift.yml").read_text(encoding="utf-8"))
        job = drift["jobs"]["check"]
        targets = {e["target"]: e for e in job["strategy"]["matrix"]["include"]}
        self.assertEqual(set(targets), {"released", "dev"})
        self.assertTrue(targets["released"]["blocking"])
        self.assertFalse(targets["dev"]["blocking"])
        # #160's title stays the blocking one; dev's warning has its own issue.
        self.assertEqual(targets["released"]["issue"], "Index build: the application build_linux drifted")
        self.assertNotEqual(targets["dev"]["issue"], targets["released"]["issue"])
        self.assertEqual(job["continue-on-error"], "${{ !matrix.blocking }}")
        self.assertFalse(job["strategy"]["fail-fast"])
        self.assertEqual(job["env"]["ISSUE_TITLE"], "${{ matrix.issue }}")
        run = body(job)
        self.assertIn("gh api repos/Otzaria/otzaria/releases/latest", run)
        self.assertIn(".target_commitish", run)
        self.assertIn("gh api repos/Otzaria/otzaria/commits/dev --jq .sha", run)

    def extractor(self):
        spec = importlib.util.spec_from_file_location("extract_app_build_steps", EXTRACT)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    @staticmethod
    def app_file(relative):
        return f"# {relative}\ncontent of {relative}\n"

    def synthetic_tree(self, x, root, recipe="fork"):
        """The application files the extractor reads, as it expects them."""
        for relative in x.RECIPES[recipe]["files"]:
            (root / relative).parent.mkdir(parents=True, exist_ok=True)
            (root / relative).write_text(self.app_file(relative), encoding="utf-8")
        if x.RECIPES[recipe]["sdk_manifest"]:
            pins = x.RECIPES[recipe]["pins"]
            (root / x.SDK_MANIFEST).parent.mkdir(parents=True, exist_ok=True)
            (root / x.SDK_MANIFEST).write_text(json.dumps({
                "schemaVersion": 1, "status": "verified",
                "repository": pins["FLUTTER_REPOSITORY"], "baseVersion": pins["FLUTTER_VERSION"],
                "baseRevision": pins["FLUTTER_BASE_COMMIT"],
                "revision": pins["FLUTTER_COMMIT"], "engineRevision": "f" * 40,
            }), encoding="utf-8")

    def synthetic_job(self, x, recipe="fork"):
        """A build_linux job exactly as the extractor expects it, from its own tables."""
        spec = x.RECIPES[recipe]
        spec["files"] = {r: x.file_fingerprint(r, self.app_file(r)) for r in spec["files"]}
        wpe = x.RECIPES[recipe]["pins"]
        steps = []
        for name, role in x.STEPS:
            uses = {**x.MIRRORED_USES, **spec["uses"]}
            if name in x.OPTIONAL_STEPS:
                steps.append(dict(json.loads(json.dumps(x.OPTIONAL_STEPS[name])), name=name))
            elif name in uses:
                step = json.loads(json.dumps(uses[name]))
                if name in x.UNPINNED_ACTION_REF | spec["unpinned_ref"]:
                    step["uses"] += "@v2"
                if name in x.SETUP_FLUTTER_STEPS:
                    step["with"]["cache"] = name == "Set up Flutter"
                steps.append(dict(step, name=name))
            elif name in spec["run"]:
                # The legacy aarch64 setup: a clone of the pinned tag.
                steps.append({"name": name, "if": "matrix.arch == 'aarch64'", "shell": "bash",
                              "run": f"git clone --depth 1 --branch {spec['pins']['FLUTTER_VERSION']} "
                                     "https://github.com/flutter/flutter.git /opt/flutter\n"})
            elif name == x.FLUTTER_BUILD:
                steps.append({"name": name, "shell": "bash", "env": dict(x.FLUTTER_BUILD_ENV),
                              "run": x.FLUTTER_BUILD_RUN + "\n"})
            elif name == x.WPE_DOWNLOAD:
                steps.append({"name": name, "shell": "bash", "run": "download\n", "env": {
                    "WPE_RUNTIME_VERSION": wpe["WPE_VERSION"],
                    "WPE_RUNTIME_SHA256":
                        "${{ matrix.arch == 'aarch64' && '" + wpe["WPE_SHA256_AARCH64"]
                        + "' || '" + wpe["WPE_SHA256_X86_64"] + "' }}"}})
            else:
                steps.append({"name": name, "shell": "bash", "run": f"echo {role}\n"})
        x.MIRRORED_RUN = {n: x.fingerprint(next(s for s in steps if s["name"] == n)["run"])
                          for n in x.MIRRORED_RUN}
        spec["run"] = {n: x.fingerprint(next(s for s in steps if s["name"] == n)["run"]) for n in spec["run"]}
        # Not pinned: a step no successful raw build runs, and everything after the raw bundle.
        steps.insert(5, {"name": "FULL only", "if": "matrix.target == 'full'", "run": "x"})
        steps.insert(6, {"name": "On failure", "if": "failure()", "run": "x"})
        steps.append({"name": "Upload", "if": "github.event_name != 'pull_request'", "run": "x"})
        return {"env": dict(x.JOB_ENV), "container": dict(x.CONTAINER), "steps": steps,
                "strategy": {"matrix": {"target": ["deb", "raw"], "arch": ["x86_64", "aarch64"]}}}

    def check(self, x, job, arch="x86_64", tree=None, recipe="fork", image=None):
        """The extraction as main() runs it, in an image built from <image> (default: <recipe>'s pins)."""
        pins = x.RECIPES[image or recipe]["pins"]
        env = {key: pins.get(key, "") for key in x.PIN_KEYS}
        env["WPE_SHA256"] = pins["WPE_SHA256_AARCH64" if arch == "aarch64" else "WPE_SHA256_X86_64"]
        saved = dict(os.environ)
        os.environ.update(env)
        try:
            with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(io.StringIO()), \
                    contextlib.redirect_stderr(io.StringIO()):
                root = Path(tmp) / "app"
                self.synthetic_tree(x, root, recipe)
                if tree:
                    tree(root)
                found = x.recipe_of(job)
                x.check_image_pins(found)
                x.check_structure(job)
                steps = {step["name"]: step for step in job["steps"]}
                x.check_mirrored(steps, arch, root, found)
                out = Path(tmp) / "out"
                x.extract(steps, str(out))
                x.write_recipe(found, str(out))
                self.last_recipe_env = (out / "recipe.env").read_text()
            return 0
        except SystemExit as exit_:
            return exit_.code
        finally:
            os.environ.clear()
            os.environ.update(saved)

    def test_every_application_step_is_classified(self):
        for recipe in ("legacy", "fork"):
            x = self.extractor()
            roles = [role for _, role in x.STEPS]
            self.assertEqual(roles.count("R"), len(x.REPLAYED))
            spec = x.RECIPES[recipe]
            mirrored = [n for n, _ in x.STEPS if n in x.MIRRORED_RUN or n in x.MIRRORED_USES
                        or n in spec["uses"] or n in spec["run"] or n in (x.FLUTTER_BUILD, x.WPE_DOWNLOAD)]
            self.assertEqual([n for n, r in x.STEPS if r == "M"], mirrored, recipe)
            # An optional step is never replayed or mirrored, run or not.
            for name in x.OPTIONAL_STEPS:
                self.assertIn((name, "S"), x.STEPS)
            job = self.synthetic_job(x, recipe)
            self.assertEqual(self.check(x, job, recipe=recipe), 0, recipe)
            self.assertEqual(self.check(x, job, "aarch64", recipe=recipe), 0, recipe)
            self.assertEqual(self.last_recipe_env, f"RECIPE={recipe}\nPREPARE_SQLITE="
                             f"{'true' if spec['prepare_sqlite'] else 'false'}\n")
            # An image built for the other recipe is refused.
            other = "fork" if recipe == "legacy" else "legacy"
            self.assertEqual(self.check(x, job, recipe=recipe, image=other), 1, recipe)

    def test_the_replay_refuses_a_step_that_drifted(self):
        for recipe in ("legacy", "fork"):
            with self.subTest(recipe=recipe):
                self.replay_refuses_a_step_that_drifted(recipe)

    def replay_refuses_a_step_that_drifted(self, recipe):
        x = self.extractor()
        job = self.synthetic_job(x, recipe)

        def drifted(mutate):
            copy = json.loads(json.dumps(job))
            mutate(copy)
            return self.check(x, copy, recipe=recipe)

        def step(copy, name):
            return next(s for s in copy["steps"] if s["name"] == name)

        replayed = next(iter(x.REPLAYED.values()))
        cases = {
            "a new step": lambda c: c["steps"].insert(3, {"name": "New", "run": "x"}),
            "a new raw-only step": lambda c: c["steps"].insert(
                3, {"name": "New", "if": "matrix.target == 'raw'", "run": "x"}),
            "a new aarch64 step": lambda c: c["steps"].insert(
                3, {"name": "New", "if": "matrix.arch == 'aarch64'", "run": "x"}),
            "a step that now runs for raw": lambda c: step(c, "FULL only").update(
                {"if": "matrix.target != 'deb'"}),
            "an unclassifiable condition": lambda c: step(c, "FULL only").update(
                {"if": "github.event_name == 'push'"}),
            "raw dropped from the matrix": lambda c: c["strategy"]["matrix"].update(target=["deb"]),
            "a reordered step": lambda c: c["steps"].reverse(),
            "a job env value": lambda c: c["env"].update(LIBRARY_PATH="/elsewhere"),
            "a job env key": lambda c: c["env"].update(NEW="1"),
            "another SIGN_LINUX": lambda c: c["env"].update(SIGN_LINUX="${{ true }}"),
            "the container": lambda c: c.update(container={"image": "debian:trixie-slim"}),
            "a replayed step with if": lambda c: step(c, replayed).update({"if": "always()"}),
            "a replayed step with env": lambda c: step(c, replayed).update(env={"A": "1"}),
            "a replayed step with an expression": lambda c: step(c, replayed).update(run="${{ x }}"),
            "a mirrored run": lambda c: step(c, "Install Linux build dependencies").update(run="apt"),
            "a new dart-define": lambda c: step(c, x.FLUTTER_BUILD).update(
                run=x.FLUTTER_BUILD_RUN.replace("--verbose", "--verbose --dart-define=X=1")),
            "a new build env var": lambda c: step(c, x.FLUTTER_BUILD)["env"].update(RUSTFLAGS="-x"),
            "another Flutter": lambda c: step(c, "Set up Flutter")["with"].update(
                {"flutter-version": "3.48.0"}),
            "a Flutter setup for every arch": lambda c: step(c, "Set up Flutter").pop("if"),
            "a new SDK input": lambda c: step(c, "Set up Flutter")["with"].update(
                {"engine": "patched"}),
            "a signing step for raw": lambda c: step(c, "FULL only").update(
                {"if": "matrix.target == 'raw' && env.SIGN_LINUX == 'true'"}),
            "a step only an env flag skips": lambda c: step(c, "FULL only").update(
                {"if": "env.SKIP != 'true'"}),
            "a swapped WPE digest": lambda c: step(c, x.WPE_DOWNLOAD)["env"].update(
                WPE_RUNTIME_SHA256="${{ matrix.arch == 'aarch64' && '" + x.WPE_PINS["WPE_SHA256_X86_64"]
                                   + "' || '" + x.WPE_PINS["WPE_SHA256_AARCH64"] + "' }}"),
            "another WPE version": lambda c: step(c, x.WPE_DOWNLOAD)["env"].update(
                WPE_RUNTIME_VERSION="9.9.8"),
            "an unpinned WPE digest": lambda c: step(c, x.WPE_DOWNLOAD)["env"].pop(
                "WPE_RUNTIME_SHA256"),
            "another Flutter channel": lambda c: step(c, "Set up Flutter")["with"].update(
                channel="beta"),
            "a Flutter from another source": lambda c: step(c, "Set up Flutter")["with"].update(
                {"git-source": "https://example.com/flutter.git"}),
            "an unknown action for Flutter": lambda c: step(c, "Set up Flutter").update(
                uses="someone/flutter-action@v2"),
            "the other recipe's action for Flutter": lambda c: step(c, "Set up Flutter").update(
                uses="subosito/flutter-action@v2" if recipe == "fork" else x.SETUP_FLUTTER),
            "a released setup-flutter": lambda c: step(c, "Set up Flutter").update(
                uses=x.SETUP_FLUTTER + "@v1"),
            "a checkout with submodules": lambda c: step(c, "Clone repository")["with"].update(
                submodules=True),
            "another Rust toolchain": lambda c: step(c, "Install Rust (stable) with rustup").update(
                uses="dtolnay/rust-toolchain@1.80"),
            "a commit-pinned Rust action naming another toolchain": lambda c: step(
                c, x.RUST_STEP).update(uses="dtolnay/rust-toolchain@" + "a" * 40,
                                       **{"with": {"toolchain": "1.80"}}),
            "a commit-pinned Rust action naming none": lambda c: step(c, x.RUST_STEP).update(
                uses="dtolnay/rust-toolchain@" + "a" * 40),
            "a commit-pinned Rust action with more inputs": lambda c: step(c, x.RUST_STEP).update(
                uses="dtolnay/rust-toolchain@" + "a" * 40,
                **{"with": {"toolchain": "stable", "targets": "wasm32-unknown-unknown"}}),
            "another Rust action at a commit": lambda c: step(c, x.RUST_STEP).update(
                uses="someone/rust-toolchain@" + "a" * 40, **{"with": {"toolchain": "stable"}}),
            "a checkout with another input": lambda c: step(c, "Clone repository")["with"].update(
                {"fetch-depth": 0}),
            "another production gate": lambda c: step(
                c, "Authorize this production signing attempt").update(
                uses="./.github/actions/other-gate"),
            "the production gate on another condition": lambda c: step(
                c, "Authorize this production signing attempt").update({"if": "always()"}),
            "the production gate running a script": lambda c: step(
                c, "Authorize this production signing attempt").update(run="x"),
            "the production gate moved within the raw build": lambda c: c["steps"].insert(
                c["steps"].index(step(c, x.RAW_BUNDLE_STEP)) - 1, c["steps"].pop(c["steps"].index(
                    step(c, "Authorize this production signing attempt")))),
            "a replayed step reading SIGN_LINUX": lambda c: step(c, replayed).update(
                run='[ "$SIGN_LINUX" = true ] && sign\n'),
        }
        if recipe == "fork":
            cases["another Flutter on aarch64"] = lambda c: step(
                c, "Set up Flutter (aarch64, from git)")["with"].update({"flutter-version": "3.48.0"})
        else:
            cases["another Flutter cloned on aarch64"] = lambda c: step(
                c, "Set up Flutter (aarch64, from git)").update(run="git clone --branch 3.48.0 x\n")
            cases["the aarch64 clone gone"] = lambda c: c["steps"].remove(
                step(c, "Set up Flutter (aarch64, from git)"))
        for label, mutate in cases.items():
            self.assertEqual(drifted(mutate), 1, label)
        # Steps that cannot touch the raw bundle stay free to change.
        free = {
            "a new FULL-only step": lambda c: c["steps"].insert(
                3, {"name": "New", "if": "matrix.target == 'full' && matrix.arch == 'x86_64'",
                    "run": "x"}),
            "a new deb/rpm step": lambda c: c["steps"].insert(
                3, {"name": "New", "if": "matrix.target == 'deb' || matrix.target == 'rpm'",
                    "run": "x"}),
            "a removed FULL-only step": lambda c: c["steps"].remove(step(c, "FULL only")),
            "a rewritten WPE download": lambda c: step(c, x.WPE_DOWNLOAD).update(
                run="bash tool/ci/download.sh\n"),
            "a new WPE download env var": lambda c: step(c, x.WPE_DOWNLOAD)["env"].update(
                GITHUB_TOKEN="${{ github.token }}"),
            "the Flutter cache off": lambda c: step(c, "Set up Flutter")["with"].update(cache=False),
            "an rpm step behind an env flag": lambda c: c["steps"].insert(
                3, {"name": "Sign", "if": "matrix.target == 'rpm' && env.SIGN_LINUX == 'true'",
                    "run": "x"}),
            "a new checkout release": lambda c: step(c, "Clone repository").update(
                uses="actions/checkout@v8"),
            "a checkout without persisted credentials": lambda c: step(
                c, "Clone repository")["with"].update({"persist-credentials": False}),
            "a commit-pinned Rust action naming stable": lambda c: step(c, x.RUST_STEP).update(
                uses="dtolnay/rust-toolchain@" + "a" * 40, **{"with": {"toolchain": "stable"}}),
            # The production gate of later revisions: present or not, the raw build is the same.
            "a revision without the production gate": lambda c: c["steps"].remove(
                step(c, "Authorize this production signing attempt")),
            "anything after the raw bundle": lambda c: c["steps"].extend(
                [{"name": "Later", "if": "steps.a.outputs.b == 'x'", "run": "x"},
                 {"name": "Later 2", "run": "x"}]),
        }
        if recipe == "fork":
            free["the aarch64 Flutter cache on"] = lambda c: step(
                c, "Set up Flutter (aarch64, from git)")["with"].update(cache=True)
            free["another SDK cache"] = lambda c: step(c, "Set up Flutter")["with"].update(
                {"cache-suffix": "patched-engine"})
        else:
            free["another flutter-action release"] = lambda c: step(c, "Set up Flutter").update(
                uses="subosito/flutter-action@v3")
            free["a pub cache key"] = lambda c: step(c, "Set up Flutter")["with"].update(
                {"pub-cache-key": "x"})
        # The rpm signing gate of later revisions, in each form dev has carried.
        for i, value in enumerate((
                "${{ github.event_name == 'workflow_dispatch' && secrets.LINUX_RPM_SIGNING_KEY != '' }}",
                "${{ github.event_name == 'workflow_dispatch' && (inputs.signing_validation == true "
                "|| secrets.LINUX_RPM_SIGNING_KEY != '') }}")):
            free[f"SIGN_LINUX form {i}"] = lambda c, v=value: c["env"].update(SIGN_LINUX=v)
        for label, mutate in free.items():
            self.assertEqual(drifted(mutate), 0, label)

    def test_the_replay_refuses_a_flutter_setup_that_drifted(self):
        # The setup action, its SDK helper and the SDK manifest live outside the workflow.
        x = self.extractor()
        job = self.synthetic_job(x, "fork")

        def manifest(**changes):
            def mutate(root):
                path = root / x.SDK_MANIFEST
                path.write_text(json.dumps(dict(json.loads(path.read_text()), **changes)))
            return mutate

        action, helper = x.RECIPES["fork"]["files"]
        cases = {
            "a changed setup action": lambda r: (r / action).write_text(
                self.app_file(action) + "extra step\n"),
            "a changed SDK helper": lambda r: (r / helper).write_text("patch the engine\n"),
            "a removed setup action": lambda r: (r / action).unlink(),
            "a removed SDK manifest": lambda r: (r / x.SDK_MANIFEST).unlink(),
            "an SDK manifest that is no JSON": lambda r: (r / x.SDK_MANIFEST).write_text("{"),
            "another SDK revision": manifest(revision="a" * 40),
            "another SDK base revision": manifest(baseRevision="a" * 40),
            "another SDK base version": manifest(baseVersion="9.9.9"),
            "another SDK repository": manifest(repository="https://example.com/other.git"),
            "a provisional SDK pin": manifest(status="provisional"),
            "another SDK manifest schema": manifest(schemaVersion=2),
        }
        for label, mutate in cases.items():
            self.assertEqual(self.check(x, job, tree=mutate), 1, label)
        free = {
            "a comment in the setup action": lambda r: (r / action).write_text(
                "# why\n" + self.app_file(action)),
            "another engine revision": manifest(engineRevision="a" * 40),
            "a new SDK manifest field": manifest(dartSdkVersion="3.14.0"),
        }
        for label, mutate in free.items():
            self.assertEqual(self.check(x, job, tree=mutate), 0, label)
        # A legacy revision has none of these files, and needs none.
        legacy = self.synthetic_job(x, "legacy")
        self.assertEqual(self.check(x, legacy, recipe="legacy"), 0)

    def test_a_cache_action_release_is_no_setup_action_drift(self):
        x = self.extractor()
        action, helper = x.RECIPES["fork"]["files"]
        text = ("runs:\n  steps:\n    - name: Cache the SDK\n      uses: actions/cache@v5\n"
                "      with:\n        path: sdk\n    - uses: actions/cache/restore@v5\n"
                "    - uses: actions/checkout@v5\n")
        pinned = x.file_fingerprint(action, text)
        same = {
            "commit-pinned": text.replace("actions/cache@v5", "actions/cache@" + "c" * 40 + " # v5"),
            "restore commit-pinned": text.replace("cache/restore@v5", "cache/restore@" + "c" * 40),
            "another release": text.replace("actions/cache@v5", "actions/cache@v6"),
        }
        for label, changed in same.items():
            self.assertEqual(x.file_fingerprint(action, changed), pinned, label)
        other = {
            "another cache path": text.replace("path: sdk", "path: elsewhere"),
            "another checkout release": text.replace("checkout@v5", "checkout@v6"),
            "another cache action": text.replace("actions/cache@v5", "someone/cache@v5"),
            "a cache step dropped": text.replace("    - uses: actions/cache/restore@v5\n", ""),
        }
        for label, changed in other.items():
            self.assertNotEqual(x.file_fingerprint(action, changed), pinned, label)
        # Only YAML is read as a workflow: a script's text counts as it is.
        script = "print('uses: actions/cache@v5')\nuses: actions/cache@v5\n"
        self.assertNotEqual(x.file_fingerprint(helper, script),
                            x.file_fingerprint(helper, script.replace("@v5", "@v6")))

    def test_step_conditions_are_evaluated_exactly(self):
        x = self.extractor()
        table = {
            None: [True, True],
            "matrix.arch != 'aarch64'": [True, False],
            "matrix.arch == 'aarch64'": [False, True],
            "matrix.target == 'full'": [False, False],
            "matrix.target == 'deb' || matrix.target == 'rpm'": [False, False],
            "matrix.target == 'raw' && matrix.arch == 'x86_64'": [True, False],
            "${{ !(matrix.target == 'full') }}": [True, True],
            "failure()": [False, False],
            "always()": [True, True],
            # env. values are known only at run time; they may only be outvoted by the matrix.
            "matrix.target == 'rpm' && env.SIGN_LINUX == 'true'": [False, False],
            "env.SIGN_LINUX == 'true' && matrix.target == 'rpm'": [False, False],
            "matrix.target == 'raw' || env.SIGN_LINUX == 'true'": [True, True],
            "!(matrix.target == 'raw' || env.X != '')": [False, False],
        }
        for condition, expected in table.items():
            self.assertEqual([x.runs_for_raw(condition, a) for a in x.ARCHES], expected, condition)
        for condition in ("github.event_name != 'pull_request'", "steps.a.outputs.b == 'x'",
                          "contains(matrix.target, 'raw')", "matrix.target ==", "matrix.target",
                          "env.SIGN_LINUX == 'true'", "!env.X", "env.X",
                          "matrix.target == 'raw' && env.X == 'true'",
                          "matrix.target == 'deb' || env.X == 'true'",
                          "env.X == true", "myenv.X == 'a'", "secrets.X == 'a'"):
            with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
                x.runs_for_raw(condition, "x86_64")

    def test_the_container_env_mirrors_the_application_job_env(self):
        x = self.extractor()
        run = body(self.index)
        for key in ("PKG_CONFIG_PATH", "LD_LIBRARY_PATH", "LIBRARY_PATH"):
            self.assertIn(f"-e {key}={x.JOB_ENV[key]} ", run)
        self.assertIn('-e FLUTTER_BUILD_DIR="build/linux/$FLUTTER_ARCH/release"', run)
        self.assertIn('-e JAVA_HOME="/usr/lib/jvm/java-17-openjdk-$JDK_ARCH"', run)
        self.assertIn("x86_64) FLUTTER_ARCH=x64; JDK_ARCH=amd64 ;;", run)
        self.assertIn("aarch64) FLUTTER_ARCH=arm64; JDK_ARCH=arm64 ;;", run)
        for key, value in x.FLUTTER_BUILD_ENV.items():
            self.assertIn(f"{key}={value}", run)

    def test_the_image_trusts_what_the_runner_trusts(self):
        # NetFree intercepts TLS on the database runner; its root is in the host store.
        self.assertEqual(self.index["env"]["HOST_CA_BUNDLE"], "/etc/ssl/certs/ca-certificates.crt")
        run = body(self.index)
        dockerfile = run.split("<<'DOCKERFILE'\n", 1)[1].split("\nDOCKERFILE", 1)[0]
        copy = dockerfile.index("COPY host-ca-bundle.crt")
        self.assertLess(dockerfile.index("ca-certificates curl"), copy)
        self.assertLess(copy, dockerfile.index("https://"))
        self.assertLess(copy, dockerfile.index("update-ca-certificates"))
        for var in ("SSL_CERT_FILE", "CURL_CA_BUNDLE", "GIT_SSL_CAINFO",
                    "REQUESTS_CA_BUNDLE", "NODE_EXTRA_CA_CERTS", "PIP_CERT"):
            self.assertIn(f"{var}=/etc/ssl/certs/ca-certificates.crt", dockerfile)
        # A dedicated context: never the work directory with the database in it.
        self.assertIn('CONTEXT="$WORK/builder-context"', run)
        self.assertIn('-t "$BUILDER_IMAGE" "$CONTEXT"', run)
        self.assertNotIn('- < "$WORK/Dockerfile"', run)
        self.assertIn("is missing or holds no certificate", run)

    def test_only_a_fired_bound_is_reported_as_one(self):
        def bounded(docker_rc, present):
            with tempfile.TemporaryDirectory() as tmp:
                tmp = Path(tmp)
                fake = tmp / "docker"
                fake.write_text(f"""#!/usr/bin/env bash
if [ "$1" = run ]; then echo cid123 > "$3"; exit {docker_rc}; fi
if [ "$1" = inspect ]; then exit {0 if present else 1}; fi
exit 0
""")
                fake.chmod(fake.stat().st_mode | stat.S_IEXEC)
                env = dict(os.environ, PATH=f"{tmp}:{os.environ['PATH']}", WORK=str(tmp))
                done = subprocess.run(
                    ["bash", "-c", f". {BOUNDED}; bounded_run 60 t --rm img"],
                    env=env, capture_output=True, text=True)
                return done.returncode, done.stdout

        self.assertEqual(bounded(0, False), (0, ""))
        self.assertEqual(bounded(3, False), (3, ""))
        rc, out = bounded(124, False)
        self.assertEqual(rc, 124)
        self.assertIn("the bound of 60 expired", out)
        rc, out = bounded(3, True)
        self.assertEqual(rc, 3)
        self.assertIn("outlived its failed run", out)
        self.assertNotIn("expired", out)

    def test_the_index_is_built_from_the_exact_published_database(self):
        run = body(self.index)
        self.assertIn(
            "::error::$DB_ASSET downloaded as $ACTUAL but the release publishes $EXPECTED",
            run,
        )
        # The full DB of a schema 6+ release is seforim-schema<N>.db.zst: the
        # highest-schema asset is chosen through the one shared definition.
        self.assertIn(". .github/scripts/db_asset_names.sh", run)
        self.assertIn('DB_ASSET=$(jq -r "$FULL_DB_ASSET_JQ | .name // empty" "$WORK/release.json")', run)
        self.assertIn('-p "$DB_ASSET" -O "$WORK/seforim.db.zst"', run)
        self.assertIn("seforimDbZstSha256: $seforimDbZstSha256", run)

    def note_engine_check(self, version, body=None, table=True):
        """The gate script on a DB with one line_note row of [body] (None: the table is empty)."""
        import sqlite3
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "seforim.db"
            conn = sqlite3.connect(db)
            if table:
                conn.execute("CREATE TABLE line_note (lineId INTEGER, noteIndex INTEGER, body TEXT NOT NULL)")
                if body is not None:
                    conn.execute("INSERT INTO line_note VALUES (1, 0, ?)", (body,))
            conn.commit()
            conn.close()
            run = subprocess.run(
                [sys.executable, "-I", str(NOTE_ENGINE), str(db), version],
                capture_output=True, text=True,
            )
            return run.returncode, run.stdout + run.stderr

    def test_compressed_note_bodies_are_never_indexed_by_an_engine_that_skips_them(self):
        frame = b"\x28\xb5\x2f\xfd" + b"frame"
        for version, body, table, expected in [
            ("5.0.0", None, False, 0),
            ("5.0.0", None, True, 0),
            ("5.0.0", "plain", True, 0),
            ("5.0.0", frame, True, 1),
            ("4.9.9", frame, True, 1),
            ("5.0.1-dev", frame, True, 1),
            ("", frame, True, 1),
            ("5.0.1", frame, True, 0),
            ("5.1.0", frame, True, 0),
            ("6.0.0", frame, True, 0),
        ]:
            rc, out = self.note_engine_check(version, body, table)
            self.assertEqual(rc, expected, (version, body, table, out))
            if expected:
                self.assertIn("::error::", out)
        step = [s for s in steps_of(self.index) if s.get("name") == "Download the released database"][0]
        self.assertEqual(step["env"]["SEARCH_ENGINE_VERSION"], "${{ steps.engine.outputs.version }}")
        run = step["run"]
        expand = run.index('zstd -d -c --long=31 --memory=2048MB "$WORK/seforim.db.zst" > "$WORK/books/seforim.db"')
        check = run.index(
            'python3 -I .github/scripts/check_note_body_engine.py "$WORK/books/seforim.db" "$SEARCH_ENGINE_VERSION"'
        )
        self.assertLess(expand, check)

    def test_the_provenance_pins_the_engine_that_built_the_index(self):
        run = body(self.index)
        # The index schema is the search engine's; an index built by another
        # engine reaches the user as one the application rejects and rebuilds.
        self.assertIn("otzaria_search_engine:", run)
        self.assertIn("searchEngineVersion: $searchEngineVersion", run)
        # The lockfile this build's own pub get resolved; the app commits none.
        self.assertIn('LOCK="$WORK/otzaria-src/pubspec.lock"', run)
        self.assertIn("sha: $otzariaSha", run)
        self.assertIn('runId: (if $otzariaRunId == "" then null else $otzariaRunId end)', run)

    def test_nothing_caps_the_memory_the_build_may_use(self):
        # Comments are stripped first: this asserts on what is executed, and
        # the step's comments name the very flags it must not carry.
        run = executed(self.index)
        # EVERY container invocation, not the slice before the first
        # `build-release-index` — that slice ends at the --help preflight and
        # leaves the invocation that actually builds the index unchecked, so
        # --memory=32g on it used to pass this test green.
        invocations = [
            c for c in commands(self.index)
            if c.startswith("bounded_run ") or "docker run" in c or "docker build" in c
        ]
        self.assertGreaterEqual(
            len(invocations), 3, "the index is no longer built in a container"
        )
        # Owner decision: the job takes whatever the host gives and must keep
        # doing so after the host's RAM is increased — so no fixed ceiling of
        # any kind. --ipc=host is NOT the way to honour that: run 34845248197
        # carried it and hung for two hours with no output at all, and the
        # environment this command is proven in does not use it.
        #
        # Scoped to the invocations because `zstd --memory=2048MB` on the
        # database download is the opposite of a cap: it RAISES zstd's refusal
        # threshold for the 2 GiB window the asset declares.
        for invocation in invocations:
            self.assertNotIn("--ipc=host", invocation)
            for capped in ("--memory", "--shm-size", "--cpus", "--cpuset"):
                self.assertNotIn(capped, invocation, f"{capped} caps: {invocation}")
        # No RAM precondition either: the release build has one because of its
        # 20G tmpfs; this job writes to disk and must not refuse a smaller box.
        self.assertNotIn("MemAvailable", run)

    def test_it_records_that_pdfs_are_not_in_the_index(self):
        self.assertIn("includesPdfBooks: false", body(self.index))

    def test_assets_are_split_below_the_github_limit_and_reuploadable(self):
        run = body(self.index)
        self.assertIn("split_release_asset.sh", run)
        self.assertIn('-le "$PART_SIZE"', run)
        self.assertIn("--clobber", run)
        self.assertIn("gh release delete-asset", run)
        self.assertIn("1992294400", self.text)
        self.assertTrue(SPLIT.exists(), "the split helper is missing")
        split = SPLIT.read_text(encoding="utf-8")
        # Otzaria/otzaria reassembles these parts with its own
        # tool/release/assemble_split_asset.sh, which reads exactly these keys.
        for field in ("schemaVersion: 1", "archive: $archive", "parts: $parts"):
            self.assertIn(field, split)
        self.assertIn("github_limit=2147483648", split)

    def test_the_work_directory_is_released_even_when_the_build_fails(self):
        cleanup = [s for s in steps_of(self.index) if s.get("if") == "always()"]
        self.assertEqual(len(cleanup), 1)
        # sudo, or this step cannot succeed at all after a failed build: the
        # container runs as root and `sudo chown` sits on the success path, so
        # a failure leaves root-owned files in the workspace. An unprivileged
        # rm -rf then fails, the files survive, and the NEXT run of any
        # workflow on this runner dies in actions/checkout's `git clean -ffdx`.
        self.assertIn("sudo rm -rf", cleanup[0]["run"])
        prepare = [
            s for s in steps_of(self.index)
            if s.get("name", "").startswith("Prepare a clean work directory")
        ]
        self.assertEqual(len(prepare), 1)
        self.assertIn("sudo rm -rf", prepare[0]["run"])

    def test_the_portability_of_the_index_is_proved_not_declared(self):
        run = executed(self.index)
        # includesPdfBooks: false is a claim written into the provenance. What
        # makes it TRUE is IndexingRepository.isIndexableBook — in another
        # repository, on another branch, at run time. If that regresses, this
        # job would publish an index with the runner's own paths baked into the
        # document keys, and every Windows, macOS and Android client would
        # consume it while both sides reported green.
        self.assertIn('grep -rlF --binary-files=text -- "$WORK/books"', run)
        # ...and a grep that was killed or broke must never read as "found
        # nothing": its three outcomes are kept apart.
        self.assertIn("GREP_RC", run)
        self.assertIn("refusing to publish an index whose portability is unproven", run)

    def test_the_book_count_cannot_silently_become_null(self):
        run = executed(self.index)
        # The only end-to-end signal of how much of the library actually
        # reached the index. ${CATALOGUE:-null} let one reworded line in
        # ReleaseIndexBuilderCli erase it with no red check anywhere.
        self.assertIn('[ -n "$CATALOGUE" ]', run)
        self.assertIn("CATALOGUE_BOOKS=$CATALOGUE", run)
        self.assertNotIn("CATALOGUE_BOOKS=${CATALOGUE:-null}", run)

    def test_untrusted_values_never_reach_the_shell_as_expressions(self):
        # otzaria_ref is a dispatch input and git permits `"` and `$` in a ref
        # name. Interpolated into a command line on a runner whose environment
        # holds PIPELINE_TOKEN, that is a shell injection.
        for job in (self.gate, self.promote, self.index):
            for step in steps_of(job):
                self.assertNotIn("${{", step.get("run", ""), step.get("name"))
        resolve = next(s for s in steps_of(self.gate) if s.get("name") == "Resolve the application revision to build")
        self.assertEqual(resolve["env"]["OTZARIA_REF_INPUT"], "${{ inputs.otzaria_ref }}")
        self.assertEqual(self.index["env"]["OTZARIA_REF"], "${{ needs.gate.outputs.otzaria_ref }}")
        self.assertEqual(self.index["env"]["OTZARIA_SHA"], "${{ needs.gate.outputs.otzaria_sha }}")

    def test_the_cross_repository_read_uses_the_pipeline_token(self):
        # Every write to the release goes through the pipeline token; the gate only reads.
        self.assertEqual(
            self.index["env"]["GH_TOKEN"], "${{ secrets.PIPELINE_TOKEN }}"
        )
        self.assertEqual(self.promote["env"]["GH_TOKEN"], "${{ secrets.PIPELINE_TOKEN }}")
        self.assertEqual(self.gate["env"]["GH_TOKEN"], "${{ github.token }}")
        self.assertEqual(self.gate["permissions"], {"contents": "read"})

    # ─── which slot, and what the provenance says ──────────────────────────

    def engine_step(self, channel, identity):
        """Run the step that reads the engine and names the slot; returns (rc, GITHUB_ENV, log)."""
        step = next(s for s in steps_of(self.index)
                    if s.get("name") == "Read the search engine version the index will be built with")
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            (tmp / "otzaria-src").mkdir()
            (tmp / "otzaria-src/pubspec.lock").write_text(
                "packages:\n  otzaria_search_engine:\n    source: hosted\n    version: \"7.0.1\"\n")
            (tmp / "app-identity.json").write_text(json.dumps(identity))
            env_file, out = tmp / "env", tmp / "out"
            env_file.write_text(""); out.write_text("")
            done = subprocess.run(["bash", "-c", step["run"]], capture_output=True, text=True, env=dict(
                os.environ, WORK=str(tmp), CHANNEL=channel, GITHUB_ENV=str(env_file), GITHUB_OUTPUT=str(out)))
            return done.returncode, dict(l.split("=", 1) for l in env_file.read_text().splitlines()), \
                done.stdout + done.stderr

    def test_a_candidate_never_takes_the_released_names(self):
        identity = {"indexFormat": "otzaria-search-index", "indexSchemaVersion": 12, "appVersion": "0.9.98+99803"}
        rc, env, log = self.engine_step("released", identity)
        self.assertEqual(rc, 0, log)
        self.assertEqual((env["INDEX_ARCHIVE"], env["PROVENANCE_ASSET"]),
                         ("otzaria-library-index.tar.zst", "otzaria-library-index.provenance.json"))
        rc, env, log = self.engine_step("candidate", identity)
        self.assertEqual(rc, 0, log)
        self.assertEqual((env["INDEX_ARCHIVE"], env["PROVENANCE_ASSET"]),
                         ("otzaria-library-index-s12.tar.zst", "otzaria-library-index-s12.provenance.json"))
        self.assertEqual(self.engine_step("", identity)[0], 1)
        self.assertEqual(self.engine_step("candidate", dict(identity, indexSchemaVersion=None))[0], 1)
        # The names come from the step, not from a job-level default a step could shadow.
        self.assertNotIn("INDEX_ARCHIVE", self.index["env"])
        self.assertNotIn("PROVENANCE_ASSET", self.index["env"])
        # A rerun that changes shape cleans its own slot's stale assets, never another slot's.
        attach = next(s for s in steps_of(self.index) if s.get("name") == "Attach the index to the library release")
        self.assertIn("select(startswith(env.INDEX_ARCHIVE))", attach["run"])
        self.assertFalse("otzaria-library-index-s12.tar.zst".startswith("otzaria-library-index.tar.zst"))

    def test_the_provenance_only_adds_fields(self):
        run = body(self.index)
        for field in ("indexFormat: $app[0].indexFormat", "indexSchemaVersion: $app[0].indexSchemaVersion",
                      "minReadableSchemaVersion: $app[0].minReadableSchemaVersion",
                      "lineTextVersion: $app[0].lineTextVersion", "semanticModels: $app[0].semanticModels",
                      "channel: $channel", "appVersion: $app[0].appVersion",
                      'releaseTag: (if $channel == "released" and $otzariaReleaseTag != "" then $otzariaReleaseTag else null end)',
                      "schemaVersion: 1,", "repository: $otzariaRepository", "ref: $otzariaRef"):
            self.assertIn(field, run)
        self.assertIn('python3 /scripts/app_index_identity.py . > /work/app-identity.json', run)
        build = run[run.index("/scripts/extract_app_build_steps.py"):]
        self.assertLess(build.index("replay pub-deps"), build.index("app_index_identity.py"))
        # The vectors read only the released index: a candidate feeds them nothing.
        for name in ("Prepare an authenticated vector source catalog when available",
                     "Retain verified local inputs for the vector build"):
            step = next(s for s in steps_of(self.index) if s.get("name") == name)
            self.assertEqual(step["if"], "env.CHANNEL == 'released'", name)

    def test_the_gate_records_what_the_run_is_for(self):
        record = next(s for s in steps_of(self.gate) if s.get("name") == "Upload the record of this run")
        self.assertEqual(record["uses"], "actions/upload-artifact@v6")
        self.assertEqual(record["with"]["name"], "library-index-target")
        self.assertEqual(record["with"]["if-no-files-found"], "error")
        run = body(self.gate)
        self.assertIn("libraryReleaseTag: $tag, channel: $channel", run)



# A release in a file, served the way library_index_slots.py reads and writes it through gh.
FAKE_GH = """#!{python}
import hashlib, json, os, sys
state_path = os.environ["FAKE_RELEASE"]
state = json.load(open(state_path))
args = sys.argv[1:]
with open(state_path + ".log", "a") as log:
    log.write(" ".join(args) + "\\n")
assets = state["assets"]
def save():
    json.dump(state, open(state_path, "w"))
def by_id(path):
    i = int(path.rsplit("/", 1)[1])
    return next(a for a in assets if a["id"] == i)
if args[0] == "api":
    method = "GET"
    if "-X" in args:
        method = args[args.index("-X") + 1]
    path = [a for a in args[1:] if a.startswith("repos/")][0]
    if "/releases/tags/" in path:
        print(json.dumps({"assets": [{k: a[k] for k in ("id", "name", "size", "digest")} for a in assets]}))
    elif method == "GET":
        sys.stdout.write(by_id(path)["content"])
    elif method == "DELETE":
        assets.remove(by_id(path)); save()
    elif method == "PATCH":
        name = args[args.index("-f") + 1].split("=", 1)[1]
        if any(a["name"] == name for a in assets):
            sys.exit("name taken")
        by_id(path)["name"] = name; save()
    sys.exit(0)
if args[:2] == ["release", "upload"]:
    for f in [a for a in args[3:] if os.path.isfile(a)]:
        data = open(f).read()
        name = os.path.basename(f)
        state["assets"] = assets = [a for a in assets if a["name"] != name]
        assets.append({"id": max([a["id"] for a in assets] + [0]) + 1, "name": name, "size": len(data),
                       "digest": "sha256:" + hashlib.sha256(data.encode()).hexdigest(), "content": data})
    save(); sys.exit(0)
sys.exit("unexpected gh " + " ".join(args))
"""

TAG = "v42-20261206004418"
DB = "d" * 64
RELEASED, TAG_COMMIT, DEV = "4" * 40, "5" * 40, "6" * 40


class LibraryIndexSlotsTest(unittest.TestCase):
    """library_index_slots.py: which slot a run builds, skips or promotes, on a fake release."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.gh = self.root / "gh"
        self.gh.write_text(FAKE_GH.replace("{python}", sys.executable))
        self.gh.chmod(0o755)
        self.state = self.root / "release.json"
        self.assets = []

    def tearDown(self):
        self.tmp.cleanup()

    def add(self, name, content):
        self.assets.append({"id": len(self.assets) + 1, "name": name, "size": len(content),
                            "digest": "sha256:" + hashlib.sha256(content.encode()).hexdigest(),
                            "content": content})

    def store(self, stem, sha, db=DB, split=True, channel="candidate", catalog=True, archive="index bytes"):
        """An index slot as build-library-index.yml uploads it."""
        name = f"{stem}.tar.zst"
        archive_sha = hashlib.sha256(archive.encode()).hexdigest()
        if split:
            parts = [archive[:5], archive[5:]]
            manifest = {"schemaVersion": 1, "archive": name, "size": len(archive), "sha256": archive_sha,
                        "parts": [{"name": f"{name}.part-{i:03d}", "size": len(c),
                                   "sha256": hashlib.sha256(c.encode()).hexdigest()} for i, c in enumerate(parts)]}
            for i, c in enumerate(parts):
                self.add(f"{name}.part-{i:03d}", c)
            self.add(f"{name}.manifest.json", json.dumps(manifest))
        else:
            self.add(name, archive)
        provenance = {"schemaVersion": 1, "libraryReleaseTag": TAG, "seforimDbZstSha256": db,
                      "indexArchive": name, "indexArchiveSha256": archive_sha, "channel": channel,
                      "indexFormat": "otzaria-search-index", "indexSchemaVersion": 12,
                      "otzaria": {"repository": "Otzaria/otzaria", "ref": "dev", "sha": sha, "runId": None,
                                  "appVersion": "0.9.98+99803", "releaseTag": None}}
        if catalog:
            self.add(f"{stem}.source-catalog.json", "{}")
            provenance["sourceCatalogAsset"] = f"{stem}.source-catalog.json"
        self.add(f"{stem}.provenance.json", json.dumps(provenance))

    def slots(self, *args):
        self.state.write_text(json.dumps({"assets": self.assets}))
        done = subprocess.run([sys.executable, str(SLOTS), *args, "--repo", "o/r", "--tag", TAG, "--db-sha", DB,
                               "--released-shas", f"{RELEASED} {TAG_COMMIT}"],
                              capture_output=True, text=True,
                              env=dict(os.environ, GH=str(self.gh), FAKE_RELEASE=str(self.state)))
        self.assets = json.loads(self.state.read_text())["assets"]
        return done

    def decide(self, channel, target):
        done = self.slots("decide", "--channel", channel, "--target-sha", target)
        self.assertEqual(done.returncode, 0, done.stderr)
        return dict(line.split("=", 1) for line in done.stdout.splitlines())

    def test_a_released_run_builds_when_nothing_is_stored(self):
        self.assertEqual(self.decide("released", RELEASED), {"action": "build", "slot": "legacy"})
        self.store("otzaria-library-index", DEV, channel=None)   # what dev stored there before
        self.assertEqual(self.decide("released", RELEASED), {"action": "build", "slot": "legacy"})

    def test_a_released_run_with_its_index_stored_skips(self):
        self.store("otzaria-library-index", RELEASED, channel="released")
        self.assertEqual(self.decide("released", RELEASED), {"action": "skip", "slot": "legacy"})
        # Either released revision is the released application.
        self.assertEqual(self.decide("released", TAG_COMMIT), {"action": "skip", "slot": "legacy"})

    def test_a_stored_index_counts_only_when_it_verifies(self):
        cases = {
            "another database": dict(db="e" * 64),
            "a whole archive with another digest": dict(split=False),
        }
        for label, kwargs in cases.items():
            with self.subTest(label):
                self.assets = []
                self.store("otzaria-library-index", RELEASED, channel="released", **kwargs)
                if label.startswith("a whole"):
                    next(a for a in self.assets if a["name"].endswith(".tar.zst"))["digest"] = "sha256:" + "0" * 64
                self.assertEqual(self.decide("released", RELEASED)["action"], "build")
        self.assets = []
        self.store("otzaria-library-index", RELEASED, channel="released")
        self.assets = [a for a in self.assets if not a["name"].endswith("part-001")]
        self.assertEqual(self.decide("released", RELEASED)["action"], "build")
        self.assets = []
        self.store("otzaria-library-index", RELEASED, channel="released")
        next(a for a in self.assets if a["name"].endswith("part-000"))["size"] += 1
        self.assertEqual(self.decide("released", RELEASED)["action"], "build")

    def test_a_candidate_run_skips_only_its_own_stored_slot(self):
        self.store("otzaria-library-index-s12", DEV)
        self.assertEqual(self.decide("candidate", DEV), {"action": "skip", "slot": "s12"})
        self.assertEqual(self.decide("candidate", "7" * 40), {"action": "build", "slot": ""})

    def test_the_channel_cannot_contradict_the_released_revisions(self):
        done = self.slots("decide", "--channel", "released", "--target-sha", DEV)
        self.assertEqual(done.returncode, 1)
        done = self.slots("decide", "--channel", "candidate", "--target-sha", RELEASED)
        self.assertEqual(done.returncode, 1)

    def test_a_released_run_promotes_the_candidate_built_for_it(self):
        self.store("otzaria-library-index", DEV, channel=None, archive="old dev index")
        self.store("otzaria-library-index-s10", RELEASED)
        self.assertEqual(self.decide("released", RELEASED), {"action": "promote", "slot": "s10"})
        done = self.slots("promote", "--slot", "s10", "--release-tag", "0.9.98.3+809", "--run-id", "99")
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        names = {a["name"]: a for a in self.assets}
        self.assertEqual(set(names), {
            "otzaria-library-index.tar.zst.part-000", "otzaria-library-index.tar.zst.part-001",
            "otzaria-library-index.tar.zst.manifest.json", "otzaria-library-index.provenance.json",
            "otzaria-library-index.source-catalog.json"})
        # Old application branches download the parts by the names the manifest lists: a new
        # manifest under the released name, whose archive and parts are the released names.
        manifest = json.loads(names["otzaria-library-index.tar.zst.manifest.json"]["content"])
        self.assertEqual(manifest["archive"], "otzaria-library-index.tar.zst")
        self.assertEqual([p["name"] for p in manifest["parts"]],
                         ["otzaria-library-index.tar.zst.part-000", "otzaria-library-index.tar.zst.part-001"])
        for part in manifest["parts"]:
            self.assertEqual("sha256:" + part["sha256"], names[part["name"]]["digest"])
        provenance = json.loads(names["otzaria-library-index.provenance.json"]["content"])
        self.assertEqual(provenance["channel"], "released")
        self.assertEqual(provenance["indexArchive"], "otzaria-library-index.tar.zst")
        self.assertEqual(provenance["otzaria"]["releaseTag"], "0.9.98.3+809")
        self.assertEqual(provenance["otzaria"]["sha"], RELEASED)
        self.assertEqual(provenance["sourceCatalogAsset"], "otzaria-library-index.source-catalog.json")
        self.assertEqual(provenance["promotedBy"]["runId"], "99")
        self.assertEqual(provenance["indexSchemaVersion"], 12)
        # The parts were renamed in place, never uploaded again; the provenance goes up last.
        log = (self.root / "release.json.log").read_text().splitlines()
        uploads = [l for l in log if l.startswith("release upload")]
        self.assertEqual(len(uploads), 1)
        self.assertNotIn(".part-", uploads[0])
        self.assertLess(uploads[0].index("manifest.json"), uploads[0].index("provenance.json"))
        # And a rerun now finds it stored.
        self.assertEqual(self.decide("released", RELEASED), {"action": "skip", "slot": "legacy"})

    def test_a_whole_candidate_is_promoted_by_renaming_the_archive(self):
        self.store("otzaria-library-index-s10", TAG_COMMIT, split=False, catalog=False)
        done = self.slots("promote", "--slot", "s10", "--release-tag", "0.9.98.3+809", "--run-id", "1")
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertEqual({a["name"] for a in self.assets},
                         {"otzaria-library-index.tar.zst", "otzaria-library-index.provenance.json"})

    def test_only_a_verified_candidate_of_the_released_revision_is_promoted(self):
        self.store("otzaria-library-index-s12", DEV)
        before = json.loads(json.dumps(self.assets))
        done = self.slots("promote", "--slot", "s12", "--release-tag", "0.9.98.3+809", "--run-id", "1")
        self.assertEqual(done.returncode, 1)
        self.assertIn("not the released revision", done.stderr)
        self.assertEqual(self.assets, before)
        self.assets = []
        self.store("otzaria-library-index-s12", RELEASED, db="e" * 64)
        done = self.slots("promote", "--slot", "s12", "--release-tag", "0.9.98.3+809", "--run-id", "1")
        self.assertEqual(done.returncode, 1)
        self.assertIn("another database", done.stderr)


class AppIndexIdentityTest(unittest.TestCase):
    """app_index_identity.py: the engine constants and semantic models of a built application tree."""

    ENGINE = """const INDEX_FORMAT: &str = "otzaria-search-index";
pub(crate) const INDEX_SCHEMA_VERSION: u32 = 10;
const MIN_READABLE_SCHEMA_VERSION: u32 = 10;
pub(crate) const LINE_TEXT_VERSION: u32 = 4;
"""

    def tree(self, root, uri):
        engine = root / "pub-cache/otzaria_search_engine-7.0.1"
        (engine / "rust/src/api").mkdir(parents=True)
        (engine / "rust/src/api/search_engine.rs").write_text(self.ENGINE)
        app = root / "app"
        (app / ".dart_tool").mkdir(parents=True)
        (app / ".dart_tool/package_config.json").write_text(json.dumps({"packages": [
            {"name": "other", "rootUri": "../x"},
            {"name": "otzaria_search_engine", "rootUri": uri(engine)}]}))
        (app / "pubspec.yaml").write_text("name: otzaria\nversion: 0.9.98+99803\n")
        model = app / "assets/semantic/meivin-qa491-windows-onnx"
        model.mkdir(parents=True)
        # A 64-bit chunking identity is kept exact, as a string.
        (model / "model.json").write_text('{"family_id": "otzaria/Meivin", "chunking_identity": 13334152532150206612}')
        return app

    def identity(self, app):
        done = subprocess.run([sys.executable, "-I", str(APP_IDENTITY), str(app)], capture_output=True, text=True)
        return done.returncode, done.stdout, done.stderr

    def test_it_reads_what_the_build_resolved(self):
        for label, uri in (("file uri", lambda p: p.as_uri() + "/"),
                           ("relative uri", lambda p: "../../pub-cache/" + p.name + "/")):
            with self.subTest(label), tempfile.TemporaryDirectory() as tmp:
                rc, out, err = self.identity(self.tree(Path(tmp), uri))
                self.assertEqual(rc, 0, err)
                self.assertEqual(json.loads(out), {
                    "indexFormat": "otzaria-search-index", "indexSchemaVersion": 10,
                    "minReadableSchemaVersion": 10, "lineTextVersion": 4, "appVersion": "0.9.98+99803",
                    "requiredSemanticModels": ["meivin-qa491-windows-onnx"],
                    "semanticModels": {"meivin-qa491-windows-onnx": {
                        "familyId": "otzaria/Meivin", "chunkingIdentity": "13334152532150206612"}}})

    def test_the_catalogue_profiles_are_required_even_without_a_bundled_model_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            app = self.tree(Path(tmp), lambda p: p.as_uri())
            catalog = {"profiles": [{"id": "daas-p256-e4l8-v2",
                "identityJson": json.dumps({"family_id": "otzaria/Daas-P256-v1", "chunking_identity": 5649720201833056504}),
                "vectorReleasePrefix": "vectors-daas-p256-windows-"}]}
            (app / "assets/semantic/catalog.json").write_text(json.dumps(catalog))
            rc, out, err = self.identity(app)
            self.assertEqual(rc, 0, err)
            actual = json.loads(out)
            self.assertIn("daas-p256-e4l8-v2", actual["requiredSemanticModels"])
            self.assertEqual(actual["semanticModels"]["daas-p256-e4l8-v2"], {
                "familyId": "otzaria/Daas-P256-v1", "chunkingIdentity": "5649720201833056504",
                "releasePrefix": "vectors-daas-p256-windows-"})

    def test_an_engine_without_its_schema_is_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            app = self.tree(Path(tmp), lambda p: p.as_uri())
            engine = Path(tmp) / "pub-cache/otzaria_search_engine-7.0.1/rust/src/api/search_engine.rs"
            engine.write_text(self.ENGINE.replace("INDEX_SCHEMA_VERSION", "OTHER"))
            rc, _, err = self.identity(app)
            self.assertEqual(rc, 1)
            self.assertIn("INDEX_SCHEMA_VERSION", err)



class OnnxRuntimeFromNugetTest(unittest.TestCase):
    """onnxruntime_from_nuget.py: the released 0.9.98.3+809 pins ONNX Runtime by GitHub
    release assets, which answer 404 since microsoft/onnxruntime left GitHub (run 47660103792)."""

    SHA = "a" * 64
    RELEASE_ASSETS = (
        "# Source: https://github.com/microsoft/onnxruntime/releases/tag/v1.28.0\n"
        "version 1.28.0\n"
        f"windows-x64 onnxruntime-win-x64-1.28.0.zip {SHA}\n"
        f"linux-x64 onnxruntime-linux-x64-1.28.0.tgz {SHA}\n"
        f"linux-arm64 onnxruntime-linux-aarch64-1.28.0.tgz {SHA}\n")
    NUGET = (
        "# Source: https://www.nuget.org/packages/Microsoft.ML.OnnxRuntime/1.28.0\n"
        "version 1.28.0\n"
        f"package microsoft.ml.onnxruntime.1.28.0.nupkg {SHA}\n"
        "windows-x64 runtimes/win-x64/native/onnxruntime.dll\n"
        "linux-x64 runtimes/linux-x64/native/libonnxruntime.so\n"
        "linux-arm64 runtimes/linux-arm64/native/libonnxruntime.so\n")

    def run_it(self, own, nuget=NUGET):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            tool, files = tmp / "app/tool/onnxruntime", tmp / "nuget"
            tool.mkdir(parents=True)
            files.mkdir()
            if own is not None:
                (tool / "onnxruntime_release.txt").write_text(own)
                (tool / "onnxruntime.cmake").write_text("# own\n")
            (files / "onnxruntime_release.txt").write_text(nuget)
            (files / "onnxruntime.cmake").write_text("# nuget\n")
            done = subprocess.run([sys.executable, "-I", str(ORT_NUGET), str(tmp / "app"), str(files)],
                                  capture_output=True, text=True)
            after = {p.name: p.read_text() for p in tool.iterdir()}
            return done.returncode, after, done.stdout + done.stderr

    def test_release_assets_of_the_same_version_are_taken_from_nuget(self):
        rc, after, log = self.run_it(self.RELEASE_ASSETS)
        self.assertEqual(rc, 0, log)
        self.assertEqual(after, {"onnxruntime_release.txt": self.NUGET, "onnxruntime.cmake": "# nuget\n"})
        self.assertIn("::notice::", log)

    def test_a_revision_that_reads_nuget_or_bundles_nothing_is_untouched(self):
        for own in (self.NUGET.replace("1.28.0", "1.29.0"), None):
            with self.subTest(own=own and own.splitlines()[1]):
                rc, after, log = self.run_it(own)
                self.assertEqual(rc, 0, log)
                if own is not None:
                    self.assertEqual(after["onnxruntime.cmake"], "# own\n")
                    self.assertEqual(after["onnxruntime_release.txt"], own)

    def test_another_version_is_never_bundled_in_its_place(self):
        own = self.RELEASE_ASSETS.replace("1.28.0", "1.27.0")
        rc, after, log = self.run_it(own)
        self.assertEqual(rc, 1)
        self.assertIn("1.27.0", log)
        self.assertEqual(after["onnxruntime_release.txt"], own)

    def test_a_platform_the_package_does_not_name_fails(self):
        own = self.RELEASE_ASSETS + f"darwin-arm64 onnxruntime-osx-arm64-1.28.0.tgz {self.SHA}\n"
        rc, after, log = self.run_it(own)
        self.assertEqual(rc, 1)
        self.assertIn("darwin-arm64", log)
        self.assertEqual(after["onnxruntime.cmake"], "# own\n")

    @unittest.skipIf(yaml is None, "PyYAML unavailable on this runner")
    def test_the_build_overlays_it_before_anything_configures(self):
        doc = yaml.safe_load(INDEX.read_text(encoding="utf-8"))
        index = doc["jobs"]["index"]
        self.assertRegex(index["env"]["ORT_NUGET_SHA"], r"^[0-9a-f]{40}$")
        step = [s for s in steps_of(index) if s.get("name") == "Build the application from that revision"][0]
        run = step["run"]
        self.assertIn("https://raw.githubusercontent.com/$OTZARIA_REPO/$ORT_NUGET_SHA/tool/onnxruntime/$file", run)
        self.assertIn("--speed-limit", run.split("raw.githubusercontent.com", 1)[0].rsplit("curl", 1)[1])
        overlay = run.index("python3 /scripts/onnxruntime_from_nuget.py . /work/ort-nuget")
        self.assertLess(run.index("rev-parse HEAD)"), overlay)
        self.assertLess(overlay, run.index("replay wpe-script"))
        self.assertLess(overlay, run.index("flutter build linux"))


@unittest.skipIf(yaml is None or os.name == "nt", "needs PyYAML and the Linux/POSIX cache tools")
class IndexArchiveCacheTest(unittest.TestCase):
    """Execute the workflow's real archive preparation with tiny offline release assets."""

    def prepare(self, *, split=False, cache_state="missing", wrong_digest=False):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        scripts = self.tmp / ".github" / "scripts"
        scripts.mkdir(parents=True)
        for name in ("input_cache.py", "db_asset_names.sh", "split_release_asset.sh", "assemble_split_asset.sh",
                     "verify_full_db_manifest.py"):
            shutil.copyfile(SCRIPTS / name, scripts / name)
        self.name = "seforim-schema7.db.zst"
        self.payload = bytes(range(256)) * 4 + b"tiny exact DB archive"
        archive = self.tmp / self.name
        archive.write_bytes(self.payload)
        self.digest = hashlib.sha256(self.payload).hexdigest()
        self.assets = self.tmp / "assets"
        self.assets.mkdir()
        self.cache = self.tmp / "cache"
        self.bin = self.tmp / "bin"
        self.bin.mkdir()
        self.env = dict(os.environ, INPUT_CACHE_DIR=str(self.cache), RELEASE_TAG="v43-20261212161059",
                        GITHUB_REPOSITORY="Otzaria/SeforimLibrary", FIXTURE_ROOT=str(self.tmp),
                        FULL_DB_SPLIT_THRESHOLD="100" if split else "1000000", FULL_DB_PART_SIZE="700",
                        PATH=str(self.bin) + os.pathsep + os.environ["PATH"])
        # GNU flags used on the runner also work in this fixture on macOS.
        for command in ("stat", "du"):
            if sys.platform == "darwin" and shutil.which("g" + command):
                (self.bin / command).symlink_to(shutil.which("g" + command))
        # The monitor's 30-second sleep is not part of the download contract.
        (self.bin / "sleep").write_text("#!/bin/sh\nexit 1\n")
        (self.bin / "sleep").chmod(0o755)
        staged = subprocess.run(
            ["bash", "-c", '. "$1"; stage_full_db "$2" "$3"', "_",
             str(scripts / "db_asset_names.sh"), str(archive), str(self.assets)],
            env=self.env, capture_output=True, text=True,
        )
        self.assertEqual(staged.returncode, 0, staged.stdout + staged.stderr)
        metadata = {"assets": [{"name": path.name, "size": path.stat().st_size,
                                "digest": "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()}
                               for path in self.assets.iterdir()]}
        if wrong_digest:
            self.assertFalse(split)
            metadata["assets"][0]["digest"] = "sha256:" + "f" * 64
        (self.tmp / "release.json").write_text(json.dumps(metadata))
        if cache_state == "unavailable":
            self.cache.write_text("not a directory")
        elif cache_state in ("valid", "corrupt"):
            self.cache.mkdir()
            (self.cache / (self.digest + ".blob")).write_bytes(
                self.payload if cache_state == "valid" else b"corrupt cached bytes")
        gh = self.bin / "gh"
        gh.write_text(f"#!{sys.executable}\n" + r'''
import os, shutil, sys
from pathlib import Path
root = Path(os.environ["FIXTURE_ROOT"])
args = sys.argv[1:]
if args[0] == "api":
    sys.stdout.write((root / "release.json").read_text())
    raise SystemExit(0)
if args[:2] != ["release", "download"]:
    raise SystemExit("unexpected gh invocation")
def option(*names):
    for name in names:
        if name in args:
            return args[args.index(name) + 1]
    return None
name = option("--pattern", "-p")
source = root / "assets" / name
if not source.is_file():
    raise SystemExit("no assets match the file pattern " + name)
with (root / "downloads.log").open("a") as stream:
    stream.write(name + "\n")
output = option("-O")
if output == "-":
    sys.stdout.buffer.write(source.read_bytes())
else:
    target = Path(output) if output else Path(option("--dir")) / name
    shutil.copyfile(source, target)
''')
        gh.chmod(0o755)
        doc = yaml.safe_load(INDEX.read_text())
        step = next(s for s in doc["jobs"]["index"]["steps"] if s.get("name") == "Download the released database")
        self.script = step["run"].split("# --long=31", 1)[0]

    def run_archive(self):
        work = self.tmp / "work"
        if work.exists():
            shutil.rmtree(work)
        work.mkdir()
        (self.tmp / "downloads.log").write_text("")
        output = self.tmp / "output"
        output.write_text("")
        done = subprocess.run(["bash", "-c", self.script], cwd=self.tmp,
                              env=dict(self.env, WORK=str(work), GITHUB_OUTPUT=str(output)),
                              capture_output=True, text=True, timeout=15)
        downloads = (self.tmp / "downloads.log").read_text().splitlines()
        return done, downloads, output.read_text()

    def test_whole_and_split_downloads_populate_reusable_verified_cache(self):
        for split in (False, True):
            with self.subTest(split=split):
                self.prepare(split=split)
                done, downloads, output = self.run_archive()
                self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
                self.assertTrue(any(name == self.name or ".part-" in name for name in downloads))
                self.assertEqual((self.cache / (self.digest + ".blob")).read_bytes(), self.payload)
                done, downloads, output = self.run_archive()
                self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
                self.assertTrue(all(name.endswith(".manifest.json") for name in downloads), downloads)
                self.assertIn("verified cache hit: true", done.stdout)
                self.assertEqual(output, f"seforim_db_zst_sha256={self.digest}\n")

    def test_corrupt_cache_is_evicted_and_redownloaded(self):
        self.prepare(cache_state="corrupt")
        done, downloads, _ = self.run_archive()
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertEqual(downloads, [self.name])
        self.assertIn("evicted, downloading again", done.stdout)
        self.assertEqual((self.cache / (self.digest + ".blob")).read_bytes(), self.payload)

    def test_unavailable_cache_preserves_the_verified_download(self):
        self.prepare(cache_state="unavailable")
        done, downloads, output = self.run_archive()
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertEqual(downloads, [self.name])
        self.assertIn("cache lookup unavailable", done.stdout)
        self.assertIn("cache store unavailable", done.stdout)
        self.assertEqual(output, f"seforim_db_zst_sha256={self.digest}\n")

    def test_cached_bytes_cannot_override_the_published_digest(self):
        self.prepare(cache_state="valid", wrong_digest=True)
        done, downloads, output = self.run_archive()
        self.assertNotEqual(done.returncode, 0)
        self.assertEqual(downloads, [self.name])
        self.assertIn("but the release publishes", done.stdout)
        self.assertEqual(output, "")
        self.assertFalse((self.cache / ("f" * 64 + ".blob")).exists())

    def change_manifest(self, change):
        path = self.assets / (self.name + ".manifest.json")
        manifest = json.loads(path.read_bytes())
        change(manifest)
        data = json.dumps(manifest).encode()
        path.write_bytes(data)
        metadata = json.loads((self.tmp / "release.json").read_bytes())
        for asset in metadata["assets"]:
            if asset["name"] == path.name:
                asset.update(size=len(data), digest="sha256:" + hashlib.sha256(data).hexdigest())
        (self.tmp / "release.json").write_text(json.dumps(metadata))

    def test_warm_cache_does_not_skip_manifest_schema_layout_or_size_checks(self):
        changes = {
            "archive identity": lambda m: m.update(archive="another.db.zst"),
            "schema type": lambda m: m.update(schemaVersion=True),
            "empty parts": lambda m: m.update(parts=[]),
            "unsafe name": lambda m: m["parts"][0].update(name="../escape"),
            "part order": lambda m: m["parts"].reverse(),
            "total size": lambda m: m.update(size=m["size"] + 1),
            "part size type": lambda m: m["parts"][0].update(size=True),
            "part size limit": lambda m: m.update(partSizeLimit=1),
            "invalid part limit": lambda m: m.update(partSizeLimit=False),
            "invalid host limit": lambda m: m.update(githubAssetLimit=0),
        }
        for description, change in changes.items():
            with self.subTest(invalid=description):
                self.prepare(split=True, cache_state="valid")
                self.change_manifest(change)
                done, downloads, output = self.run_archive()
                self.assertNotEqual(done.returncode, 0)
                self.assertIn("::error::", done.stderr)
                self.assertTrue(all(name.endswith(".manifest.json") for name in downloads), downloads)
                self.assertEqual(output, "")

    def test_warm_cache_proves_each_declared_part_against_local_archive_bytes(self):
        self.prepare(split=True, cache_state="valid")
        self.change_manifest(lambda m: m["parts"][0].update(sha256="0" * 64))
        metadata = json.loads((self.tmp / "release.json").read_bytes())
        for asset in metadata["assets"]:
            if asset["name"] == self.name + ".part-000":
                asset["digest"] = "sha256:" + "0" * 64
        (self.tmp / "release.json").write_text(json.dumps(metadata))
        done, downloads, output = self.run_archive()
        self.assertNotEqual(done.returncode, 0)
        self.assertIn("cached archive bytes differ from part", done.stderr)
        self.assertTrue(all(name.endswith(".manifest.json") for name in downloads), downloads)
        self.assertEqual(output, "")

    def test_warm_cache_requires_the_published_manifest_and_part_descriptors(self):
        for suffix in (".manifest.json", ".part-000"):
            with self.subTest(suffix=suffix):
                self.prepare(split=True, cache_state="valid")
                metadata = json.loads((self.tmp / "release.json").read_bytes())
                for asset in metadata["assets"]:
                    if asset["name"] == self.name + suffix:
                        asset["digest"] = "sha256:" + "0" * 64
                (self.tmp / "release.json").write_text(json.dumps(metadata))
                done, downloads, output = self.run_archive()
                self.assertNotEqual(done.returncode, 0)
                self.assertIn("release descriptor differs", done.stderr)
                self.assertEqual(output, "")

    def test_warm_cache_rejects_missing_duplicate_or_unlisted_release_parts(self):
        for invalid in ("missing", "duplicate", "unlisted"):
            with self.subTest(invalid=invalid):
                self.prepare(split=True, cache_state="valid")
                metadata = json.loads((self.tmp / "release.json").read_bytes())
                part = next(a for a in metadata["assets"] if a["name"] == self.name + ".part-000")
                if invalid == "missing":
                    metadata["assets"].remove(part)
                else:
                    metadata["assets"].append(dict(part, name=part["name"] if invalid == "duplicate"
                                                    else self.name + ".part-999"))
                (self.tmp / "release.json").write_text(json.dumps(metadata))
                done, downloads, output = self.run_archive()
                self.assertNotEqual(done.returncode, 0)
                self.assertIn("::error::", done.stderr)
                self.assertTrue(all(name.endswith(".manifest.json") for name in downloads), downloads)
                self.assertEqual(output, "")


if __name__ == "__main__":
    unittest.main()
