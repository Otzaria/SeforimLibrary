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
import tarfile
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


def published_app_fixture(payload=b"tiny published DEB fixture", architecture="x86_64", change_manifest=None, change_release=None):
    import released_app_bundle as bundle
    arch = bundle.ARCHITECTURES[architecture][0]
    asset = {"id": 101, "name": "otzaria-linux.deb", "size": len(payload),
             "digest": "sha256:" + hashlib.sha256(payload).hexdigest(), "state": "uploaded"}
    manifest = {"schemaVersion": 1, "releaseTag": "0.9.98.3+809", "releaseVersion": "0.9.98",
                "components": [{"id": "otzaria-linux-deb-" + arch, "type": "application", "origin": "built",
                                "platform": "linux", "architecture": arch, "packageFormat": "deb",
                                "assets": [{"kind": "single", "repository": "Otzaria/otzaria",
                                            "releaseTag": "0.9.98.3+809", "name": asset["name"],
                                            "size": asset["size"], "sha256": asset["digest"][7:]}]}]}
    if change_manifest:
        change_manifest(manifest)
    raw = json.dumps(manifest).encode()
    release = {"id": 809, "tag_name": "0.9.98.3+809", "draft": False, "prerelease": False,
               "published_at": "2026-11-02T21:54:17Z", "target_commitish": "4" * 40,
               "assets": [asset, {"id": 102, "name": bundle.MANIFEST, "size": len(raw),
                                  "digest": "sha256:" + hashlib.sha256(raw).hexdigest(), "state": "uploaded"}]}
    if change_release:
        change_release(release)
    return release, raw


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
        self.assertEqual(self.index["if"], "needs.gate.outputs.action == 'build'")
        self.assertEqual(self.gate["runs-on"], "ubuntu-latest")
        self.assertNotIn("promote", self.doc["jobs"])
        for step in steps_of(self.gate)[1:]:
            self.assertEqual(step["if"], "steps.classify.outputs.proceed == 'true'", step.get("name"))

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

    def test_a_published_release_is_indexed_on_a_hosted_runner(self):
        """The build machine takes 25 minutes to upload the index it built."""
        classify = next(s for s in steps_of(self.gate) if s.get("id") == "classify")
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "output"
            for event, selection, labels in (("release", "", '["ubuntu-latest"]'),
                                             ("workflow_dispatch", "github", '["ubuntu-latest"]'),
                                             ("workflow_dispatch", "local", '["otzaria-db"]')):
                with self.subTest(event=event, selection=selection):
                    output.write_text("")
                    subprocess.run(["bash", "-c", classify["run"]], check=True, capture_output=True,
                                   env={**os.environ, "RELEASE_TAG": "v44-20261218123905", "INPUT_TAG": "",
                                        "EVENT": event, "RUNNER_SELECTION": selection, "GITHUB_OUTPUT": str(output)})
                    self.assertIn("runner_labels=" + labels, output.read_text().splitlines())

    def test_hosted_storage_is_prepared_before_the_existing_capacity_gate(self):
        steps = steps_of(self.index)
        names = [step.get("name") for step in steps]
        name = "Free unused SDKs on the hosted index runner"
        cleanup = steps[names.index(name)]
        self.assertEqual(cleanup["if"], "runner.environment == 'github-hosted'")
        self.assertLess(names.index(name), names.index("Preflight the runner"))
        self.assertIn("60*1024*1024", steps[names.index("Preflight the runner")]["run"])
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "sudo").write_text('#!/bin/sh\nprintf "%s\\n" "$@" > "$CALLS"\n')
            (root / "sudo").chmod(0o755)
            subprocess.run(["bash", "-c", cleanup["run"]], check=True, capture_output=True,
                           env={**os.environ, "PATH": f"{root}:{os.environ['PATH']}",
                                "CALLS": str(root / "calls"), "GITHUB_WORKSPACE": str(root)})
            self.assertEqual((root / "calls").read_text().splitlines(), [
                "rm", "-rf", "/usr/local/lib/android", "/usr/share/dotnet", "/opt/ghc", "/usr/local/.ghcup",
                "/opt/hostedtoolcache", "/usr/local/share/powershell"])

    def test_it_offers_a_hosted_runner_and_the_three_servers_of_the_database_build(self):
        choice = self.doc[True]["workflow_dispatch"]["inputs"]["runner_selection"]
        self.assertEqual(choice["default"], "github")
        self.assertEqual(choice["options"], ["github", "local", "ARM64", "server-2"])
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

    @unittest.skipUnless(shutil.which("zstd") and shutil.which("jq"), "zstd and jq are required")
    def test_the_bundled_volumes_are_downloaded_once_and_then_reused(self):
        step = next(s for s in steps_of(self.index) if s.get("id") == "talmud")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "bin").mkdir()
            (root / "src/תלמוד בבלי").mkdir(parents=True)

            def publish(volume):
                (root / "src/תלמוד בבלי" / volume).write_bytes(b"pdf")
                subprocess.run(["tar", "--zstd", "-cf", root / "asset", "-C", root / "src", "."], check=True)

            def tool(name, text):
                (root / "bin" / name).write_text("#!/bin/bash\n" + text)
                (root / "bin" / name).chmod(0o755)

            def lay_down():
                shutil.rmtree(root / "work", ignore_errors=True)
                (root / "work/books").mkdir(parents=True)
                (root / "calls").write_text("")
                env = {**os.environ, "PATH": f"{root}/bin:{os.environ['PATH']}", "WORK": f"{root}/work", "ROOT": tmp,
                       "INPUT_CACHE_DIR": f"{root}/cache", "GITHUB_OUTPUT": f"{root}/out"}
                subprocess.run(["bash", "-c", step["run"]], cwd=SCRIPTS.parent.parent, env=env, check=True, capture_output=True)
                self.assertFalse((root / "work/talmud_bavli_latest.tar.zst").exists())
                return (root / "calls").read_text().count("curl"), len(list((root / "work/books/תלמוד בבלי").glob("*.pdf")))

            tool("curl", 'echo curl >> "$ROOT/calls"\nwhile [ "$1" != -o ]; do shift; done\ncp "$ROOT/asset" "$2"\n')
            tool("gh", 'while [ "$1" != --jq ]; do shift; done\nsha=$(sha256sum "$ROOT/asset" | cut -d" " -f1)\n'
                       'echo "{\\"assets\\":[{\\"name\\":\\"talmud_bavli_latest.tar.zst\\",\\"digest\\":\\"sha256:$sha\\"}]}" | jq -r "$2"\n')
            publish("א.pdf")
            self.assertEqual(lay_down(), (1, 1))
            self.assertEqual(lay_down(), (0, 1))
            publish("ב.pdf")  # another published archive is never served from the old copy
            self.assertEqual(lay_down(), (1, 2))
            tool("gh", "exit 1\n")
            self.assertEqual(lay_down(), (1, 2))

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
        # A hosted runner is discarded with whatever it would retain.
        self.assertEqual(steps[retained]["if"], "env.CHANNEL == 'released' && runner.environment == 'self-hosted'")
        self.assertEqual(steps[cleaned]["if"], "always()")
        # The producer may be absent; the helper owns optional local acceleration.
        # An index runner does not bootstrap a separate Rust/GPU environment.
        self.assertNotIn("bootstrap_runner.sh", body(self.index))

    def test_the_display_is_brought_up_on_an_observable_condition(self):
        # Comments are stripped: this asserts on what runs, and the step's
        # comments name the wrapper they exist to explain the absence of.
        run = executed(self.index) + "\n" + "\n".join(line for line in (SCRIPTS / "with_xvfb.sh").read_text().splitlines() if not line.lstrip().startswith("#"))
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
        self.assertGreaterEqual(len(reads), 6)
        for line in reads:
            self.assertIn("timeout --kill-after=30 5m gh api", line)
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
        self.assertEqual(run.count(". .github/scripts/bounded_docker_run.sh"), 4)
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

    def test_the_released_application_is_selected_for_the_runner_architecture(self):
        run = executed(self.index)
        self.assertIn('APP_ARCH=$(uname -m)', run)
        self.assertIn('--arch "$APP_ARCH"', run)
        self.assertIn('released_app_bundle.py extract', run)
        self.assertNotIn("RAW_ARTIFACT", self.text)

    def test_the_application_is_taken_from_the_pinned_published_release(self):
        inputs = self.doc[True]["workflow_dispatch"]["inputs"]
        self.assertEqual(inputs["otzaria_run_id"]["default"], "")
        self.assertEqual(inputs["otzaria_ref"]["default"], "")
        self.assertIn("Published application release tag", inputs["otzaria_ref"]["description"])
        self.assertIn("releases/latest", inputs["otzaria_ref"]["description"])
        self.assertEqual((inputs["release_tag"]["required"], inputs["release_tag"]["default"]), (False, ""))
        self.assertEqual(self.doc["run-name"], "library-index ${{ inputs.dry_run && 'dry-run ' || '' }}${{ github.event.release.tag_name || inputs.release_tag }}")
        run = executed(self.index)
        self.assertIn('releases/$OTZARIA_RELEASE_ID', run)
        self.assertIn('releases/assets/$ASSET_ID', run)
        self.assertIn('--live-release', run)
        self.assertNotIn("gh run download", run)
        self.assertNotIn("extract_app_build_steps.py", run)
        self.assertEqual(self.index["env"]["OTZARIA_SHA"], "${{ needs.gate.outputs.otzaria_sha }}")
        saved = next(step for step in steps_of(self.gate) if step.get("name") == "Preserve the pinned application release descriptors")
        loaded = next(step for step in steps_of(self.index) if step.get("name") == "Read the pinned application release descriptors")
        self.assertEqual(saved["with"]["name"], loaded["with"]["name"])

    RELEASED_TARGET, RELEASED_TAG_SHA, RELEASE = "4" * 40, "5" * 40, "0.9.98.3+809"

    def resolve(self, ref="", run_id="", run=None, branches=None, commits=None, latest=True):
        """Execute the actual gate against published-release and immutable-asset fixtures."""
        step = next(s for s in steps_of(self.gate) if s.get("id") == "otzaria")
        payload = b"published app fixture"
        asset = {"id": 101, "name": "otzaria-linux.deb", "size": len(payload), "state": "uploaded",
                 "digest": "sha256:" + hashlib.sha256(payload).hexdigest()}
        manifest = {"schemaVersion": 1, "releaseTag": self.RELEASE, "releaseVersion": "0.9.98", "components": [{
            "id": "otzaria-linux-deb-x64", "type": "application", "origin": "built", "platform": "linux",
            "architecture": "x64", "packageFormat": "deb", "assets": [{"kind": "single", "repository": "Otzaria/otzaria",
            "releaseTag": self.RELEASE, "name": asset["name"], "size": asset["size"], "sha256": asset["digest"][7:]}]}]}
        raw = json.dumps(manifest)
        tagged = {"id": 809, "tag_name": self.RELEASE, "target_commitish": self.RELEASED_TARGET,
                  "draft": False, "prerelease": False, "published_at": "2026-11-02T21:54:17Z", "assets": [asset, {
                  "id": 102, "name": "otzaria-release-manifest.json", "size": len(raw.encode()), "state": "uploaded",
                  "digest": "sha256:" + hashlib.sha256(raw.encode()).hexdigest()}]}
        current = {**tagged, **latest} if isinstance(latest, dict) else (tagged if latest else None)
        commits = {"0.9.98.3%2B809": self.RELEASED_TAG_SHA, **(commits or {})}
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            fixtures = {"run": run, "commits": commits, "latest": current, "tagged": tagged, "manifest": raw}
            (tmp / "fixtures.json").write_text(json.dumps(fixtures))
            fake = tmp / "gh"
            fake.write_text(f"""#!{sys.executable}
import json, sys
f = json.load(open({str(tmp / "fixtures.json")!r}))
path = next(a for a in sys.argv if a.startswith("repos/"))
if path.endswith("/releases/latest") and f["latest"] is not None:
    print(json.dumps(f["latest"])); sys.exit(0)
if path.endswith("/releases/tags/0.9.98.3%2B809"):
    print(json.dumps(f["tagged"])); sys.exit(0)
if path.endswith("/releases/assets/102"):
    print(f["manifest"], end=""); sys.exit(0)
if "/actions/runs/" in path and f["run"] is not None:
    print(json.dumps(f["run"])); sys.exit(0)
if "/commits/" in path and path.split("/commits/", 1)[1] in f["commits"]:
    print(f["commits"][path.split("/commits/", 1)[1]]); sys.exit(0)
sys.exit(1)
""")
            fake.chmod(fake.stat().st_mode | stat.S_IEXEC)
            out = tmp / "out"
            out.write_text("")
            env = dict(os.environ, PATH=f"{tmp}:{os.environ['PATH']}", RUNNER_TEMP=str(tmp),
                       GITHUB_OUTPUT=str(out), OTZARIA_REPO="Otzaria/otzaria", RUNNER_SELECTION="local",
                       OTZARIA_REF_INPUT=ref, OTZARIA_RUN_ID=run_id)
            done = subprocess.run(["bash", "-c", step["run"]], env=env, cwd=SCRIPTS.parent.parent,
                                  capture_output=True, text=True)
            outputs = dict(line.split("=", 1) for line in out.read_text().splitlines())
            return done.returncode, outputs, done.stdout + done.stderr



    def released(self, sha=None):
        sha = sha or self.RELEASED_TARGET
        return {"sha": sha, "ref": self.RELEASE, "channel": "released", "release_tag": self.RELEASE,
                "release_id": "809", "released_shas": sha}

    def test_a_legacy_run_must_match_the_selected_published_application(self):
        run = {"head_sha": self.RELEASED_TARGET, "head_branch": "dev",
               "head_repository": {"full_name": "Otzaria/otzaria"}}
        rc, out, log = self.resolve(ref=self.RELEASE, run_id="42", run=run)
        self.assertEqual((rc, out), (0, self.released()), log)
        for altered in (dict(run, head_sha="a" * 40), dict(run, head_repository={"full_name": "other/app"})):
            self.assertNotEqual(self.resolve(ref=self.RELEASE, run_id="42", run=altered)[0], 0)
        self.assertNotEqual(self.resolve(ref="dev", run_id="42", run=run)[0], 0)
        self.assertNotEqual(self.resolve(run_id="4x2", run=run)[0], 0)
        self.assertNotEqual(self.resolve(run_id="42")[0], 0)

    def test_an_explicit_published_tag_does_not_follow_latest_or_accept_branches(self):
        rc, out, log = self.resolve(ref=self.RELEASE, latest=False)
        self.assertEqual((rc, out), (0, self.released()), log)
        for ref in ("dev", "nope", "bad ref$", "a;b", "a" * 40):
            self.assertNotEqual(self.resolve(ref=ref)[0], 0, ref)
        for sha in (self.RELEASED_TARGET, self.RELEASED_TAG_SHA):
            rc, out, log = self.resolve(ref=sha)
            self.assertEqual((rc, out), (0, self.released()), log)

    def test_default_pins_one_published_release_and_refuses_missing_or_draft(self):
        rc, out, log = self.resolve()
        self.assertEqual((rc, out), (0, self.released()), log)
        rc, out, log = self.resolve(latest={"target_commitish": "dev"})
        self.assertEqual((rc, out), (0, self.released(self.RELEASED_TAG_SHA)), log)
        for latest in (False, {"draft": True}, {"prerelease": True}, {"published_at": None}):
            self.assertNotEqual(self.resolve(latest=latest)[0], 0, latest)

    def test_runtime_image_and_workflow_have_no_application_compiler_or_sdk(self):
        run = executed(self.index)
        dockerfile = run.split("<<'DOCKERFILE'\n", 1)[1].split("\nDOCKERFILE", 1)[0]
        self.assertIn("FROM debian:bookworm-slim", dockerfile)
        for forbidden in ("flutter", "rustup", "cargo", "build-essential", "clang", "cmake", "-dev", "openjdk"):
            self.assertNotIn(forbidden, dockerfile)
        for forbidden in ("flutter build", "flutter pub", "cargo build", "replay pub-deps", "bundle_wpe.sh"):
            self.assertNotIn(forbidden, run)
        self.assertIn("libgtk-3-0", dockerfile)
        self.assertIn("libharfbuzz-icu0", dockerfile)
        self.assertIn("python3-yaml", dockerfile)

    def test_release_identity_crosses_the_job_boundary_without_latest_lookup(self):
        self.assertEqual(self.index["env"]["OTZARIA_RELEASE_ID"], "${{ needs.gate.outputs.otzaria_release_id }}")
        self.assertEqual(self.gate["outputs"]["otzaria_release_id"], "${{ steps.otzaria.outputs.release_id }}")
        self.assertNotIn("recipe", self.gate["outputs"])
        self.assertNotIn("releases/latest", next(s["run"] for s in steps_of(self.index)
                                                if s.get("name") == "Download and verify the published application binary"))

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

    def test_runtime_identity_is_checked_before_the_database_and_output_before_publication(self):
        steps = steps_of(self.index)
        names = [s.get("name") for s in steps]
        inspect = "Verify the running application and inspect locked compatibility metadata"
        self.assertLess(names.index(inspect), names.index("Download the released database"))
        run = next(s["run"] for s in steps if s.get("name") == inspect)
        self.assertIn("info app --out=/work/app-info.json", run)
        self.assertIn("--runtime-info /work/app-info.json", run)
        build = next(s["run"] for s in steps if s.get("name") == "Build the index with the verified published application")
        self.assertIn("released_app_identity.py verify-index", build)
        self.assertIn("--metadata /work/index/otzaria_index_meta.json", build)
        self.assertLess(names.index("Build the index with the verified published application"), names.index("Pack, describe and split the index"))

    def test_the_db_producer_dispatch_pins_its_own_verified_release_tag(self):
        jobs = self.release["jobs"]
        self.assertEqual(jobs["build-and-release"]["outputs"]["release_tag"], "${{ steps.publish.outputs.release_tag }}")
        self.assertEqual(jobs["reuse-result"]["outputs"]["release_tag"], "${{ needs.reconcile.outputs.release_tag }}")
        step = jobs["dispatch-library-index"]["steps"][0]
        self.assertEqual(step["env"]["RELEASE_TAG"], "${{ needs.build-and-release.outputs.release_tag || needs.reuse-result.outputs.release_tag }}")
        self.assertIn('-f release_tag="$RELEASE_TAG"', step["run"])
        self.assertIn('^v[0-9]+-[0-9]{14}$', step["run"])
        self.assertNotIn("releases/latest", step["run"])

    def test_source_build_recipe_alerts_are_retired(self):
        self.assertFalse((WORKFLOWS / "index-app-build-drift.yml").exists())
        self.assertNotIn("extract_app_build_steps.py", executed(self.gate) + executed(self.index))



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

    def test_runtime_uses_isolated_home_and_unchanged_released_entrypoint(self):
        run = executed(self.index)
        self.assertIn("-e HOME=/work/data", run)
        self.assertIn("bash /scripts/with_xvfb.sh /work/app/otzaria build-release-index", run)
        invocations = [command for command in commands(self.index) if command.startswith((
            "bounded_run 300 app-info", "bounded_run 300 app-help", "bounded_run 60m index"))]
        self.assertEqual(len(invocations), 3)
        for command in invocations:
            self.assertIn('-v "$WORK/app":/work/app:ro', command)
        for build_env in ("PKG_CONFIG_PATH", "FLUTTER_BUILD_DIR", "JAVA_HOME", "RUSTUP_HOME"):
            self.assertNotIn(build_env, run)

    def test_the_image_trusts_what_the_runner_trusts(self):
        # NetFree intercepts TLS on the database runner; its root is in the host store.
        self.assertEqual(self.index["env"]["HOST_CA_BUNDLE"], "/etc/ssl/certs/ca-certificates.crt")
        run = body(self.index)
        dockerfile = run.split("<<'DOCKERFILE'\n", 1)[1].split("\nDOCKERFILE", 1)[0]
        copy = dockerfile.index("COPY host-ca-bundle.crt")
        self.assertLess(dockerfile.index("ca-certificates curl"), copy)
        self.assertLess(copy, dockerfile.index("update-ca-certificates"))
        for var in ("SSL_CERT_FILE", "CURL_CA_BUNDLE", "GIT_SSL_CAINFO",
                    "REQUESTS_CA_BUNDLE"):
            self.assertIn(f"{var}=/etc/ssl/certs/ca-certificates.crt", dockerfile)
        # A dedicated context: never the work directory with the database in it.
        self.assertIn('CONTEXT="$WORK/runtime-context"', run)
        self.assertIn('-t "$BUILDER_IMAGE" "$CONTEXT"', run)
        self.assertNotIn('- < "$WORK/Dockerfile"', run)
        self.assertIn("has no certificate", run)

    def test_superseded_images_and_stale_build_cache_are_pruned_after_the_build(self):
        run = executed(self.index)
        build = run.index('docker build --pull -t "$BUILDER_IMAGE" "$CONTEXT"')
        prunes = [c for c in commands(self.index) if " prune " in f" {c} "]
        self.assertEqual(prunes, [
            "timeout --kill-after=30 10m docker image prune -a -f --filter label=org.otzaria.image=index-builder",
            "timeout --kill-after=30 10m docker image prune -f --filter label=org.otzaria.image=index-runtime",
            "timeout --kill-after=30 10m docker builder prune -f --filter until=720h",
        ])
        # After the image exists, before any container uses it; the current tag must survive.
        self.assertTrue(all(build < run.index(c) < run.index("bounded_docker_run.sh") for c in prunes))
        self.assertLess(run.index(prunes[-1]), run.index('docker image inspect "$BUILDER_IMAGE" > /dev/null'))
        # Only labelled images: -a on the runtime label would remove the tag the job just built.
        self.assertNotIn("system prune", run)
        self.assertNotIn("docker rmi", run)
        self.assertFalse([c for c in prunes if " -a " in c and "index-builder" not in c])
        self.assertNotIn("|| echo", "\n".join(prunes))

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

    def test_the_provenance_binds_actual_binary_and_confirmed_engine(self):
        run = executed(self.index)
        self.assertIn('VERSION=$(jq -er .searchEngineVersion "$WORK/app-identity.json")', run)
        self.assertIn("searchEngineVersion: $searchEngineVersion", run)
        self.assertIn("sha: $otzariaSha", run)
        self.assertIn("releasedApp: ($releasedApp[0] +", run)
        self.assertIn("runtimeApp: $app[0].runtimeApp", run)
        self.assertIn("sourceExpectation: $app[0].sourceExpectation", run)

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
        marker = 'touch "$WORK/index/.otzaria_prebuilt_index"'
        self.assertLess(run.index(marker), run.index('echo "INDEX_BYTES='))
        self.assertLess(run.index(marker), run.index('tar -C "$WORK" -cf - index'))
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
        for job in (self.gate, self.index):
            for step in steps_of(job):
                self.assertNotIn("${{", step.get("run", ""), step.get("name"))
        resolve = next(s for s in steps_of(self.gate) if s.get("name") == "Pin an already published application release")
        self.assertEqual(resolve["env"]["OTZARIA_REF_INPUT"], "${{ inputs.otzaria_ref }}")
        self.assertEqual(self.index["env"]["OTZARIA_REF"], "${{ needs.gate.outputs.otzaria_ref }}")
        self.assertEqual(self.index["env"]["OTZARIA_SHA"], "${{ needs.gate.outputs.otzaria_sha }}")

    def test_the_cross_repository_read_uses_the_pipeline_token(self):
        # Every write to the release goes through the pipeline token; the gate only reads.
        self.assertEqual(
            self.index["env"]["GH_TOKEN"], "${{ secrets.PIPELINE_TOKEN }}"
        )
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

    def test_unpublished_candidate_channels_are_rejected(self):
        identity = {"indexFormat": "otzaria-search-index", "indexSchemaVersion": 10,
                    "appVersion": "0.9.98+99803", "searchEngineVersion": "7.0.1"}
        rc, env, log = self.engine_step("released", identity)
        self.assertEqual(rc, 0, log)
        self.assertEqual((env["INDEX_ARCHIVE"], env["PROVENANCE_ASSET"]),
                         ("otzaria-library-index.tar.zst", "otzaria-library-index.provenance.json"))
        for channel in ("candidate", ""):
            self.assertNotEqual(self.engine_step(channel, identity)[0], 0)
        self.assertEqual(self.engine_step("released", dict(identity, indexSchemaVersion=None))[0], 1)
        self.assertNotIn("INDEX_ARCHIVE", self.index["env"])
        self.assertNotIn("PROVENANCE_ASSET", self.index["env"])

    def test_the_provenance_only_adds_fields(self):
        run = body(self.index)
        for field in ("indexFormat: $app[0].indexFormat", "indexSchemaVersion: $app[0].indexSchemaVersion",
                      "minReadableSchemaVersion: $app[0].minReadableSchemaVersion",
                      "lineTextVersion: $app[0].lineTextVersion", "semanticModels: $app[0].semanticModels",
                      "channel: $channel", "appVersion: $app[0].appVersion",
                      'releaseTag: (if $channel == "released" and $otzariaReleaseTag != "" then $otzariaReleaseTag else null end)',
                      "schemaVersion: 1,", "repository: $otzariaRepository", "ref: $otzariaRef"):
            self.assertIn(field, run)
        self.assertIn("python3 /scripts/released_app_identity.py inspect", run)
        self.assertIn("releasedApp: ($releasedApp[0] +", run)
        # The vectors read only the released index: a candidate feeds them nothing.
        for name in ("Prepare an authenticated vector source catalog when available",
                     "Retain verified local inputs for the vector build"):
            step = next(s for s in steps_of(self.index) if s.get("name") == name)
            self.assertTrue(step["if"].startswith("env.CHANNEL == 'released'"), name)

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

    def published_decision(self, release, manifest):
        release_path, manifest_path = self.root / "app-release.json", self.root / "app-manifest.json"
        release_path.write_text(json.dumps(release))
        manifest_path.write_bytes(manifest)
        done = self.slots("decide", "--channel", "released", "--target-sha", RELEASED,
                          "--app-release", str(release_path), "--app-manifest", str(manifest_path))
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        return dict(line.split("=", 1) for line in done.stdout.splitlines())

    def set_published_receipt(self, receipt):
        asset = next(a for a in self.assets if a["name"] == "otzaria-library-index.provenance.json")
        provenance = json.loads(asset["content"])
        provenance["otzaria"].update(releasedApp=receipt, releaseTag="0.9.98.3+809")
        data = json.dumps(provenance)
        asset.update(content=data, size=len(data), digest="sha256:" + hashlib.sha256(data.encode()).hexdigest())

    def test_published_binary_contract_rebuilds_source_only_indexes_and_never_promotes_them(self):
        release, manifest = published_app_fixture(change_release=lambda r: r.update(target_commitish=RELEASED))
        self.store("otzaria-library-index", RELEASED, channel="released")
        self.store("otzaria-library-index-s12", RELEASED)
        self.assertEqual(self.published_decision(release, manifest), {"action": "build", "slot": "legacy"})

    def test_published_binary_reuse_requires_exact_asset_and_runtime_proof(self):
        import released_app_bundle as bundle
        release, manifest = published_app_fixture(change_release=lambda r: r.update(target_commitish=RELEASED))
        receipt = {**bundle.selection(release, manifest, "x86_64"),
                   "runtimeApp": {"fullVersion": "0.9.98+99803"}, "sourceExpectation": {"sha": RELEASED}}
        self.store("otzaria-library-index", RELEASED, channel="released")
        self.set_published_receipt(receipt)
        self.assertEqual(self.published_decision(release, manifest), {"action": "skip", "slot": "legacy"})
        changes = [lambda r: r.update(releaseId=810), lambda r: r.update(releaseTag="different"),
                   lambda r: r.update(architecture="aarch64"), lambda r: r["asset"].update(id=103),
                   lambda r: r["asset"].update(size=True), lambda r: r["asset"].update(sha256="f" * 64),
                   lambda r: r["runtimeApp"].update(fullVersion="0.9.98.3+809"),
                   lambda r: r["sourceExpectation"].update(sha="a" * 40), lambda r: r.pop("runtimeApp")]
        for change in changes:
            altered = json.loads(json.dumps(receipt))
            change(altered)
            self.set_published_receipt(altered)
            self.assertEqual(self.published_decision(release, manifest)["action"], "build")

    def test_later_release_manifest_additions_keep_binary_reuse_but_asset_replacement_does_not(self):
        import released_app_bundle as bundle
        release, manifest = published_app_fixture(change_release=lambda r: r.update(target_commitish=RELEASED))
        receipt = {**bundle.selection(release, manifest, "x86_64"),
                   "runtimeApp": {"fullVersion": "0.9.98+99803"}, "sourceExpectation": {"sha": RELEASED}}
        self.store("otzaria-library-index", RELEASED, channel="released")
        self.set_published_receipt(receipt)
        value = json.loads(manifest)
        value["components"].append({"id": "later-library-index", "type": "search-index"})
        updated = json.dumps(value).encode()
        release["assets"][1].update(id=202, size=len(updated), digest="sha256:" + hashlib.sha256(updated).hexdigest())
        self.assertEqual(self.published_decision(release, updated)["action"], "skip")
        release["assets"][0]["id"] += 1
        self.assertEqual(self.published_decision(release, updated)["action"], "build")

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
    def test_published_bundle_native_libraries_are_not_replaced(self):
        index = yaml.safe_load(INDEX.read_text())["jobs"]["index"]
        run = executed(index)
        self.assertNotIn("onnxruntime_from_nuget.py", run)
        self.assertNotIn("ORT_NUGET_SHA", index["env"])
        self.assertIn("released_app_bundle.py extract", run)


@unittest.skipIf(yaml is None or os.name == "nt", "needs PyYAML and the Linux/POSIX tools")
class IndexUploadTest(unittest.TestCase):
    """Execute the workflow's real upload step against a release that loses the connection."""

    PARTS = {"otzaria-library-index.provenance.json": b"provenance",
             "otzaria-library-index.source-catalog.json": b"catalog",
             "otzaria-library-index.tar.zst": b"the finished index"}

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        for directory in ("bin", "work/parts", "remote"):
            (self.tmp / directory).mkdir(parents=True)
        for name, content in self.PARTS.items():
            (self.tmp / "work/parts" / name).write_bytes(content)
        # As GitHub: an upload that was cut off keeps its name in state "starter" and refuses
        # the next upload of it, --clobber or not. CUTS holds one word per upload call: "cut"
        # breaks it at its second file, "lost" loses the answer to a complete one.
        gh = self.tmp / "bin/gh"
        gh.write_text(f"#!{sys.executable}\n" + r"""
import hashlib, json, os, sys
from pathlib import Path
root, args = Path(os.environ["FIXTURE_ROOT"]), sys.argv[1:]
with (root / "calls.log").open("a") as stream:
    stream.write(" ".join(args) + "\n")
state = root / "remote.json"
assets = json.loads(state.read_text()) if state.exists() else []
def save():
    state.write_text(json.dumps(assets))
def put(path, uploaded=True):
    data = path.read_bytes()
    assets.append({"id": 1 + max([a["id"] for a in assets], default=0), "name": path.name,
                   "state": "uploaded" if uploaded else "starter", "size": len(data) if uploaded else 0,
                   "digest": "sha256:" + hashlib.sha256(data).hexdigest() if uploaded else None})
if args[0] == "api":
    endpoint = next(a for a in args if a.startswith("repos/"))
    if "DELETE" in args:
        assets = [a for a in assets if a["id"] != int(endpoint.rsplit("/", 1)[1])]
        save()
    elif endpoint.endswith("/releases/tags/" + os.environ["RELEASE_TAG"]):
        print(7)
    elif "/releases/7/assets" in endpoint:
        print(json.dumps(assets[:2]) + json.dumps(assets[2:]))
    else:
        raise SystemExit("unexpected api call " + endpoint)
elif args[:2] == ["release", "upload"]:
    calls = (root / "calls.log").read_text().splitlines()
    cuts = os.environ.get("CUTS", "").split()
    number = sum(c.startswith("release upload") for c in calls)
    outcome = cuts[number - 1] if number <= len(cuts) else ""
    for position, path in enumerate(Path(a) for a in args[3:args.index("--repo")]):
        old = next((a for a in assets if a["name"] == path.name), None)
        if old and (old["state"] != "uploaded" or "--clobber" not in args):
            raise SystemExit("HTTP 422: Validation Failed: already_exists")
        assets = [a for a in assets if a is not old]
        if outcome == "cut" and position == 1:
            put(path, uploaded=False); save()
            raise SystemExit("Post https://uploads.github.com: unexpected EOF")
        put(path); save()
    if outcome == "lost":
        raise SystemExit("read: connection reset by peer")
elif args[:2] == ["release", "delete-asset"]:
    assets = [a for a in assets if a["name"] != args[3]]
    save()
elif args[:2] == ["release", "view"]:
    names = [a["name"] for a in assets]
    print("\n".join(n for n in names if "INDEX_ARCHIVE" not in args[-1] or n.startswith(os.environ["INDEX_ARCHIVE"])))
else:
    raise SystemExit("unexpected gh invocation")
""")
        (self.tmp / "bin/sleep").write_text("#!/bin/sh\n")
        for command in ("gh", "sleep"):
            (self.tmp / "bin" / command).chmod(0o755)
        self.step = next(s for s in yaml.safe_load(INDEX.read_text())["jobs"]["index"]["steps"]
                         if s.get("name") == "Attach the index to the library release")["run"]

    def attach(self, cuts="", remote=()):
        (self.tmp / "remote.json").write_text(json.dumps(list(remote)))
        done = subprocess.run(["bash", "-c", self.step], cwd=self.tmp, capture_output=True, text=True, timeout=60,
                              env=dict(os.environ, FIXTURE_ROOT=str(self.tmp), WORK=str(self.tmp / "work"), CUTS=cuts,
                                       INDEX_ARCHIVE="otzaria-library-index.tar.zst", RELEASE_TAG="v43-20261212161059",
                                       GITHUB_REPOSITORY="Otzaria/SeforimLibrary",
                                       PATH=str(self.tmp / "bin") + os.pathsep + os.environ["PATH"]))
        calls = (self.tmp / "calls.log").read_text().splitlines()
        uploads = [[Path(a).name for a in c.split()[3:c.split().index("--repo")]] for c in calls if c.startswith("release upload")]
        return done, uploads, json.loads((self.tmp / "remote.json").read_text())

    def assert_stored(self, remote):
        stored = {a["name"]: (a["state"], a["digest"]) for a in remote if a["name"] in self.PARTS}
        self.assertEqual(stored, {name: ("uploaded", "sha256:" + hashlib.sha256(content).hexdigest())
                                  for name, content in self.PARTS.items()})

    def test_an_undisturbed_upload_is_one_call_that_replaces_what_an_earlier_build_stored(self):
        earlier = [{"id": 1, "name": "otzaria-library-index.tar.zst", "state": "uploaded", "size": 18, "digest": "sha256:" + "0" * 64},
                   {"id": 2, "name": "otzaria-library-index.tar.zst.part-000", "state": "uploaded", "size": 1, "digest": None}]
        done, uploads, remote = self.attach(remote=earlier)
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertEqual(uploads, [sorted(self.PARTS)])
        self.assert_stored(remote)
        self.assertNotIn("otzaria-library-index.tar.zst.part-000", [a["name"] for a in remote])

    def test_a_cut_upload_is_retried_and_sends_only_what_the_release_lacks(self):
        done, uploads, remote = self.attach(cuts="cut cut")
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        names = sorted(self.PARTS)
        self.assertEqual(uploads, [names, names[1:], names[2:]])
        self.assert_stored(remote)

    def test_an_upload_whose_answer_was_lost_is_not_sent_again(self):
        done, uploads, remote = self.attach(cuts="lost")
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertEqual(len(uploads), 1)
        self.assert_stored(remote)

    def test_an_asset_an_earlier_run_left_incomplete_is_replaced_and_any_other_is_left_alone(self):
        starter = {"state": "starter", "size": 0, "digest": None}
        done, uploads, remote = self.attach(remote=[{"id": 1, "name": "otzaria-library-index.tar.zst", **starter},
                                                    {"id": 2, "name": "patch-v42-v43.db.zst", **starter}])
        self.assertEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertEqual(len(uploads), 1)
        self.assert_stored(remote)
        self.assertIn("patch-v42-v43.db.zst", [a["name"] for a in remote])

    def test_the_retries_are_bounded_and_the_step_fails(self):
        gh = self.tmp / "bin/gh"   # nothing ever arrives
        gh.write_text(gh.read_text().replace('position == 1', 'position == 0'))
        done, uploads, _ = self.attach(cuts="cut " * 9)
        self.assertNotEqual(done.returncode, 0, done.stdout + done.stderr)
        self.assertEqual(len(uploads), 4)
        self.assertIn("::error::", done.stdout)

    def test_the_total_upload_budget_also_bounds_release_api_calls(self):
        gh = self.tmp / "bin/gh"
        gh.write_text(gh.read_text().replace(
            'if args[0] == "api":',
            'if args[0] == "api":\n    import time; time.sleep(0.5)'))
        # Exercise the enclosing deadline in milliseconds rather than 120 minutes.
        self.step = self.step.replace("120m bash", "0.2s bash")
        done, uploads, _ = self.attach()
        self.assertEqual(done.returncode, 124, done.stdout + done.stderr)
        self.assertEqual(uploads, [])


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
                        EXPECTED_DB_SHA="f" * 64 if wrong_digest else self.digest,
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

    def test_gate_pinned_database_digest_is_required_before_archive_lookup_or_download(self):
        for split in (False, True):
            self.prepare(split=split, cache_state="valid")
            self.env["EXPECTED_DB_SHA"] = "a" * 64
            done, downloads, output = self.run_archive()
            self.assertNotEqual(done.returncode, 0)
            self.assertIn("changed after the gate pinned", done.stdout)
            self.assertFalse(any(name == self.name or ".part-" in name for name in downloads))
            self.assertEqual(output, "")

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


class ReleasedAppBundleTest(unittest.TestCase):
    """Published descriptors and real tar payloads, with no source compilation."""

    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location("released_app_bundle", SCRIPTS / "released_app_bundle.py")
        cls.bundle = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.bundle)

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.payload = b"tiny published DEB fixture"
        self.deb = self.tmp / "app.deb"
        self.deb.write_bytes(self.payload)

    def published(self, architecture="x86_64", change_manifest=None, change_release=None):
        return published_app_fixture(self.payload, architecture, change_manifest, change_release)

    @staticmethod
    def regular(name, data, mode=0o644):
        member = tarfile.TarInfo(name)
        member.mode = mode
        member.size = len(data)
        return member, data

    @staticmethod
    def link(name, target, kind=tarfile.SYMTYPE):
        member = tarfile.TarInfo(name)
        member.type = kind
        member.linkname = target
        member.mode = 0o777 if kind == tarfile.SYMTYPE else 0o644
        return member, b""

    def entries(self, machine=62, prefix="./opt/otzaria/"):
        elf = bytearray(64)
        elf[:6] = b"\x7fELF\x02\x01"
        elf[18:20] = machine.to_bytes(2, "little")
        result = []
        for name in self.bundle.REQUIRED:
            data = b"#!/bin/sh\nexec ./otzaria.bin\n" if name == "otzaria" else bytes(elf)
            if name.endswith("version.json"):
                data = b'{"version":"0.9.98","build_number":"99803"}'
            mode = 0o755 if name in ("otzaria", "otzaria.bin", "lib/WPEWebProcess", "lib/WPENetworkProcess") else 0o644
            result.append(self.regular(prefix + name, data, mode))
        return result

    def archive(self, entries):
        path = self.tmp / "data.tar"
        with tarfile.open(path, "w") as stream:
            for member, data in entries:
                stream.addfile(member, io.BytesIO(data) if member.isfile() else None)
        return path

    def test_selects_exact_published_deb_for_each_supported_architecture(self):
        for architecture in ("x86_64", "aarch64"):
            with self.subTest(architecture=architecture):
                release, raw = self.published(architecture)
                value = self.bundle.selection(release, raw, architecture)
                self.assertEqual(value["asset"]["id"], 101)
                self.assertEqual(value["asset"]["sha256"], hashlib.sha256(self.payload).hexdigest())
                self.assertEqual(value["releaseTag"], "0.9.98.3+809")
                self.assertEqual(value["releaseVersion"], "0.9.98")
                self.assertEqual(value["architecture"], architecture)
                self.bundle.verify_archive(self.deb, value["asset"])

    def test_refuses_unpublished_prerelease_or_ambiguous_assets(self):
        changes = {"draft": lambda r: r.update(draft=True), "prerelease": lambda r: r.update(prerelease=True),
                   "unpublished": lambda r: r.update(published_at=None),
                   "pending asset": lambda r: r["assets"][0].update(state="new"),
                   "missing digest": lambda r: r["assets"][0].pop("digest"),
                   "duplicate asset": lambda r: r["assets"].append(r["assets"][0]),
                   "wrong size": lambda r: r["assets"][0].update(size=1000),
                   "wrong digest": lambda r: r["assets"][0].update(digest="sha256:" + "0" * 64)}
        for description, change in changes.items():
            with self.subTest(invalid=description), self.assertRaises(ValueError):
                release, raw = self.published(change_release=change)
                self.bundle.selection(release, raw, "x86_64")

    def test_refuses_manifest_drift_wrong_release_and_wrong_component(self):
        changes = {"schema type": lambda m: m.update(schemaVersion=True),
                   "release": lambda m: m.update(releaseTag="another-tag"),
                   "component missing": lambda m: m.update(components=[]),
                   "component duplicate": lambda m: m["components"].append(m["components"][0]),
                   "wrong arch": lambda m: m["components"][0].update(architecture="arm64"),
                   "wrong repo": lambda m: m["components"][0]["assets"][0].update(repository="elsewhere/app"),
                   "wrong asset tag": lambda m: m["components"][0]["assets"][0].update(releaseTag="other"),
                   "unsafe basename": lambda m: m["components"][0]["assets"][0].update(name="../app.deb"),
                   "wrong descriptor": lambda m: m["components"][0]["assets"][0].update(sha256="0" * 64)}
        for description, change in changes.items():
            with self.subTest(invalid=description), self.assertRaises(ValueError):
                release, raw = self.published(change_manifest=change)
                self.bundle.selection(release, raw, "x86_64")
        release, raw = self.published()
        with self.assertRaisesRegex(ValueError, "manifest bytes differ"):
            self.bundle.selection(release, raw + b" ", "x86_64")
        with self.assertRaises(ValueError):
            self.bundle.load_json('{"schemaVersion":1,"schemaVersion":1}')

    def test_archive_bytes_must_match_both_size_and_digest(self):
        release, raw = self.published()
        expected = self.bundle.selection(release, raw, "x86_64")["asset"]
        for data in (b"short", b"x" * len(self.payload)):
            with self.subTest(bytes=len(data)), self.assertRaises(ValueError):
                self.deb.write_bytes(data)
                self.bundle.verify_archive(self.deb, expected)

    def test_live_release_allows_metadata_additions_but_refuses_binary_replacement(self):
        release, raw = self.published()
        selected = self.bundle.selection(release, raw, "x86_64")
        release["assets"][1].update(id=202, size=123, digest="sha256:" + "f" * 64)
        release["assets"].append({"name": "later-index.json"})
        self.bundle.verify_live_release(release, selected)
        for change in (lambda r: r.update(id=810), lambda r: r.update(draft=True),
                       lambda r: r["assets"][0].update(id=201),
                       lambda r: r["assets"][0].update(state="new"),
                       lambda r: r["assets"].append(r["assets"][0])):
            altered = json.loads(json.dumps(release))
            change(altered)
            with self.assertRaises(ValueError):
                self.bundle.verify_live_release(altered, selected)

    def test_extracts_only_released_application_preserving_modes_and_links(self):
        entries = self.entries() + [self.regular("./usr/share/doc/otzaria/copyright", b"outside app"),
                                    self.link("./opt/otzaria/lib/alias.so", "libapp.so"),
                                    self.link("./opt/otzaria/lib/hard.so", "./opt/otzaria/lib/libapp.so", tarfile.LNKTYPE)]
        output = self.tmp / "app"
        prefix = self.bundle.extract_application(self.archive(entries), output, "x86_64")
        self.assertEqual(prefix, "opt/otzaria")
        self.assertFalse((output / "usr").exists())
        self.assertEqual((output / "otzaria").stat().st_mode & 0o777, 0o755)
        self.assertEqual((output / "lib/alias.so").readlink(), Path("libapp.so"))
        self.assertEqual((output / "lib/hard.so").read_bytes(), (output / "lib/libapp.so").read_bytes())
        for name in self.bundle.REQUIRED:
            self.assertTrue((output / name).is_file())

    def test_refuses_unsafe_paths_links_duplicate_entries_and_devices(self):
        device = tarfile.TarInfo("./opt/otzaria/device")
        device.type = tarfile.CHRTYPE
        invalid = [self.regular("../../outside", b"bad"),
                   self.regular("/absolute", b"bad"),
                   self.link("./opt/otzaria/link", "../../outside"),
                   self.link("./opt/otzaria/link", "/etc/passwd"),
                   self.link("./opt/otzaria/link", "link"),
                   self.link("./opt/otzaria/lib", "."),
                   self.link("./opt/otzaria/link", "./etc/passwd", tarfile.LNKTYPE),
                   self.regular("./opt/otzaria/otzaria", b"duplicate"),
                   (device, b"")]
        for member in invalid:
            with self.subTest(path=member[0].name), self.assertRaises(ValueError):
                self.bundle.extract_application(self.archive(self.entries() + [member]), self.tmp / "app", "x86_64")
            self.assertFalse((self.tmp / "app").exists())
            self.assertEqual(list(self.tmp.glob(".released-app-*")), [])

    def test_wrong_elf_architecture_fails_without_leaving_partial_app(self):
        with self.assertRaisesRegex(ValueError, "ELF architecture"):
            self.bundle.extract_application(self.archive(self.entries(machine=183)), self.tmp / "app", "x86_64")
        self.assertFalse((self.tmp / "app").exists())
        self.assertEqual(list(self.tmp.glob(".released-app-*")), [])
        self.bundle.extract_application(self.archive(self.entries(machine=183)), self.tmp / "arm-app", "aarch64")
        self.assertTrue((self.tmp / "arm-app/otzaria.bin").is_file())

    def test_missing_ambiguous_or_non_executable_bundle_is_refused(self):
        not_executable = self.entries()
        not_executable[0][0].mode = 0o644
        for entries in (self.entries()[:-1], self.entries() + self.entries(prefix="opt/another/"), not_executable):
            with self.subTest(entries=len(entries)), self.assertRaises(ValueError):
                self.bundle.extract_application(self.archive(entries), self.tmp / "app", "x86_64")
            self.assertFalse((self.tmp / "app").exists())


@unittest.skipUnless(yaml, "PyYAML is required to inspect the released lock")
class ReleasedAppIdentityTest(unittest.TestCase):
    """A published executable is checked against metadata, never rebuilt from it."""

    @classmethod
    def setUpClass(cls):
        spec = importlib.util.spec_from_file_location("released_app_identity", SCRIPTS / "released_app_identity.py")
        cls.released = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.released)

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.source = self.tmp / "source"
        self.source.mkdir()
        (self.source / "pubspec.yaml").write_text("name: otzaria\nversion: 0.9.98+99803\nflutter:\n  assets:\n    - assets/semantic/meivin-qa491-onnx/model.json\n")
        constants = self.source / "lib/data/constants/database_constants.dart"
        constants.parent.mkdir(parents=True)
        constants.write_text("static const int readableDbSchemaVersion = 7;\n")
        codec = self.source / "lib/migration/database/line_content_codec.dart"
        codec.parent.mkdir(parents=True)
        codec.write_text("class LineContentCodec {}\n")
        self.sources = {"rust/Cargo.toml": '[package]\nname = "search_engine"\nversion = "7.0.1"\n',
                        "rust/src/api/search_engine.rs": 'const INDEX_FORMAT: &str = "otzaria-search-index";\n'
                        'const INDEX_SCHEMA_VERSION: u32 = 10;\nconst MIN_READABLE_SCHEMA_VERSION: u32 = 10;\n'
                        'const LINE_TEXT_VERSION: u32 = 4;\n'}
        self.archive = self.tmp / "engine.tar.gz"
        self.make_archive()
        self.lock = {"packages": {"otzaria_search_engine": {"source": "hosted", "version": "7.0.1", "description": {
            "name": "otzaria_search_engine", "url": "https://pub.dev", "sha256": hashlib.sha256(self.archive.read_bytes()).hexdigest()}}}}
        self.write_lock()
        self.bundle = self.tmp / "app"
        model = self.bundle / "data/flutter_assets/assets/semantic/meivin-qa491-onnx/model.json"
        model.parent.mkdir(parents=True)
        self.model = {"family_id": "otzaria/Meivin-Embed-QA491-native256", "chunking_identity": 2685558872390372738}
        model.write_text(json.dumps(self.model))
        self.runtime = {"topic": "app", "app": {"version": "0.9.98", "buildNumber": "99803",
                                                "fullVersion": "0.9.98+99803", "platform": "linux"}}
        self.sha = "4" * 40

    def make_archive(self, omit=None, duplicate=False):
        with tarfile.open(self.archive, "w:gz") as archive:
            for name, source in self.sources.items():
                if name == omit:
                    continue
                data = source.encode()
                member = tarfile.TarInfo(name)
                member.size = len(data)
                archive.addfile(member, io.BytesIO(data))
                if duplicate:
                    archive.addfile(member, io.BytesIO(data))

    def write_lock(self):
        (self.source / "pubspec.lock").write_text(yaml.safe_dump(self.lock))

    def actual_identity(self):
        plan = self.released.source_plan(self.source)
        sources = self.released.engine_sources(plan, archive=self.archive)
        return self.released.identity(plan, sources, self.bundle, self.runtime, self.sha)

    def test_actual_release_version_is_separate_from_tag_and_native_engine_is_verified(self):
        identity = self.actual_identity()
        self.assertEqual(identity["appVersion"], "0.9.98+99803")
        self.assertEqual(identity["searchEngineVersion"], "7.0.1")
        self.assertEqual(identity["indexSchemaVersion"], 10)
        self.assertEqual(identity["lineTextVersion"], 4)
        self.assertEqual(identity["readableDbSchemaVersion"], 7)
        self.assertNotIn("buildCommit", identity["runtimeApp"])
        self.assertEqual(identity["semanticModels"]["meivin-qa491-onnx"]["chunkingIdentity"], "2685558872390372738")
        self.runtime["app"]["buildCommit"] = self.sha[:12]
        self.assertEqual(self.actual_identity()["runtimeApp"]["buildCommit"], self.sha[:12])

    def test_runtime_wrong_version_platform_or_reported_commit_is_refused(self):
        changes = (("fullVersion", "0.9.98.3+809"), ("platform", "windows"), ("buildCommit", "5" * 12),
                   ("buildCommit", ""), ("buildCommit", True))
        original = dict(self.runtime["app"])
        for key, value in changes:
            self.runtime["app"] = {**original, key: value}
            with self.subTest(field=key, value=value), self.assertRaises(ValueError):
                self.actual_identity()

    def test_locked_engine_archive_hash_and_required_source_shape_are_enforced(self):
        plan = self.released.source_plan(self.source)
        self.archive.write_bytes(self.archive.read_bytes() + b"drift")
        with self.assertRaisesRegex(ValueError, "differs from the released source lock"):
            self.released.engine_sources(plan, archive=self.archive)
        for omit, duplicate in (("rust/Cargo.toml", False), (None, True)):
            self.make_archive(omit=omit, duplicate=duplicate)
            plan["engine"]["archiveSha256"] = hashlib.sha256(self.archive.read_bytes()).hexdigest()
            with self.subTest(omit=omit, duplicate=duplicate), self.assertRaises(ValueError):
                self.released.engine_sources(plan, archive=self.archive)

    def test_unpinned_or_unsupported_engine_lock_is_refused(self):
        original = json.loads(json.dumps(self.lock))
        mutations = [lambda p: p.update(source="path"), lambda p: p["description"].pop("sha256"),
                     lambda p: p["description"].update(sha256="branch"),
                     lambda p: p["description"].update(url="https://another.example"),
                     lambda p: p["description"].update(url=True), lambda p: p.update(version="../../other")]
        for change in mutations:
            self.lock = json.loads(json.dumps(original))
            change(self.lock["packages"]["otzaria_search_engine"])
            self.write_lock()
            with self.assertRaises(ValueError):
                self.released.source_plan(self.source)
        (self.source / "pubspec.yaml").write_text("version: 0.9.98+99803\nversion: 0.9.98+99803\n")
        with self.assertRaisesRegex(ValueError, "duplicate YAML"):
            self.released.source_plan(self.source)

    def test_git_engine_reads_exact_committed_objects_not_dirty_worktree(self):
        engine = self.tmp / "engine"
        engine.mkdir()
        for name, source in self.sources.items():
            path = engine / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(source)
        def git(*args):
            return subprocess.check_output(["git", "-C", str(engine), *args], text=True).strip()
        git("init", "-q")
        git("add", ".")
        git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", "locked fixture")
        sha = git("rev-parse", "HEAD")
        self.lock["packages"]["otzaria_search_engine"].update(source="git", description={
            "url": "https://github.com/Otzaria/otzaria_search_engine.git", "resolved-ref": sha, "path": "."})
        self.write_lock()
        plan = self.released.source_plan(self.source)
        (engine / "rust/Cargo.toml").write_text("dirty worktree must not be read")
        self.assertEqual(self.released.engine_sources(plan, git_root=engine), self.sources)
        plan["engine"]["commit"] = "0" * 40
        with self.assertRaisesRegex(ValueError, "checkout differs"):
            self.released.engine_sources(plan, git_root=engine)

    def test_semantic_identity_is_from_binary_assets_and_catalog_conflicts_fail(self):
        semantic = self.bundle / "data/flutter_assets/assets/semantic"
        catalog = {"profiles": [{"id": "additional-model", "identityJson": json.dumps(self.model),
                                 "vectorReleasePrefix": "vectors-model"}]}
        (semantic / "catalog.json").write_text(json.dumps(catalog))
        identity = self.actual_identity()
        self.assertIn("additional-model", identity["requiredSemanticModels"])
        self.assertEqual(identity["semanticModels"]["additional-model"]["releasePrefix"], "vectors-model")
        catalog["profiles"][0].update(id="meivin-qa491-onnx", identityJson=json.dumps({**self.model, "chunking_identity": 2}))
        (semantic / "catalog.json").write_text(json.dumps(catalog))
        with self.assertRaisesRegex(ValueError, "disagrees"):
            self.actual_identity()

    def test_missing_declared_semantic_assets_are_not_silently_recorded_as_empty(self):
        shutil.rmtree(self.bundle / "data/flutter_assets/assets/semantic")
        with self.assertRaisesRegex(ValueError, "declares semantic assets"):
            self.actual_identity()

    def test_emitted_index_metadata_must_confirm_exact_native_engine_and_schema(self):
        identity = self.actual_identity()
        actual = {"format": "otzaria-search-index", "schema_version": 10, "engine_version": "7.0.1", "line_text_version": 4}
        self.released.verify_index(identity, actual)
        for field, value in (("format", "other"), ("schema_version", 11), ("engine_version", "7.0.0"),
                             ("line_text_version", 3), ("schema_version", True), ("line_text_version", None)):
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.released.verify_index(identity, {**actual, field: value})
        with self.assertRaises(ValueError):
            self.released.verify_index(identity, {})


class SeforimEngineIdentityTest(ReleasedAppIdentityTest):
    """The same application, built with otzaria_search: every check of the old engine's identity
    that does not concern its sources runs here again through the inherited fixtures."""

    INDEX_FORMAT = "/// The library index's format.\nconst String indexFormat = 'otzaria_search';\n" \
                   "const String indexSchemaVersion = 'tantivy23';\n"

    def setUp(self):
        super().setUp()
        self.sources = {"lib/index_format.dart": self.INDEX_FORMAT,
                        "pubspec.yaml": "name: otzaria_search\nversion: 0.3.1\npublish_to: none\n"}
        self.engine = self.tmp / "engine-git"
        for name, source in self.sources.items():
            path = self.engine / "otzaria" / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(source)
        self.git("init", "-q")
        self.commit()

    def git(self, *args):
        return subprocess.check_output(["git", "-C", str(self.engine), *args], text=True).strip()

    def commit(self):
        self.git("add", ".")
        self.git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", "locked fixture")
        self.lock_engine()

    def lock_engine(self):
        self.lock = {"packages": {"otzaria_search": {"source": "git", "version": "0.3.1", "description": {
            "url": "https://github.com/Otzaria/SeforimSearchEngine.git", "ref": "v0.3.1", "path": "otzaria",
            "resolved-ref": self.git("rev-parse", "HEAD")}}}}
        self.write_lock()

    def actual_identity(self):
        plan = self.released.source_plan(self.source)
        sources = self.released.engine_sources(plan, git_root=self.engine)
        return self.released.identity(plan, sources, self.bundle, self.runtime, self.sha)

    def test_actual_release_version_is_separate_from_tag_and_native_engine_is_verified(self):
        identity = self.actual_identity()
        self.assertEqual(identity["searchEngine"], "otzaria_search")
        self.assertEqual((identity["indexFormat"], identity["indexSchemaVersion"]), ("otzaria_search", "tantivy23"))
        self.assertEqual(identity["searchEngineVersion"], "0.3.1")
        self.assertIsNone(identity["lineTextVersion"])
        self.assertIsNone(identity["minReadableSchemaVersion"])
        self.assertEqual(identity["appVersion"], "0.9.98+99803")
        self.assertEqual(identity["readableDbSchemaVersion"], 7)
        self.assertEqual(identity["sourceExpectation"]["engine"], {
            "package": "otzaria_search", "source": "git", "packageVersion": "0.3.1", "path": "otzaria",
            "repository": "https://github.com/Otzaria/SeforimSearchEngine", "commit": self.git("rev-parse", "HEAD")})

    def test_only_the_catalogue_families_are_required_of_the_vectors(self):
        catalog = {"profiles": [{"id": "daas-p256-e4l8-v2", "identityJson": json.dumps(self.model),
                                 "vectorReleasePrefix": "vectors-daas-p256-keyed-"}]}
        (self.bundle / "data/flutter_assets/assets/semantic/catalog.json").write_text(json.dumps(catalog))
        identity = self.actual_identity()
        self.assertIn("meivin-qa491-onnx", identity["semanticModels"])
        self.assertEqual(identity["requiredSemanticModels"], ["daas-p256-e4l8-v2"])

    def test_locked_engine_archive_hash_and_required_source_shape_are_enforced(self):
        good = (self.INDEX_FORMAT, "version: 0.3.1\n")
        for source, pubspec in ((good[0].replace("indexSchemaVersion", "other"), good[1]),
                                (good[0].replace("tantivy23", "$tantivy"), good[1]),
                                (good[0].replace("tantivy23", "a b"), good[1]),
                                (good[0].replace("tantivy23", ""), good[1]),
                                (good[0], "version: 0.3.0\n"), (good[0], "name: otzaria_search\n")):
            (self.engine / "otzaria/lib/index_format.dart").write_text(source)
            (self.engine / "otzaria/pubspec.yaml").write_text(pubspec)
            self.commit()
            with self.subTest(source=source, pubspec=pubspec), self.assertRaises(ValueError):
                self.actual_identity()

    def test_unpinned_or_unsupported_engine_lock_is_refused(self):
        original = json.loads(json.dumps(self.lock))
        mutations = [lambda p: p.update(source="path"), lambda p: p.update(source="hosted"),
                     lambda p: p["description"].pop("resolved-ref"),
                     lambda p: p["description"].update({"resolved-ref": "master"}),
                     lambda p: p["description"].update(path="../other"),
                     lambda p: p["description"].update(url="https://github.com/other/SeforimSearchEngine.git"),
                     lambda p: p["description"].update(url="https://github.com/Otzaria/otzaria_search_engine.git"),
                     lambda p: p.update(version="main")]
        for number, change in enumerate(mutations):
            self.lock = json.loads(json.dumps(original))
            change(self.lock["packages"]["otzaria_search"])
            self.write_lock()
            with self.subTest(number), self.assertRaises(ValueError):
                self.released.source_plan(self.source)

    def test_git_engine_reads_exact_committed_objects_not_dirty_worktree(self):
        plan = self.released.source_plan(self.source)
        (self.engine / "otzaria/pubspec.yaml").write_text("dirty worktree must not be read")
        self.assertEqual(self.released.engine_sources(plan, git_root=self.engine), self.sources)
        plan["engine"]["commit"] = "0" * 40
        with self.assertRaisesRegex(ValueError, "checkout differs"):
            self.released.engine_sources(plan, git_root=self.engine)

    def test_a_lock_or_a_bundle_with_two_engines_is_refused(self):
        self.lock["packages"]["otzaria_search_engine"] = {"source": "hosted", "version": "7.0.1", "description": {
            "name": "otzaria_search_engine", "url": "https://pub.dev", "sha256": "a" * 64}}
        self.write_lock()
        with self.assertRaisesRegex(ValueError, "more than one search engine"):
            self.actual_identity()
        self.lock_engine()
        (self.bundle / "lib").mkdir()
        (self.bundle / "lib/libseforim_search_native.so").write_bytes(b"")
        self.actual_identity()
        (self.bundle / "lib/libsearch_engine.so").write_bytes(b"")
        with self.assertRaisesRegex(ValueError, "libsearch_engine.so but its source locks otzaria_search"):
            self.actual_identity()

    @staticmethod
    def write_index(index, payload='{"lines":12,"db":"5|x","notes":1,"note_layout":"otzaria"}', **meta):
        (index / "library").mkdir(parents=True, exist_ok=True)
        library = {"segments": [{"segment_id": "a"}], "payload": payload}
        (index / "library/meta.json").write_text(json.dumps(library))
        return {"format": "otzaria_search", "schema_version": "tantivy23", "engine_version": "0.3.1",
                "options": {"positions": True, "keepMarks": True, "textParts": True}, **meta}

    def test_emitted_index_metadata_must_confirm_exact_native_engine_and_schema(self):
        identity, index = self.actual_identity(), self.tmp / "index"
        actual = self.write_index(index)
        self.assertEqual(self.released.confirm_index(identity, actual, index), identity)
        # The application may state its line text version; the provenance then records it.
        confirmed = self.released.confirm_index(identity, {**actual, "line_text_version": 4}, index)
        self.assertEqual(confirmed, {**identity, "lineTextVersion": 4})
        for field, value in (("format", "otzaria-search-index"), ("schema_version", "tantivy22"), ("schema_version", 23),
                             ("engine_version", "0.3.0"), ("engine_version", None), ("line_text_version", "4"),
                             ("line_text_version", 0), ("line_text_version", True), ("options", None),
                             ("options", {"positions": True, "keepMarks": True}),
                             ("options", {"positions": 1, "keepMarks": True, "textParts": True})):
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                self.released.confirm_index(identity, {**actual, field: value}, index)

    def test_an_index_the_application_would_rebuild_is_refused(self):
        identity, index = self.actual_identity(), self.tmp / "index"
        for payload in (None, "", "[]", '{"db":"x"}', '{"lines":0}', '{"lines":true}',
                        '{"lines":12,"note_layout":"otzaria","chunk_keys":1}', '{"lines":12}'):
            actual = self.write_index(index, payload)
            with self.subTest(payload), self.assertRaises(ValueError):
                self.released.confirm_index(identity, actual, index)
        actual = self.write_index(index)
        for name in ("meta.json", ".managed.json", "user"):
            (index / name).write_text("{}")
            with self.subTest(name), self.assertRaisesRegex(ValueError, "at its root"):
                self.released.confirm_index(identity, actual, index)
            (index / name).unlink()
        self.released.confirm_index(identity, actual, index)
        shutil.rmtree(index / "library")
        with self.assertRaises(OSError):
            self.released.confirm_index(identity, actual, index)


class SeforimEngineBundleTest(ReleasedAppBundleTest):
    """Every extraction check again, on a bundle that carries the new engine's library."""

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.bundle.REQUIRED = cls.bundle.required_files("otzaria_search")

    def test_a_bundle_with_no_engine_or_with_both_is_refused(self):
        library = "./opt/otzaria/lib/libseforim_search_native.so"
        entries = self.entries()
        engine = next(data for member, data in entries if member.name == library)
        both = entries + [self.regular("./opt/otzaria/lib/libsearch_engine.so", engine)]
        for case in ([e for e in entries if e[0].name != library], both):
            with self.assertRaisesRegex(ValueError, "exactly one complete"):
                self.bundle.extract_application(self.archive(case), self.tmp / "app", "x86_64")


class SeforimAppIndexIdentityTest(unittest.TestCase):
    def test_a_built_tree_with_the_new_engine_states_its_dart_constants(self):
        for source, expected in ((SeforimEngineIdentityTest.INDEX_FORMAT, 0), ("const String indexFormat = 'x';\n", 1)):
            with tempfile.TemporaryDirectory() as tmp:
                app = Path(tmp) / "app"
                (app / ".dart_tool").mkdir(parents=True)
                engine = Path(tmp) / "SeforimSearchEngine/otzaria/lib"
                engine.mkdir(parents=True)
                (engine / "index_format.dart").write_text(source)
                (app / ".dart_tool/package_config.json").write_text(json.dumps({"packages": [
                    {"name": "otzaria_search", "rootUri": "../../SeforimSearchEngine/otzaria"}]}))
                (app / "pubspec.yaml").write_text("version: 0.9.99+99900\n")
                model = app / "assets/semantic/meivin-qa491-onnx/model.json"
                model.parent.mkdir(parents=True)
                model.write_text('{"family_id": "otzaria/Meivin", "chunking_identity": 1}')
                (app / "assets/semantic/catalog.json").write_text(json.dumps({"profiles": [
                    {"id": "daas-p256-e4l8-v2", "vectorReleasePrefix": "vectors-daas-p256-keyed-",
                     "identityJson": '{"family_id": "otzaria/Daas-P256-v1", "chunking_identity": 2}'}]}))
                done = subprocess.run([sys.executable, "-I", str(APP_IDENTITY), str(app)], capture_output=True, text=True)
                self.assertEqual(done.returncode, expected, done.stderr)
                if not expected:
                    actual = json.loads(done.stdout)
                    self.assertEqual((actual["indexFormat"], actual["indexSchemaVersion"], actual["lineTextVersion"]),
                                     ("otzaria_search", "tantivy23", None))
                    self.assertEqual(actual["requiredSemanticModels"], ["daas-p256-e4l8-v2"])


def ci_run_fixture(payload=b"zip bytes", run=None, artifact=None):
    descriptor = {"id": 42, "path": ".github/workflows/build-and-announce.yml", "event": "workflow_dispatch",
                  "head_sha": "6" * 40, "head_branch": "y-ploni/search-engine-switch",
                  "repository": {"full_name": "Otzaria/otzaria"}, "head_repository": {"full_name": "Otzaria/otzaria"}}
    listed = {"id": 900, "name": "otzaria-linux-deb", "expired": False, "size_in_bytes": len(payload),
              "digest": "sha256:" + hashlib.sha256(payload).hexdigest()}
    return {**descriptor, **(run or {})}, {"total_count": 1, "artifacts": [{**listed, **(artifact or {})}]}


class CiAppBundleTest(unittest.TestCase):
    """ci_app_bundle.py: the application of a CI run, which only a dry run may use."""

    def setUp(self):
        import ci_app_bundle
        self.ci = ci_app_bundle
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.payload = b"tiny CI DEB fixture"

    def test_the_artifact_of_an_own_branch_run_is_selected(self):
        run, artifacts = ci_run_fixture()
        artifacts["artifacts"].append({**artifacts["artifacts"][0], "id": 901})
        chosen = self.ci.selection(run, artifacts, 42, "x86_64")
        self.assertEqual((chosen["format"], chosen["runId"], chosen["headSha"], chosen["artifact"]["id"]),
                         ("otzaria-ci-app-v1", 42, "6" * 40, 901))
        # A receipt of a CI application never answers for a published one.
        import released_app_bundle as bundle
        release, manifest = published_app_fixture()
        self.assertFalse(bundle.same_binary(chosen, bundle.selection(release, manifest, "x86_64")))

    def test_foreign_merge_commit_or_unusable_runs_are_refused(self):
        for change in ({"id": 43}, {"path": ".github/workflows/other.yml"}, {"event": "pull_request"},
                       {"head_repository": {"full_name": "fork/otzaria"}}, {"head_repository": None},
                       {"repository": {"full_name": "fork/otzaria"}}, {"head_sha": "main"}, {"head_branch": "a\nb=c"}):
            with self.subTest(change), self.assertRaises(ValueError):
                self.ci.selection(*ci_run_fixture(run=change), 42, "x86_64")
        for change in ({"expired": True}, {"name": "otzaria-linux-raw"}, {"digest": None}, {"digest": "sha256:x"},
                       {"size_in_bytes": 0}):
            with self.subTest(change), self.assertRaises(ValueError):
                self.ci.selection(*ci_run_fixture(artifact=change), 42, "x86_64")
        with self.assertRaises(ValueError):
            self.ci.selection(*ci_run_fixture(), 42, "aarch64")

    def zipped(self, files):
        import zipfile
        path = self.tmp / "artifact.zip"
        with zipfile.ZipFile(path, "w") as stream:
            for name, data in files.items():
                stream.writestr(name, data)
        return path

    def test_the_deb_inside_the_artifact_is_extracted_as_a_published_one(self):
        archive = self.zipped({"otzaria-linux.deb": self.payload})
        chosen = self.ci.selection(*ci_run_fixture(archive.read_bytes()), 42, "x86_64")
        seen = []
        original, self.ci.extract_deb = self.ci.extract_deb, lambda deb, out, selected: seen.append(
            (deb.read_bytes(), out)) or selected
        self.addCleanup(setattr, self.ci, "extract_deb", original)
        result = self.ci.extract(archive, self.tmp / "app", chosen)
        self.assertEqual(seen, [(self.payload, self.tmp / "app")])
        self.assertEqual(result["asset"], {"name": "otzaria-linux.deb", "size": len(self.payload),
                                           "sha256": hashlib.sha256(self.payload).hexdigest()})
        archive.write_bytes(archive.read_bytes() + b"x")
        with self.assertRaises(ValueError):
            self.ci.extract(archive, self.tmp / "app", chosen)
        for files in ({}, {"a.deb": b"1", "b.deb": b"2"}, {"a.rpm": b"1"}, {"../a.deb": b"1"}):
            archive = self.zipped(files)
            chosen = self.ci.selection(*ci_run_fixture(archive.read_bytes()), 42, "x86_64")
            with self.subTest(files), self.assertRaises(ValueError):
                self.ci.extract(archive, self.tmp / "app", chosen)


@unittest.skipIf(yaml is None, "PyYAML unavailable on this runner")
class DryRunWorkflowTest(unittest.TestCase):
    """The dry run: an unpublished application may build an index, and nothing outside the run changes."""

    @classmethod
    def setUpClass(cls):
        cls.doc = yaml.safe_load(INDEX.read_text(encoding="utf-8"))
        cls.gate, cls.index = cls.doc["jobs"]["gate"], cls.doc["jobs"]["index"]

    def step(self, job, name):
        return next(s for s in steps_of(job) if name in (s.get("name"), s.get("id")))

    def gate_step(self, step, **env):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            run, artifacts = ci_run_fixture()
            db = {"assets": [{"name": "seforim-schema8.db.zst", "digest": "sha256:" + "d" * 64, "size": 5}]}
            for name, value in (("run", run), ("artifacts", artifacts), ("db", db)):
                (tmp / f"{name}.json").write_text(json.dumps(value))
            fake = tmp / "gh"
            fake.write_text(f"""#!/bin/bash
case "$2" in
  */actions/runs/42) cat {tmp}/run.json ;;
  */actions/runs/42/artifacts*name=otzaria-linux-deb) cat {tmp}/artifacts.json ;;
  repos/Otzaria/SeforimLibrary/releases/tags/v44-20261218123905) cat {tmp}/db.json ;;
  *) echo "unexpected gh $*" >&2; exit 1 ;;
esac
""")
            fake.chmod(0o755)
            out = tmp / "out"
            out.write_text("")
            done = subprocess.run(["bash", "-c", step["run"]], cwd=SCRIPTS.parent.parent, capture_output=True, text=True,
                                  env=dict(os.environ, PATH=f"{tmp}:{os.environ['PATH']}", RUNNER_TEMP=str(tmp),
                                           GITHUB_OUTPUT=str(out), OTZARIA_REPO="Otzaria/otzaria",
                                           GITHUB_REPOSITORY="Otzaria/SeforimLibrary", RUNNER_SELECTION="github", **env))
            return done.returncode, dict(l.split("=", 1) for l in out.read_text().splitlines()), done.stdout + done.stderr

    def test_a_ci_run_is_resolved_only_in_a_dry_run(self):
        step = self.step(self.gate, "otzaria")
        self.assertEqual(step["env"]["DRY_RUN"], "${{ inputs.dry_run }}")
        rc, out, log = self.gate_step(step, DRY_RUN="true", OTZARIA_RUN_ID="42", OTZARIA_REF_INPUT="")
        self.assertEqual(rc, 0, log)
        self.assertEqual(out, {"sha": "6" * 40, "ref": "y-ploni/search-engine-switch", "channel": "dry-run",
                               "release_tag": "", "release_id": "null", "released_shas": "", "app_run_id": "42"})
        for env in ({"OTZARIA_REF_INPUT": "0.9.98.3+809"}, {"OTZARIA_RUN_ID": "43"}, {"OTZARIA_RUN_ID": "4;2"}):
            env = {"DRY_RUN": "true", "OTZARIA_RUN_ID": "42", "OTZARIA_REF_INPUT": "", **env}
            self.assertNotEqual(self.gate_step(step, **env)[0], 0, env)
        for dry in ("false", ""):
            self.assertNotEqual(self.gate_step(step, DRY_RUN=dry, OTZARIA_RUN_ID="42", OTZARIA_REF_INPUT="")[0], 0)

    def test_a_dry_run_always_builds_and_takes_no_slot(self):
        rc, out, log = self.gate_step(self.step(self.gate, "stored"), RELEASE_TAG="v44-20261218123905",
                                      CHANNEL="dry-run", OTZARIA_SHA="6" * 40, RELEASED_SHAS="")
        self.assertEqual((rc, out), (0, {"db_sha": "d" * 64, "action": "build", "slot": ""}), log)

    def test_the_vectors_are_handed_no_released_target(self):
        # build-library-vectors.yml embeds only channel released, and reads the tag from the run's title.
        self.assertIn("'dry-run '", self.doc["run-name"])
        record = self.step(self.gate, "Record the release, revision and channel of this run")
        with tempfile.TemporaryDirectory() as tmp:
            done = subprocess.run(["bash", "-c", record["run"]], capture_output=True, text=True, env=dict(
                os.environ, RUNNER_TEMP=tmp, RELEASE_TAG="v44-20261218123905", OTZARIA_SHA="6" * 40, CHANNEL="dry-run",
                OTZARIA_RELEASE_TAG="", OTZARIA_RELEASE_ID="null", ACTION="build", SLOT=""))
            self.assertEqual(done.returncode, 0, done.stderr)
            self.assertEqual(json.loads(done.stdout)["channel"], "dry-run")

    def test_only_a_released_channel_reaches_a_release_or_the_vectors(self):
        for step in steps_of(self.index):
            if re.search(r"release upload|--method DELETE|delete-asset|index_handoff", step.get("run", "")):
                self.assertTrue(step["if"].startswith("env.CHANNEL == 'released'"), step["name"])
        kept = [s for s in steps_of(self.index) if str(s.get("uses", "")).startswith("actions/upload-artifact")]
        self.assertEqual([(s["with"]["name"], s["if"]) for s in kept],
                         [("library-index-dry-run", "env.CHANNEL == 'dry-run'"),
                          ("library-index-dry-run-log", "env.CHANNEL == 'dry-run'")])
        # a dry run of the vectors reads the provenance there, without the archive
        self.assertIn("/parts/*.provenance.json", kept[1]["with"]["path"])
        published = self.step(self.index, "Download and verify the published application binary")
        ci = self.step(self.index, "Download and verify the CI application of a dry run")
        self.assertEqual(published["if"], "env.OTZARIA_APP_RUN_ID == ''")
        self.assertEqual(ci["if"], "env.OTZARIA_APP_RUN_ID != '' && env.CHANNEL == 'dry-run'")

    def test_the_runtime_image_carries_the_openmp_runtime_of_the_new_engine(self):
        self.assertRegex(self.step(self.index, "Prepare the application runtime image")["run"], r"\blibgomp1\b")


@unittest.skipIf(yaml is None, "PyYAML unavailable on this runner")
class IndexBuildReplayTest(unittest.TestCase):
    """Run the real build and pack steps of the workflow over a tiny application of each engine."""

    # bounded_run without a container: the same paths, mapped onto the work directory.
    BOUNDED = """bounded_run() {
  shift 2
  while [ "$1" != "$BUILDER_IMAGE" ]; do shift; done; shift
  if [ "$2" = /scripts/with_xvfb.sh ]; then shift 2; fi
  local arg; local -a args=()
  for arg in "$@"; do arg=${arg/#\\/work/$WORK}; args+=("${arg/#\\/scripts/$SCRIPTS_DIR}"); done
  "${args[@]}"
}
"""
    OLD = {"searchEngine": "otzaria_search_engine", "indexFormat": "otzaria-search-index", "indexSchemaVersion": 10,
           "searchEngineVersion": "7.0.1", "lineTextVersion": 4, "minReadableSchemaVersion": 10}
    NEW = {"searchEngine": "otzaria_search", "indexFormat": "otzaria_search", "indexSchemaVersion": "tantivy23",
           "searchEngineVersion": "0.3.1", "lineTextVersion": None, "minReadableSchemaVersion": None}

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp()).resolve()
        self.addCleanup(shutil.rmtree, self.tmp)
        self.doc = yaml.safe_load(INDEX.read_text(encoding="utf-8"))

    def step(self, name):
        return next(s for s in steps_of(self.doc["jobs"]["index"]) if s.get("name") == name)["run"]

    def replay(self, identity, index_files, log, channel="released"):
        work, cwd, fakes = self.tmp / "work", self.tmp / "cwd", self.tmp / "bin"
        for path in (work / "app", work / "books/\u05ea\u05dc\u05de\u05d5\u05d3 \u05d1\u05d1\u05dc\u05d9", work / "data",
                     work / "parts", cwd / ".github", fakes):
            path.mkdir(parents=True)
        shutil.copytree(SCRIPTS, cwd / ".github/scripts", ignore=shutil.ignore_patterns("vectors", "__pycache__"))
        (cwd / ".github/scripts/bounded_docker_run.sh").write_text(self.BOUNDED)
        (work / "books/seforim.db").write_bytes(b"db")
        (work / "app-identity.json").write_text(json.dumps({
            "appVersion": "0.9.99+99900", "semanticModels": {}, "requiredSemanticModels": [],
            "runtimeApp": {}, "sourceExpectation": {}, **identity}))
        (work / "released-app.json").write_text('{"format": "otzaria-released-app-v1"}')
        app = work / "app/otzaria"
        app.write_text(f"""#!{sys.executable}
import json, sys
from pathlib import Path
index = Path(sys.argv[sys.argv.index("--index") + 1])
for name, content in json.loads({json.dumps(json.dumps(index_files))}).items():
    path = index / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content)
print({log!r})
""", encoding="utf-8")
        app.chmod(0o755)
        (fakes / "sudo").write_text("#!/bin/sh\nexit 0\n")
        (fakes / "sudo").chmod(0o755)
        engine = identity["searchEngine"]
        variables = self.tmp / "env"
        variables.write_text("")
        env = dict(os.environ, PATH=f"{fakes}:{os.environ['PATH']}", WORK=str(work), SCRIPTS_DIR=str(SCRIPTS),
                   BUILDER_IMAGE="image", GITHUB_WORKSPACE=str(cwd), GITHUB_ENV=str(variables), INDEX_ENGINE=engine)
        built = subprocess.run(["bash", "-c", self.step("Build the index with the verified published application")],
                               cwd=cwd, env=env, capture_output=True, text=True)
        self.log = built.stdout + built.stderr
        if built.returncode:
            return None
        env.update(dict(line.split("=", 1) for line in variables.read_text().splitlines()))
        env.update(INDEX_ARCHIVE="otzaria-library-index.tar.zst", PROVENANCE_ASSET="otzaria-library-index.provenance.json",
                   RELEASE_TAG="v44-20261218123905", SEFORIM_DB_ZST_SHA256="d" * 64, TALMUD_BAVLI_SHA256="e" * 64,
                   TALMUD_VOLUMES_DIGEST="f" * 64, TALMUD_VOLUMES="38", SEARCH_ENGINE_VERSION=identity["searchEngineVersion"],
                   OTZARIA_REPO="Otzaria/otzaria", OTZARIA_REF="ref", OTZARIA_SHA="6" * 40, OTZARIA_RUN_ID="42",
                   OTZARIA_RELEASE_TAG="0.9.99", CHANNEL=channel, GITHUB_RUN_ID="7", PART_SIZE="1992294400")
        packed = subprocess.run(["bash", "-c", self.step("Pack, describe and split the index")],
                                cwd=cwd, env=env, capture_output=True, text=True)
        self.assertEqual(packed.returncode, 0, packed.stdout + packed.stderr)
        return json.loads((work / "parts/otzaria-library-index.provenance.json").read_text())

    COUNT = "\u05e0\u05de\u05e6\u05d0\u05d5 8410 \u05e1\u05e4\u05e8\u05d9\u05dd; ..."
    SEGMENT = "0123456789abcdef0123456789abcdef.idx"

    def old_index(self):
        return {"meta.json": "{}", self.SEGMENT: "x", "otzaria_index_meta.json": json.dumps({
            "format": "otzaria-search-index", "schema_version": 10, "engine_version": "7.0.1", "line_text_version": 4})}

    def new_index(self, **meta):
        payload = '{"lines":12,"db":"5|x","notes":1,"note_layout":"otzaria"}'
        return {"library/meta.json": json.dumps({"segments": [{}, {}], "payload": payload}),
                "library/" + self.SEGMENT: "x", "otzaria_index_meta.json": json.dumps({
                    "format": "otzaria_search", "schema_version": "tantivy23", "engine_version": "0.3.1",
                    "options": {"positions": True, "keepMarks": True, "textParts": True}, **meta})}

    def owned(self, provenance):
        """The release's ownership check knows a closed set of keys: none may be added here alone."""
        import verify_release_asset_ownership as ownership
        known = ownership.INDEX_PROVENANCE_KEYS | ownership.INDEX_CATALOG_KEYS | ownership.INDEX_ADDED_KEYS
        self.assertLessEqual(set(provenance), known)
        self.assertLessEqual(ownership.INDEX_PROVENANCE_KEYS, set(provenance))

    def test_the_published_engine_builds_as_before(self):
        provenance = self.replay(self.OLD, self.old_index(), self.COUNT + "\noptimize: 40 -> 6 segments in 3s")
        self.assertIsNotNone(provenance, self.log)
        self.owned(provenance)
        self.assertEqual([provenance[k] for k in ("indexFormat", "indexSchemaVersion", "lineTextVersion",
                                                  "searchEngineVersion", "catalogueBooks", "indexSegments", "channel")],
                         ["otzaria-search-index", 10, 4, "7.0.1", 8410, 6, "released"])
        self.assertIn(self.SEGMENT[:32], self.log)

    def test_the_new_engine_is_described_from_its_own_index(self):
        provenance = self.replay(self.NEW, self.new_index(line_text_version=4), self.COUNT)
        self.assertIsNotNone(provenance, self.log)
        self.owned(provenance)
        self.assertEqual([provenance[k] for k in ("indexFormat", "indexSchemaVersion", "lineTextVersion",
                                                  "searchEngineVersion", "catalogueBooks", "indexSegments")],
                         ["otzaria_search", "tantivy23", 4, "0.3.1", 8410, 2])
        self.assertIn(self.SEGMENT[:32], self.log)
        self.assertNotIn("::warning::", self.log)
        names = subprocess.run(["tar", "--zstd", "-tf", str(self.tmp / "work/parts/otzaria-library-index.tar.zst")],
                               capture_output=True, text=True, check=True).stdout.split()
        for name in ("index/otzaria_index_meta.json", "index/.otzaria_prebuilt_index", "index/library/meta.json"):
            self.assertIn(name, names)

    def test_a_dry_run_provenance_names_no_release(self):
        provenance = self.replay(self.NEW, self.new_index(), self.COUNT, channel="dry-run")
        self.assertEqual((provenance["channel"], provenance["otzaria"]["releaseTag"], provenance["otzaria"]["runId"],
                          provenance["lineTextVersion"]), ("dry-run", None, "42", None))

    def test_the_new_engine_must_still_print_its_book_count(self):
        self.assertIsNone(self.replay(self.NEW, self.new_index(), "done"))
        self.assertIn("printed no book count", self.log)

    def test_an_index_of_another_engine_is_never_packed(self):
        self.assertIsNone(self.replay(self.NEW, self.old_index(), self.COUNT))
        self.assertIn("differs from the released engine expectation", self.log)


if __name__ == "__main__":
    unittest.main()
