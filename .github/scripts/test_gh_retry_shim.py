#!/usr/bin/env python3
"""Hermetic tests for gh_retry_shim.sh: a fake `gh` behind the shim on PATH."""
from __future__ import annotations

import os
import re
import shutil
import subprocess
import tempfile
import textwrap
import unittest
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent
SHIM = SCRIPTS_DIR / "gh_retry_shim.sh"
WORKFLOW = SCRIPTS_DIR.parent / "workflows" / "manual-generate-release.yml"

# The fake records each call's argv, then plays the next scripted outcome:
# "ok" succeeds (prints a body), anything else is "<exit>|<stderr>|<stdout>".
FAKE_GH = textwrap.dedent(
    """\
    #!/usr/bin/env bash
    printf '%s\\n' "$*" >> "$FAKE_DIR/calls"
    n=$(wc -l < "$FAKE_DIR/calls" | tr -d ' ')
    line=$(sed -n "${n}p" "$FAKE_DIR/script")
    if [ -z "$line" ] || [ "$line" = ok ]; then echo '{"ok":true}'; exit 0; fi
    IFS='|' read -r rc err out <<<"$line"
    [ -n "$out" ] && echo "$out"
    echo "$err" >&2
    exit "$rc"
    """
)


class GhRetryShimTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.real_dir = root / "real"
        self.shim_dir = root / "shim"
        self.real_dir.mkdir()
        self.shim_dir.mkdir()
        self.scratch = root / "scratch"
        self.scratch.mkdir()
        fake = self.real_dir / "gh"
        fake.write_text(FAKE_GH)
        fake.chmod(0o755)
        shim = self.shim_dir / "gh"
        shim.write_bytes(SHIM.read_bytes())
        shim.chmod(0o755)
        self.root = root

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def run_gh(self, outcomes: list[str], *args: str, binary: bool = False, **overrides) -> tuple[subprocess.CompletedProcess, list[str]]:
        (self.root / "script").write_text("".join(o + "\n" for o in outcomes))
        env = dict(os.environ)
        env.update(
            PATH=f"{self.shim_dir}:{self.real_dir}:{os.environ['PATH']}",
            FAKE_DIR=str(self.root),
            RUNNER_TEMP=str(self.scratch),
            GH_RETRY_ATTEMPTS="5",
            GH_RETRY_SLEEP_UNIT="0",
        )
        env.update(overrides)
        proc = subprocess.run(["gh", *args], env=env, capture_output=True, text=not binary, timeout=10)
        calls_file = self.root / "calls"
        calls = calls_file.read_text().splitlines() if calls_file.exists() else []
        self.assertEqual(list(self.scratch.iterdir()), [], "retry files leaked")
        return proc, calls

    def test_download_retries_tls_timeout_then_clobbers(self) -> None:
        proc, calls = self.run_gh(
            ["1|Get \"https://x\": net/http: TLS handshake timeout|", "ok"],
            "release", "download", "T", "-p", "linker_links.zst", "-D", "build/linker",
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(len(calls), 2)
        self.assertNotIn("--clobber", calls[0])
        self.assertTrue(calls[1].endswith("--clobber"))
        self.assertIn("::warning::gh release download: transient failure (attempt 1/5", proc.stderr)

    def test_download_gives_up_after_max_attempts(self) -> None:
        proc, calls = self.run_gh(["1|read: connection reset by peer|"] * 9, "release", "download", "T")
        self.assertEqual(proc.returncode, 1)
        self.assertEqual(len(calls), 5)

    def test_stdout_download_discards_the_failed_prefix(self) -> None:
        proc, calls = self.run_gh(
            ['1|i/o timeout|{"size":', '0||{"size":123,"sha256":"abc"}'],
            "release", "download", "T", "-p", "db.manifest.json", "-O", "-",
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(len(calls), 2)
        self.assertEqual(proc.stdout, '{"size":123,"sha256":"abc"}\n')

    def test_stdout_download_exhaustion_emits_no_partial_content(self) -> None:
        proc, calls = self.run_gh(
            ['1|i/o timeout|partial'] * 5, "release", "download", "T", "--output=-"
        )
        self.assertEqual(proc.returncode, 1)
        self.assertEqual(len(calls), 5)
        self.assertEqual(proc.stdout, "")

    def test_skip_existing_does_not_retry_a_partial_download(self) -> None:
        fake = self.real_dir / "gh"
        fake.write_text('''#!/usr/bin/env bash
printf '%s\\n' "$*" >> "$FAKE_DIR/calls"
if [ -f "$FAKE_DIR/partial" ]; then exit 0; fi
printf partial > "$FAKE_DIR/partial"
echo 'i/o timeout' >&2
exit 1
''')
        proc, calls = self.run_gh([], "release", "download", "T", "--skip-existing")
        self.assertEqual(proc.returncode, 1, "retry must not report a partial file as successfully skipped")
        self.assertEqual(len(calls), 1)

    def test_binary_stdout_is_emitted_once_without_transformation(self) -> None:
        (self.real_dir / "gh").write_text(r'''#!/usr/bin/env bash
printf '%s\n' "$*" >> "$FAKE_DIR/calls"
if [ ! -f "$FAKE_DIR/attempted" ]; then
  touch "$FAKE_DIR/attempted"
  printf '\000\377partial'
  echo 'unexpected EOF' >&2
  exit 1
fi
printf '\000\377\001\200complete'
''')
        proc, calls = self.run_gh([], "release", "download", "T", "-O", "-", binary=True)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(proc.stdout, b"\x00\xff\x01\x80complete")
        self.assertEqual(len(calls), 2)

    @unittest.skipUnless(shutil.which("jq"), "jq unavailable")
    def test_real_split_metadata_consumer_gets_only_the_successful_json(self) -> None:
        (self.root / "script").write_text('1|i/o timeout|{"size":\n0||{"size":123,"sha256":"abc"}\n')
        env = dict(os.environ, PATH=f"{self.shim_dir}:{self.real_dir}:{os.environ['PATH']}",
                   FAKE_DIR=str(self.root), RUNNER_TEMP=str(self.scratch), GH_RETRY_SLEEP_UNIT="0")
        result = subprocess.run(
            ["bash", "-c", 'set -euo pipefail; source "$1"; split_full_db_meta T db.zst Other/repo',
             "split-metadata", str(SCRIPTS_DIR / "db_asset_names.sh")],
            env=env, text=True, capture_output=True, timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, "123\tsha256:abc\n")
        self.assertIn("-R Other/repo", (self.root / "calls").read_text())
        self.assertEqual(list(self.scratch.iterdir()), [])

    def test_directory_retry_overwrites_only_the_failed_attempts_partial_file(self) -> None:
        (self.real_dir / "gh").write_text('''#!/usr/bin/env bash
printf '%s\\n' "$*" >> "$FAKE_DIR/calls"
if [ -f "$FAKE_DIR/partial" ]; then
  case " $* " in *" --clobber "*) printf complete > "$FAKE_DIR/partial"; exit 0 ;; esac
  echo 'already exists' >&2; exit 1
fi
printf partial > "$FAKE_DIR/partial"
echo 'i/o timeout' >&2
exit 1
''')
        proc, calls = self.run_gh([], "release", "download", "T", "-R", "Other/repo", "--dir", "build")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual((self.root / "partial").read_text(), "complete")
        self.assertEqual(len(calls), 2)
        self.assertIn("-R Other/repo", calls[1])

    def test_existing_clobber_flag_is_not_duplicated(self) -> None:
        proc, calls = self.run_gh(["1|i/o timeout|", "ok"], "release", "download", "T", "--clobber")
        self.assertEqual(proc.returncode, 0)
        self.assertEqual(calls[1].count("--clobber"), 1)

    def test_final_download_failure_keeps_exit_and_stderr_without_emitting_partial_stdout(self) -> None:
        proc, calls = self.run_gh(["17|HTTP 404: not found|partial"], "release", "download", "T", "-O", "-")
        self.assertEqual(proc.returncode, 17)
        self.assertEqual(len(calls), 1)
        self.assertEqual(proc.stdout, "")
        self.assertEqual(proc.stderr, "HTTP 404: not found\n")

    def test_stdout_delivery_failure_is_not_reported_as_success_or_retried(self) -> None:
        cat = self.real_dir / "cat"
        cat.write_text("#!/usr/bin/env bash\nexit 23\n")
        cat.chmod(0o755)
        proc, calls = self.run_gh(["ok"], "release", "download", "T", "-O", "-")
        self.assertEqual(proc.returncode, 23)
        self.assertEqual(len(calls), 1)

    def test_invalid_retry_settings_fail_without_running_gh(self) -> None:
        for overrides in ({"GH_RETRY_ATTEMPTS": "0"}, {"GH_RETRY_ATTEMPTS": "bad"},
                          {"GH_RETRY_ATTEMPTS": "9999999999999999999999999"},
                          {"GH_RETRY_SLEEP_UNIT": "-1"}, {"GH_RETRY_SLEEP_UNIT": "08"}):
            with self.subTest(overrides=overrides):
                proc, calls = self.run_gh(["ok"], "release", "download", "T", **overrides)
                self.assertEqual(proc.returncode, 2)
                self.assertEqual(calls, [])

    def test_temp_directory_failure_does_not_run_the_download(self) -> None:
        proc, calls = self.run_gh(["ok"], "release", "download", "T", RUNNER_TEMP=str(self.root / "absent"))
        self.assertNotEqual(proc.returncode, 0)
        self.assertEqual(calls, [])

    def test_download_permanent_errors_are_not_retried(self) -> None:
        for err in (
            "build/linker/x already exists (use `--clobber` to overwrite file or `--skip-existing` to skip file)",
            "release not found",
            "no assets match the file pattern",
            "HTTP 404: Not Found",
        ):
            with self.subTest(err=err):
                (self.root / "calls").unlink(missing_ok=True)
                proc, calls = self.run_gh([f"1|{err}|"], "release", "download", "T")
                self.assertEqual(proc.returncode, 1)
                self.assertEqual(len(calls), 1)
                self.assertIn(err, proc.stderr)

    def test_skip_existing_is_never_combined_with_clobber(self) -> None:
        proc, calls = self.run_gh(
            ["1|i/o timeout|", "ok"], "release", "download", "T", "--skip-existing"
        )
        self.assertEqual(proc.returncode, 1)
        self.assertEqual(len(calls), 1)
        self.assertNotIn("--clobber", calls[0])

    def test_api_get_retries_and_hides_failed_body(self) -> None:
        proc, calls = self.run_gh(
            ['1|gh: Server Error (HTTP 502)|{"message":"Bad Gateway"}', "ok"],
            "api", "repos/o/r/actions/runs/1", "--jq", ".run_attempt",
        )
        self.assertEqual(proc.returncode, 0)
        self.assertEqual(len(calls), 2)
        self.assertEqual(proc.stdout, '{"ok":true}\n')

    def test_api_final_failure_keeps_body_and_exit_code(self) -> None:
        proc, calls = self.run_gh(['1|gh: Not Found (HTTP 404)|{"message":"Not Found"}'], "api", "repos/o/r/x")
        self.assertEqual(proc.returncode, 1)
        self.assertEqual(len(calls), 1)
        self.assertEqual(proc.stdout, '{"message":"Not Found"}\n')

    def test_writes_and_other_commands_pass_through_once(self) -> None:
        for args in (
            ("api", "repos/o/r/dispatches", "--method", "POST", "--input", "-"),
            ("api", "-X", "PATCH", "repos/o/r/releases/1"),
            ("api", "repos/o/r/issues", "-f", "title=x"),
            ("release", "upload", "T", "f"),
            ("run", "list"),
        ):
            with self.subTest(args=args):
                (self.root / "calls").unlink(missing_ok=True)
                proc, calls = self.run_gh(["1|HTTP 502|"], *args)
                self.assertEqual(proc.returncode, 1)
                self.assertEqual(len(calls), 1)

    def test_explicit_get_is_retried(self) -> None:
        proc, calls = self.run_gh(["1|HTTP 503|", "ok"], "api", "-X", "GET", "repos/o/r/x")
        self.assertEqual(proc.returncode, 0)
        self.assertEqual(len(calls), 2)

    def test_shim_never_calls_itself(self) -> None:
        env = dict(os.environ, PATH=f"{self.shim_dir}:/usr/bin:/bin", FAKE_DIR=str(self.root))
        if any(Path(d, "gh").exists() for d in ("/usr/bin", "/bin")):
            self.skipTest("a real gh in /usr/bin or /bin")
        proc = subprocess.run(["gh", "--version"], env=env, capture_output=True, text=True)
        self.assertEqual(proc.returncode, 127)
        self.assertIn("no real gh on PATH", proc.stderr)

    def test_installed_first_on_path_in_both_jobs(self) -> None:
        text = WORKFLOW.read_text(encoding="utf-8")
        self.assertEqual(text.count("- name: Retry transient gh reads"), 2)
        self.assertIn('install -m 0755 .github/scripts/gh_retry_shim.sh "$shim_dir/gh"', text)
        self.assertIn(
            'install -m 0755 .pipeline-control/.github/scripts/gh_retry_shim.sh "$shim_dir/gh"', text
        )
        self.assertEqual(text.count('echo "$shim_dir" >> "$GITHUB_PATH"'), 2)
        # Before the first download of each job.
        reconcile = text.index("  reconcile:")
        build = text.index("  build-and-release:")
        shim_positions = [i for i in range(len(text)) if text.startswith("- name: Retry transient gh reads", i)]
        command = re.compile(r"^\s+(?:if ! )?gh release download ", re.M)
        first_dl_reconcile = command.search(text, reconcile).start()
        first_dl_build = command.search(text, build).start()
        self.assertLess(reconcile, shim_positions[0])
        self.assertLess(shim_positions[0], first_dl_reconcile)
        self.assertLess(build, shim_positions[1])
        self.assertLess(shim_positions[1], first_dl_build)


if __name__ == "__main__":
    unittest.main()
