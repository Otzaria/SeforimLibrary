"""Execute the notification step with a local gh stub; never dispatch a workflow."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

try:
    import yaml
except ImportError:
    yaml = None

WORKFLOW = Path(__file__).resolve().parents[2] / "workflows" / "build-library-vectors.yml"


@unittest.skipIf(yaml is None or not shutil.which("bash"), "requires PyYAML and bash")
class NotificationRecovery(unittest.TestCase):
    def run_notification(self, status):
        workflow = yaml.safe_load(WORKFLOW.read_text())
        job = workflow["jobs"]["refresh_assistant"]
        self.assertEqual(job["needs"], ["gate", "vectors"])
        self.assertIn("needs.vectors.result == 'success'", job["if"])
        self.assertIn("needs.gate.outputs.mode != 'dry-run'", job["if"])
        step, = job["steps"]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            gh = root / "gh"
            gh.write_text(
                f"#!{sys.executable}\n"
                "import json, os, sys\n"
                "with open(os.environ['CALLS'], 'a') as stream:\n"
                "    stream.write(json.dumps(sys.argv[1:]) + '\\n')\n"
                "raise SystemExit(int(os.environ['STATUS']))\n"
            )
            timeout = root / "timeout"
            timeout.write_text('#!/bin/sh\n[ "$1" = 120 ] || exit 99\nshift\nexec "$@"\n')
            gh.chmod(0o755)
            timeout.chmod(0o755)
            summary = root / "summary"
            calls = root / "calls"
            result = subprocess.run(
                ["bash", "-c", step["run"]], capture_output=True, text=True,
                env={**os.environ, "PATH": f"{root}{os.pathsep}{os.environ['PATH']}",
                     "GITHUB_STEP_SUMMARY": str(summary), "GITHUB_RUN_ID": "123",
                     "GITHUB_REPOSITORY": "Otzaria/SeforimLibrary", "CALLS": str(calls),
                     "STATUS": str(status), "GH_TOKEN": "fixture-token-must-stay-private"},
            )
            self.assertEqual([json.loads(line) for line in calls.read_text().splitlines()], [[
                "workflow", "run", "library-release-sync.yml", "--repo", "Otzaria/otzaria", "--ref", "dev",
            ]])
            text = summary.read_text() if summary.exists() else ""
            self.assertNotIn("fixture-token-must-stay-private", result.stdout + result.stderr + text)
            return result, text

    def test_success_has_no_failure_or_recovery_message(self):
        result, summary = self.run_notification(0)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(summary, "")
        self.assertNotIn("::error::", result.stdout)

    def test_dispatch_failure_stays_red_and_retries_only_failed_jobs(self):
        for status in (1, 124):
            with self.subTest(status=status):
                result, summary = self.run_notification(status)
                self.assertEqual(result.returncode, status, result.stderr)
                self.assertIn("::error::Vectors were built successfully", result.stdout)
                self.assertIn("Actions write access to Otzaria/otzaria", result.stdout)
                self.assertIn("    gh run rerun 123 --repo Otzaria/SeforimLibrary --failed", summary)
                self.assertNotIn("workflow run", summary)


if __name__ == "__main__":
    unittest.main()
