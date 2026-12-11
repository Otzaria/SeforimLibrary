#!/usr/bin/env python3
"""Focused, offline checks for the temporary diagnostic branch only."""
import contextlib
import copy
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import yaml

ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = ROOT / ".github/workflows/manual-generate-release.yml"
workflow = yaml.safe_load(WORKFLOW.read_text())
step = workflow["jobs"]["netprobe"]["steps"][0]["run"]
source = step.split("<<'PY'\n", 1)[1].split("\nPY\n", 1)[0]
scope = {"__name__": "netprobe_under_test"}
exec(compile(source, str(WORKFLOW), "exec"), scope)
Probe, ProbeError = scope["Probe"], scope["ProbeError"]
REPO, TARGET, REF, ASSET, SIZE = (scope[key] for key in ("REPO", "TARGET", "REF", "ASSET", "SIZE"))


class FakeProbe(Probe):
    def __init__(self, scenario="success"):
        super().__init__()
        self.scenario = scenario
        self.remote = None
        self.posts = 0
        self.deletes = []
        self.uploads = 0
        self.remote_listings = 0
        self.calls = []
        if scenario == "existing-draft":
            self.remote = {
                "id": 987, "tag_name": self.tag, "name": self.tag,
                "target_commitish": TARGET, "draft": True, "published_at": None,
                "body": "someone else's draft", "assets": [],
            }

    def api(self, path, deadline, method="GET", payload=None, allow_404=False, paginate=False):
        self.calls.append((method, path))
        if "/git/ref/" in path:
            assert method == "GET"
            return {"ref": "existing"} if self.scenario == "existing-tag" else None
        if "?per_page=" in path:
            if self.remote and self.posts:
                self.remote_listings += 1
                if self.scenario in ("post-create-lag", "create-response-lost-lag") and self.remote_listings < 3:
                    return [[]]
                if self.scenario == "duplicate-after-create":
                    return [[copy.deepcopy(self.remote), dict(self.remote, id=987, body="different owner")]]
            return [[copy.deepcopy(self.remote)]] if self.remote else [[]]
        if method == "POST":
            self.posts += 1
            self.remote = dict(payload, id=456, published_at=None, assets=[],
                upload_url=f"https://uploads.github.com/repos/{REPO}/releases/456/assets{{?name,label}}")
            if self.scenario in ("create-response-lost", "create-response-lost-lag"):
                raise ProbeError("GitHub POST: HTTP 408")
            return copy.deepcopy(self.remote)
        assert path == f"repos/{REPO}/releases/456", path
        if method == "DELETE":
            self.deletes.append(456)
            if self.scenario == "delete-fails":
                raise ProbeError("GitHub DELETE: HTTP 503")
            self.remote = None
            if self.scenario == "delete-response-lost":
                raise ProbeError("GitHub DELETE: bounded timeout")
            return {}
        assert method == "GET"
        return copy.deepcopy(self.remote)

    def invoke(self, args, deadline, seconds, label, data=None, env=None):
        if args == ["gh", "--version"]:
            return subprocess.CompletedProcess(args, 0, b"gh version 2.45.0 (Ubuntu package)\n", b"")
        if args[0] == "tailscale":
            return subprocess.CompletedProcess(args, 0, json.dumps(
                {"Self": {"TailscaleIPs": ["100.82.8.41"]}}).encode(), b"")
        if args[:3] == ["gh", "release", "upload"]:
            self.uploads += 1
            assert seconds <= 90
            assert "--clobber" not in args
            if self.scenario == "upload-timeout":
                raise ProbeError("Linux gh upload: bounded timeout")
            if self.scenario == "upload-408":
                return subprocess.CompletedProcess(args, 1, b"", b"HTTP 408 raw-stderr-secret-fixture")
            self.remote["assets"] = [{
                "id": 123, "name": ASSET, "size": SIZE,
                "digest": "sha256:" + hashlib.sha256(self.payload.read_bytes()).hexdigest(),
            }]
            return subprocess.CompletedProcess(args, 0, b"", b"")
        raise AssertionError("unexpected invocation")


class NetprobeChecks(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.env = patch.dict(os.environ, {
            "GITHUB_REPOSITORY": REPO, "GITHUB_REF": REF, "GITHUB_SHA": "a" * 40,
            "GITHUB_RUN_ID": "12345", "GITHUB_RUN_ATTEMPT": "1",
            "PROBE_TRANSPORT": "linux-gh", "RUNNER_TEMP": self.temp.name,
            "GH_TOKEN": "synthetic-token-fixture",
        })
        self.env.start()
        self.addCleanup(self.env.stop)
        sleep = patch.object(scope["time"], "sleep")
        sleep.start()
        self.addCleanup(sleep.stop)
        (Path(self.temp.name) / "netprobe-12345-1").mkdir()

    def execute(self, scenario):
        probe = FakeProbe(scenario)
        output = io.StringIO()
        with patch.dict(scope, {"Probe": lambda: probe}), patch.object(sys, "argv", ["probe"]), contextlib.redirect_stdout(output):
            result = scope["main"]()
        self.assertNotIn("synthetic-token-fixture", output.getvalue())
        self.assertNotIn("raw-stderr-secret-fixture", output.getvalue())
        return probe, result, output.getvalue()

    def owned_probe(self):
        probe = FakeProbe()
        probe.receipt = {
            "repo": REPO, "tag": probe.tag, "target": TARGET,
            "workflow_sha": probe.workflow_sha,
            "marker": "netprobe ownership " + "c" * 32 + "\nworkflow " + probe.workflow_sha,
            "id": 456, "created_here": True, "creation_attempted": True,
            "cleaned": False,
        }
        probe.remote = {
            "id": 456, "tag_name": probe.tag, "name": probe.tag,
            "target_commitish": TARGET, "draft": True, "published_at": None,
            "body": probe.receipt["marker"], "assets": [],
        }
        return probe

    def test_success_verifies_hash_and_cleans(self):
        probe, result, output = self.execute("success")
        self.assertEqual(result, 0)
        self.assertEqual((probe.posts, probe.uploads, probe.deletes), (1, 1, [456]))
        self.assertIn("VERIFIED transport=linux-gh bytes=8388608 sha256=", output)
        self.assertIsNone(probe.remote)
        self.assertFalse(probe.payload.exists())

    def test_failed_upload_still_cleans_exact_draft(self):
        for scenario in ("upload-408", "upload-timeout"):
            with self.subTest(scenario=scenario):
                probe, result, output = self.execute(scenario)
                self.assertEqual(result, 1)
                self.assertEqual((probe.posts, probe.uploads, probe.deletes), (1, 1, [456]))
                self.assertIsNone(probe.remote)
                if scenario == "upload-408":
                    self.assertIn("HTTP 408", output)

    def test_lost_create_response_recovers_nonce_and_cleans(self):
        for scenario in ("create-response-lost", "create-response-lost-lag"):
            with self.subTest(scenario=scenario):
                probe, result, _ = self.execute(scenario)
                self.assertEqual(result, 1)
                self.assertEqual((probe.posts, probe.uploads, probe.deletes), (1, 0, [456]))
                self.assertTrue(probe.receipt["created_here"])
                self.assertTrue(probe.receipt["cleaned"])

    def test_post_create_listing_lag_is_bounded_and_can_settle(self):
        probe, result, _ = self.execute("post-create-lag")
        self.assertEqual(result, 0)
        self.assertEqual(probe.remote_listings, 3)
        self.assertEqual(probe.uploads, 1)

    def test_duplicate_after_create_prevents_tag_based_upload(self):
        probe, result, _ = self.execute("duplicate-after-create")
        self.assertEqual(result, 1)
        self.assertEqual((probe.posts, probe.uploads, probe.deletes), (1, 0, [456]))

    def test_preexisting_tag_or_draft_prevents_all_writes(self):
        for scenario in ("existing-tag", "existing-draft"):
            with self.subTest(scenario=scenario):
                probe, result, _ = self.execute(scenario)
                self.assertEqual(result, 1)
                self.assertEqual((probe.posts, probe.uploads, probe.deletes), (0, 0, []))

    def test_cleanup_refuses_changed_identity_or_other_assets(self):
        changes = {
            "id": 457, "tag_name": "other", "name": "other",
            "target_commitish": "b" * 40, "draft": False,
            "published_at": "2026-12-11T00:00:00Z", "body": "other",
            "assets": [{"name": "unrelated.bin"}],
        }
        for key, value in changes.items():
            with self.subTest(field=key):
                probe = self.owned_probe()
                probe.remote[key] = value
                with self.assertRaises(ProbeError):
                    probe.cleanup()
                self.assertEqual(probe.deletes, [])

    def test_recovery_never_adopts_unrelated_nonce(self):
        probe = self.owned_probe()
        probe.receipt.update(id=None, created_here=False)
        probe.remote["body"] = "different nonce"
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertFalse(probe.cleanup())
        self.assertEqual(probe.deletes, [])
        self.assertFalse(probe.receipt["created_here"])

    def test_lost_delete_response_is_reconciled(self):
        probe, result, _ = self.execute("delete-response-lost")
        self.assertEqual(result, 0)
        self.assertEqual(probe.deletes, [456])
        self.assertTrue(probe.receipt["cleaned"])

    def test_cleanup_failure_is_failure_and_exposes_only_safe_identity(self):
        probe, result, output = self.execute("delete-fails")
        self.assertEqual(result, 1)
        self.assertEqual(probe.deletes, [456, 456])
        self.assertIn(f"https://api.github.com/repos/{REPO}/releases/456", output)
        self.assertNotIn("Authorization", output)

    def test_windows_auth_is_stdin_only_with_tls_and_time_bounds(self):
        probe = self.owned_probe()
        calls = []
        def invoke(args, deadline, seconds, label, data=None, env=None):
            calls.append((args, seconds, data, env))
            if args[0] == "wslpath":
                return subprocess.CompletedProcess(args, 0, b"\\\\wsl.localhost\\Ubuntu\\tmp\\payload.bin\n", b"")
            return subprocess.CompletedProcess(args, 0, b'{}\nNETPROBE_META:201:0:8388608', b"")
        probe.invoke = invoke
        release = dict(probe.remote, upload_url=f"https://uploads.github.com/repos/{REPO}/releases/456/assets{{?name,label}}")
        with contextlib.redirect_stdout(io.StringIO()):
            probe.windows_upload(release, 9999999999)
        args, seconds, data, env = calls[-1]
        self.assertEqual(args[1:], ["-q", "--no-insecure", "--no-location", "--config", "-"])
        self.assertEqual(seconds, 90)
        self.assertNotIn("synthetic-token-fixture", repr(args))
        self.assertIn(b"Authorization: Bearer synthetic-token-fixture", data)
        self.assertIn(b'max-time = "85"', data)
        for key in ("GH_TOKEN", "GITHUB_TOKEN", "PIPELINE_TOKEN"):
            self.assertNotIn(key, env)

    def test_api_failure_classes_never_expose_raw_stderr(self):
        cases = (
            (b"unknown flag: --hostname", "CLI option rejected"),
            (b"To get started with GitHub CLI, please run: gh auth login", "authentication unavailable"),
            (b"tls: failed to verify certificate: x509: unknown authority", "TLS certificate verification failed"),
            (b"dial tcp: lookup api.github.com: no such host", "DNS lookup failed"),
            (b"proxyconnect tcp: connection refused", "proxy connection failed"),
            (b"context deadline exceeded", "network timeout"),
            (b"gh: Bad credentials (HTTP 401)", "HTTP 401"),
            (b"unrecognized transport failure", "unclassified client or transport failure"),
        )
        for stderr, expected in cases:
            with self.subTest(expected=expected):
                probe = Probe()
                result = subprocess.CompletedProcess([], 1, b"", stderr + b" secret-output-fixture")
                with patch.object(probe, "invoke", return_value=result):
                    with self.assertRaises(ProbeError) as error:
                        probe.api("repos/example/test", 9999999999)
                self.assertEqual(str(error.exception), f"GitHub GET: {expected} (exit=1)")
                self.assertNotIn("secret-output-fixture", str(error.exception))

    def test_api_pagination_supports_gh_245_consecutive_documents(self):
        probe = Probe()
        result = subprocess.CompletedProcess([], 0, b'[{"id": 1}]\n[{"id": 2}]\n', b"")
        with patch.object(probe, "invoke", return_value=result) as invoke:
            self.assertEqual(probe.api("repos/example/test/releases", 9999999999, paginate=True),
                             [[{"id": 1}], [{"id": 2}]])
        args = invoke.call_args.args[0]
        self.assertIn("--paginate", args)
        self.assertNotIn("--slurp", args)
        for body in (b"", b"[]\nnot-json"):
            with self.subTest(body=body):
                result = subprocess.CompletedProcess([], 0, body, b"")
                with patch.object(probe, "invoke", return_value=result):
                    with self.assertRaises(ProbeError):
                        probe.api("repos/example/test/releases", 9999999999, paginate=True)

    def test_api_404_keeps_preflight_absence_semantics(self):
        probe = Probe()
        result = subprocess.CompletedProcess([], 1, b'{"message":"Not Found"}', b"gh: Not Found (HTTP 404)")
        with patch.object(probe, "invoke", return_value=result) as invoke:
            self.assertIsNone(probe.api("repos/example/test/git/ref/tags/missing", 9999999999, allow_404=True))
            self.assertEqual(invoke.call_count, 1)

    def test_api_retries_only_one_transient_read_and_never_a_write(self):
        probe = Probe()
        failed = subprocess.CompletedProcess([], 1, b"", b"Get: unexpected EOF secret-fixture")
        ok = subprocess.CompletedProcess([], 0, b'{"id": 1}', b"")
        with patch.object(probe, "invoke", side_effect=[failed, ok]) as invoke, contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(probe.api("repos/example/test", 9999999999), {"id": 1})
            self.assertEqual(invoke.call_count, 2)
        for method in ("GET", "POST", "DELETE"):
            with self.subTest(method=method):
                with patch.object(probe, "invoke", return_value=failed) as invoke, contextlib.redirect_stdout(io.StringIO()):
                    with self.assertRaises(ProbeError):
                        probe.api("repos/example/test", 9999999999, method=method)
                    self.assertEqual(invoke.call_count, 2 if method == "GET" else 1)

    def test_windows_rejects_untrusted_upload_url_before_invoking(self):
        for url in (
            "http://uploads.github.com/repos/x",
            "https://uploads.github.com.evil.example/repos/x",
            f"https://uploads.github.com/repos/{REPO}/releases/457/assets",
            f"https://uploads.github.com/repos/{REPO}/releases/456/assets?token=bad",
        ):
            with self.subTest(url=url):
                probe = self.owned_probe()
                with patch.object(probe, "invoke") as invoke:
                    with self.assertRaises(ProbeError):
                        probe.windows_upload(dict(probe.remote, upload_url=url), 9999999999)
                    invoke.assert_not_called()

    def test_shell_and_total_budgets(self):
        for item in workflow["jobs"]["netprobe"]["steps"]:
            subprocess.run(["bash", "-n"], input=item["run"], text=True, check=True)
        job = workflow["jobs"]["netprobe"]
        self.assertEqual(job["timeout-minutes"], 5)
        self.assertLess(len(job["steps"][0]["run"]), 21000)
        self.assertEqual(job["steps"][1]["if"], "always()")
        self.assertIn("215s python3", job["steps"][0]["run"])
        self.assertIn("50s python3", job["steps"][1]["run"])
        self.assertLess(215 + 5 + 50 + 3, 5 * 60)


if __name__ == "__main__":
    unittest.main(verbosity=2)

