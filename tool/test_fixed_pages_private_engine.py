import copy
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import zipfile

import private_fixed_page_engine as bridge


class PrivateEngineTest(unittest.TestCase):
    def setUp(self):
        self.request = {
            "protocolVersion": 1, "mode": "rebuild", "libraryCommit": "b" * 40,
            "engine": {"repo": bridge.PRIVATE_REPO, "ref": "engine-r031-v1", "sha": "a" * 40},
            "requester": {"repo": "Otzaria/SeforimLibrary", "runId": 10, "headSha": "b" * 40},
            "source": {"file": "source.db.zst", "sha256": "c" * 64, "registrySha256": "d" * 64},
            "editions": ["mikra-genesis-complete"], "inputHashes": {"mikra-genesis-complete": "e" * 64},
        }
        self.request["requestId"] = bridge.request_id(self.request)
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.output = Path(self.directory.name) / "candidate"
        self.tag = f"fixed-page-input-{self.request['requestId']}"
        self.build_run = self.workflow_run(1, bridge.RUNNER_WORKFLOW)
        self.approval_run = self.workflow_run(2, bridge.RUNNER_APPROVAL)

    def workflow_run(self, run_id, workflow):
        return {"id": run_id, "run_attempt": 1, "head_sha": "9" * 40, "head_branch": "main",
                "head_repository": {"full_name": bridge.RUNNER_REPO}, "event": "workflow_dispatch",
                "path": f".github/workflows/{workflow}", "status": "completed", "conclusion": "success",
                "actor": {"login": "palmoni5"}, "triggering_actor": {"login": "palmoni5"},
                "html_url": "private-review", "display_title": ("approve " if workflow == bridge.RUNNER_APPROVAL else "build ") +
                self.request["requestId"]}

    @staticmethod
    def resign(receipt, files):
        receipt["files"] = {k: hashlib.sha256(v).hexdigest() for k, v in files.items()}
        receipt["candidateReceipt"]["files"] = receipt["files"]
        receipt["candidateDigest"] = hashlib.sha256(bridge.canonical(receipt["candidateReceipt"])).hexdigest()

    def bundle(self, change=None, extra=None, automatic=False):
        files = {"registry.json": bridge.canonical({"editions": [{"id": "mikra-genesis-complete", "artifact": "genesis.json.zst"}]}),
                 "genesis.json.zst": b"reviewed bytes"}
        candidate = {"protocolVersion": 1, "requestId": self.request["requestId"],
                     "engineCommit": "a" * 40, "libraryCommit": "b" * 40, "inputHashes": self.request["inputHashes"],
                     "privateBuildRunId": 1, "privateBuildRunAttempt": 1, "buildResultSha256": "f" * 64}
        approval = {"kind": "unchanged-layout" if automatic else "manual-dispatch", "runId": 1 if automatic else 2,
                    "runAttempt": 1, "buildRunId": 1, "buildRunAttempt": 1}
        if not automatic:
            approval["actor"] = "palmoni5"
        receipt = {"protocolVersion": 2, "requestId": self.request["requestId"],
                   "engineCommit": "a" * 40, "libraryCommit": "b" * 40, "inputHashes": self.request["inputHashes"],
                   "candidateReceipt": candidate, "approval": approval, "layoutChanged": not automatic}
        self.resign(receipt, files)
        if change:
            change(receipt, files)
        stream = io.BytesIO()
        with zipfile.ZipFile(stream, "w") as archive:
            for name, data in files.items():
                archive.writestr(name, data)
            archive.writestr("approved-receipt.json", json.dumps(receipt))
            if extra:
                archive.writestr(*extra)
        return stream.getvalue()

    def unpack(self, raw, run=None, build_run=None):
        return bridge.unpack_approved(raw, self.request, self.output,
                                      run=run or self.approval_run, build_run=build_run or self.build_run)

    def test_complete_explicitly_reviewed_bundle_is_installed_atomically(self):
        self.unpack(self.bundle())
        self.assertEqual((self.output / "genesis.json.zst").read_bytes(), b"reviewed bytes")

    def test_wrong_approval_and_corrupt_bytes_leave_no_output(self):
        changes = [lambda receipt, files: receipt.update(engineCommit="f" * 40),
                   lambda receipt, files: receipt.update(inputHashes={}),
                   lambda receipt, files: receipt.update(libraryCommit="f" * 40),
                   lambda receipt, files: receipt["approval"].update(kind="environment-name-only"),
                   lambda receipt, files: files.update({"genesis.json.zst": b"changed"}),
                   lambda receipt, files: receipt.update(requestId="f" * 64),
                   lambda receipt, files: receipt.update(candidateDigest="f" * 64)]
        for change in changes:
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.unpack(self.bundle(change))
            self.assertFalse(self.output.exists())

    def test_manual_actor_and_rerun_actor_are_independently_verified(self):
        for key in ("actor", "triggering_actor"):
            run = copy.deepcopy(self.approval_run)
            run[key]["login"] = "someone-else"
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "explicitly dispatched"):
                self.unpack(self.bundle(), run=run)

    def test_wrong_workflow_repository_branch_build_or_attempt_is_rejected(self):
        changes = [{"path": ".github/workflows/other.yml"}, {"head_branch": "other"},
                   {"head_repository": {"full_name": bridge.PRIVATE_REPO}}, {"run_attempt": 2}, {"id": 99},
                   {"event": "push"}, {"conclusion": "failure"}]
        for change in changes:
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.unpack(self.bundle(), build_run=self.build_run | change)

    def test_environment_only_legacy_receipt_does_not_grant_approval(self):
        def change(receipt, files):
            receipt.update(protocolVersion=1, reviewEnvironment="layout-publication")
        with self.assertRaises(ValueError):
            self.unpack(self.bundle(change))

    def test_changed_layout_cannot_claim_automatic_approval(self):
        def change(receipt, files):
            receipt["layoutChanged"] = True
        with self.assertRaisesRegex(ValueError, "changed layout"):
            self.unpack(self.bundle(change, automatic=True), run=self.build_run)

    @staticmethod
    def sealed_by_build(receipt, files):
        receipt["layoutChanged"] = True
        receipt["approval"]["kind"] = "automated-qa"

    def test_changed_layout_sealed_by_its_own_build_needs_no_person(self):
        run = self.build_run | {"actor": {"login": "otzaria-bot[bot]"}, "triggering_actor": {"login": "otzaria-bot[bot]"}}
        self.unpack(self.bundle(self.sealed_by_build, automatic=True), run=run, build_run=run)
        self.assertEqual((self.output / "genesis.json.zst").read_bytes(), b"reviewed bytes")

    def test_automatic_seal_is_bound_to_the_build_that_checked_the_layout(self):
        raw = self.bundle(self.sealed_by_build, automatic=True)
        other = self.build_run | {"id": 3}
        for run, build in ((self.approval_run, self.build_run), (other, self.build_run), (other, other),
                           (self.build_run | {"run_attempt": 2}, self.build_run),
                           (self.build_run | {"head_branch": "other"},) * 2, (self.build_run | {"conclusion": "failure"},) * 2):
            with self.subTest(run=run["id"], build=build["id"]), self.assertRaises(ValueError):
                self.unpack(raw, run=run, build_run=build)
            self.assertFalse(self.output.exists())

        def unchanged(receipt, files):
            self.sealed_by_build(receipt, files)
            receipt["layoutChanged"] = False
        with self.assertRaisesRegex(ValueError, "changed layout"):
            self.unpack(self.bundle(unchanged, automatic=True), run=self.build_run)

    def small_change(self, **updates):
        entry = {"previousSha256": "1" * 64, "changedPages": [3, 4]} | updates

        def change(receipt, files):
            receipt["layoutChanged"] = True
            receipt["approval"].update(kind="small-change", editions={"mikra-genesis-complete": entry})
        return self.bundle(change, automatic=True)

    def test_small_change_is_accepted_only_from_the_build_that_compared_it(self):
        self.unpack(self.small_change(), run=self.build_run)
        self.assertTrue(self.output.is_dir())
        for run in (self.approval_run, self.build_run | {"run_attempt": 2}):
            with self.subTest(run=run["id"]), self.assertRaises(ValueError):
                self.unpack(self.small_change(), run=run)

    def test_small_change_states_what_it_compared_and_stays_small(self):
        for updates in ({"changedPages": list(range(1, 12))}, {"changedPages": [4, 3]}, {"changedPages": [0]},
                        {"changedPages": None}, {"previousSha256": None}):
            with self.subTest(updates=updates), self.assertRaisesRegex(ValueError, "Too many pages"):
                self.unpack(self.small_change(**updates), run=self.build_run)

        def change(receipt, files):
            receipt["layoutChanged"] = True
            receipt["approval"].update(kind="small-change", editions={})
        with self.assertRaisesRegex(ValueError, "every requested edition"):
            self.unpack(self.bundle(change, automatic=True), run=self.build_run)
        self.assertFalse(self.output.exists())

    def test_unreviewed_and_traversal_files_are_rejected(self):
        for name in ("unreviewed.json", "../outside", "C:/outside", "nested\\outside"):
            with self.subTest(name=name), self.assertRaises(ValueError):
                self.unpack(self.bundle(extra=(name, b"data")))
            self.assertFalse(self.output.exists())

    def test_registry_cannot_add_editions_or_escape_the_reviewed_bundle(self):
        for record in ({"id": "other", "artifact": "genesis.json.zst"},
                       {"id": "mikra-genesis-complete", "artifact": "../outside.json"}):
            def change(receipt, files):
                files["registry.json"] = bridge.canonical({"editions": [record]})
                self.resign(receipt, files)
            with self.subTest(record=record), self.assertRaises(ValueError):
                self.unpack(self.bundle(change))

    def test_request_rejects_mutation(self):
        request = copy.deepcopy(self.request)
        request["inputHashes"]["mikra-genesis-complete"] = "f" * 64
        with self.assertRaisesRegex(ValueError, "fingerprint"):
            bridge.validate_request(request)

    def test_moved_private_tag_never_dispatches(self):
        with patch.object(bridge, "api", return_value={"sha": "f" * 40}) as api:
            with self.assertRaisesRegex(ValueError, "tag moved"):
                bridge.ensure(self.request, self.tag, self.output)
            self.assertEqual(api.call_count, 1)

    def test_pending_build_is_reused_without_a_second_dispatch(self):
        run = self.build_run | {"status": "in_progress"}
        with patch.object(bridge, "api", side_effect=[{"sha": "a" * 40}, {"workflow_runs": []}, {"workflow_runs": [run]}]) as api:
            self.assertFalse(bridge.ensure(self.request, self.tag, self.output))
            self.assertEqual(api.call_count, 3)

    def test_completed_candidate_without_approval_remains_pending(self):
        with patch.object(bridge, "api", side_effect=[{"sha": "a" * 40}, {"workflow_runs": []},
                          {"workflow_runs": [self.build_run]}, self.build_run, {"artifacts": []}]) as api:
            self.assertFalse(bridge.ensure(self.request, self.tag, self.output))
            self.assertEqual(api.call_count, 5)
            self.assertFalse(self.output.exists())

    def test_manual_approval_is_found_and_its_original_attempt_checked(self):
        artifact = {"id": 99, "name": f"approved-fixed-pages-{self.request['requestId']}-1", "expired": False,
                    "workflow_run": {"id": 2}}
        replies = [{"sha": "a" * 40}, {"workflow_runs": [self.approval_run]}, self.approval_run,
                   {"artifacts": [artifact]}, self.bundle(), self.build_run]
        with patch.object(bridge, "api", side_effect=replies) as api:
            self.assertTrue(bridge.ensure(self.request, self.tag, self.output))
            self.assertIn("/runs/1/attempts/1", api.call_args_list[-1].args[0])

    def test_exact_unchanged_layout_is_collected_from_the_build_workflow(self):
        artifact = {"id": 99, "name": f"approved-fixed-pages-{self.request['requestId']}-1", "expired": False,
                    "workflow_run": {"id": 1}}
        replies = [{"sha": "a" * 40}, {"workflow_runs": []}, {"workflow_runs": [self.build_run]},
                   self.build_run, {"artifacts": [artifact]}, self.bundle(automatic=True)]
        with patch.object(bridge, "api", side_effect=replies):
            self.assertTrue(bridge.ensure(self.request, self.tag, self.output))

    def test_changed_layout_is_collected_from_the_build_workflow_without_waiting(self):
        artifact = {"id": 99, "name": f"approved-fixed-pages-{self.request['requestId']}-1", "expired": False,
                    "workflow_run": {"id": 1}}
        replies = [{"sha": "a" * 40}, {"workflow_runs": []}, {"workflow_runs": [self.build_run]},
                   self.build_run, {"artifacts": [artifact]}, self.bundle(self.sealed_by_build, automatic=True)]
        with patch.object(bridge, "api", side_effect=replies):
            self.assertTrue(bridge.ensure(self.request, self.tag, self.output))

    def test_new_request_is_dispatched_to_the_runner_with_exact_input_id(self):
        with patch.object(bridge, "api", side_effect=[{"sha": "a" * 40}, {"workflow_runs": []}, {"workflow_runs": []}, None]) as api:
            self.assertFalse(bridge.ensure(self.request, self.tag, self.output))
        payload = api.call_args_list[-1].args[1]
        self.assertEqual(payload["ref"], "main")
        self.assertTrue(api.call_args_list[-1].args[0].startswith(f"repos/{bridge.RUNNER_REPO}/"))
        self.assertEqual(payload["inputs"]["input_release"], self.tag)
        self.assertNotIn("input_artifact_id", payload["inputs"])
        self.assertEqual(payload["inputs"]["request_id"], self.request["requestId"])

    def test_only_calls_to_the_runner_use_its_token(self):
        done = type("Done", (), {"returncode": 0, "stdout": b"{}"})
        with patch.dict(bridge.os.environ, {"GH_TOKEN": "bot", "RUNNER_TOKEN": "runner"}), \
                patch.object(bridge.subprocess, "run", return_value=done) as run:
            bridge.api("repos/private")
            self.assertIsNone(run.call_args.kwargs["env"])
            bridge.runner_api("actions")
            self.assertEqual(run.call_args.kwargs["env"]["GH_TOKEN"], "runner")

    def test_a_build_that_failed_before_a_rerun_is_requested_again_once(self):
        failed = self.build_run | {"conclusion": "failure"}
        with patch.object(bridge, "api", side_effect=[{"sha": "a" * 40}, {"workflow_runs": []},
                          {"workflow_runs": [failed]}, None]) as api:
            self.assertFalse(bridge.ensure(self.request, self.tag, self.output))
        self.assertTrue(api.call_args_list[-1].args[0].endswith("/dispatches"))

    def test_a_failure_of_the_build_this_call_requested_still_stops_the_release(self):
        old, new = self.build_run | {"conclusion": "failure"}, self.build_run | {"id": 3, "conclusion": "failure"}
        replies = [{"sha": "a" * 40}, {"workflow_runs": []}, {"workflow_runs": [old]}, None,
                   {"workflow_runs": []}, {"workflow_runs": [old]},
                   {"workflow_runs": []}, {"workflow_runs": [new, old]}]
        with patch.object(bridge, "api", side_effect=replies) as api, patch.object(bridge.time, "sleep"):
            with self.assertRaisesRegex(RuntimeError, "Private build failed"):
                bridge.ensure(self.request, self.tag, self.output, 60)
        self.assertEqual(sum(c.args[0].endswith("/dispatches") for c in api.call_args_list), 1)

    def test_ensure_reads_only_this_requests_input_release(self):
        with patch.object(bridge, "api") as api, self.assertRaisesRegex(ValueError, "own input release"):
            bridge.ensure(self.request, "fixed-page-input-" + "0" * 64, self.output)
        api.assert_not_called()


class InputReleaseTest(unittest.TestCase):
    """The source snapshot travels as a request-addressed prerelease, never as an Actions artifact."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.input = Path(directory.name) / "input"
        self.input.mkdir()
        (self.input / "source.db.zst").write_bytes(b"source")
        (self.input / "registry.json").write_bytes(b"{}")
        self.request = {
            "protocolVersion": 1, "mode": "rebuild", "libraryCommit": "b" * 40,
            "engine": {"repo": bridge.PRIVATE_REPO, "ref": "engine-r031-v1", "sha": "a" * 40},
            "requester": {"repo": "Otzaria/SeforimLibrary", "runId": 10, "headSha": "b" * 40},
            "source": {"file": "source.db.zst", "sha256": hashlib.sha256(b"source").hexdigest(),
                       "registrySha256": hashlib.sha256(b"{}").hexdigest()},
            "editions": ["mikra-genesis-complete"], "inputHashes": {"mikra-genesis-complete": "e" * 64},
        }
        self.request["requestId"] = bridge.request_id(self.request)
        (self.input / "request.json").write_bytes(bridge.canonical(self.request) + b"\n")
        self.tag = bridge.input_tag(self.request)
        self.digests = {n: "sha256:" + bridge.file_hash(self.input / n) for n in bridge.INPUT_FILES}

    def release(self, assets):
        return {"prerelease": True, "assets": [{"name": n, "digest": d} for n, d in assets.items()]}

    def test_new_release_is_created_uploaded_and_verified(self):
        replies = [RuntimeError("HTTP 404: Not Found"), self.release(self.digests)]
        with patch.object(bridge, "api", side_effect=replies), patch.object(bridge.subprocess, "run") as run:
            self.assertEqual(bridge.publish_input(self.input, self.request, "Otzaria/SeforimLibrary"), self.tag)
        create, upload = (call.args[0] for call in run.call_args_list)
        self.assertEqual(create[:4], ["gh", "release", "create", self.tag])
        self.assertIn("--prerelease", create)
        self.assertEqual(sorted(Path(a).name for a in upload[6:]), list(bridge.INPUT_FILES))

    def test_rerun_reuses_an_exact_release_without_writing(self):
        with patch.object(bridge, "api", return_value=self.release(self.digests)), \
                patch.object(bridge.subprocess, "run") as run:
            bridge.publish_input(self.input, self.request, "Otzaria/SeforimLibrary")
        run.assert_not_called()

    def test_conflicting_or_foreign_release_stops_the_build(self):
        cases = {"digest": self.release({**self.digests, "source.db.zst": "sha256:" + "0" * 64}),
                 "extra asset": self.release({**self.digests, "other.bin": "sha256:" + "0" * 64}),
                 "final release": {**self.release(self.digests), "prerelease": False}}
        for name, release in cases.items():
            with self.subTest(name), patch.object(bridge, "api", return_value=release), \
                    patch.object(bridge.subprocess, "run") as run, self.assertRaises(ValueError):
                bridge.publish_input(self.input, self.request, "Otzaria/SeforimLibrary")
            run.assert_not_called()

    def test_handoff_files_must_match_the_request(self):
        (self.input / "source.db.zst").write_bytes(b"changed")
        with patch.object(bridge, "api") as api, self.assertRaisesRegex(ValueError, "fingerprint"):
            bridge.publish_input(self.input, self.request, "Otzaria/SeforimLibrary")
        api.assert_not_called()

    def test_withdraw_deletes_the_release_and_its_tag_once(self):
        with patch.object(bridge, "api", side_effect=[self.release(self.digests), RuntimeError("HTTP 404")]), \
                patch.object(bridge.subprocess, "run") as run:
            self.assertTrue(bridge.withdraw_input(self.request, "Otzaria/SeforimLibrary"))
            self.assertFalse(bridge.withdraw_input(self.request, "Otzaria/SeforimLibrary"))
        self.assertEqual(run.call_count, 1)
        self.assertIn("--cleanup-tag", run.call_args.args[0])


if __name__ == "__main__":
    unittest.main()
