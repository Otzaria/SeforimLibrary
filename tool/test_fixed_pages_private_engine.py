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
        self.build_run = self.workflow_run(1, bridge.WORKFLOW)
        self.approval_run = self.workflow_run(2, bridge.APPROVAL_WORKFLOW)

    def workflow_run(self, run_id, workflow):
        return {"id": run_id, "run_attempt": 1, "head_sha": "a" * 40, "head_branch": "engine-r031-v1",
                "head_repository": {"full_name": bridge.PRIVATE_REPO}, "event": "workflow_dispatch",
                "path": f".github/workflows/{workflow}", "status": "completed", "conclusion": "success",
                "actor": {"login": "palmoni5"}, "triggering_actor": {"login": "palmoni5"},
                "html_url": "private-review", "display_title": ("approve " if workflow == bridge.APPROVAL_WORKFLOW else "") +
                f"mikraot-gedolot {self.request['requestId']}"}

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

    def test_wrong_workflow_tag_engine_build_or_attempt_is_rejected(self):
        changes = [{"path": ".github/workflows/other.yml"}, {"head_sha": "f" * 40},
                   {"head_branch": "main"}, {"run_attempt": 2}, {"id": 99},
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
                bridge.ensure(self.request, 20, self.output)
            self.assertEqual(api.call_count, 1)

    def test_pending_build_is_reused_without_a_second_dispatch(self):
        run = self.build_run | {"status": "in_progress"}
        with patch.object(bridge, "api", side_effect=[{"sha": "a" * 40}, {"workflow_runs": []}, {"workflow_runs": [run]}]) as api:
            self.assertFalse(bridge.ensure(self.request, 20, self.output))
            self.assertEqual(api.call_count, 3)

    def test_completed_candidate_without_approval_remains_pending(self):
        with patch.object(bridge, "api", side_effect=[{"sha": "a" * 40}, {"workflow_runs": []},
                          {"workflow_runs": [self.build_run]}, self.build_run, {"artifacts": []}]) as api:
            self.assertFalse(bridge.ensure(self.request, 20, self.output))
            self.assertEqual(api.call_count, 5)
            self.assertFalse(self.output.exists())

    def test_manual_approval_is_found_and_its_original_attempt_checked(self):
        artifact = {"id": 99, "name": f"approved-fixed-pages-{self.request['requestId']}-1", "expired": False,
                    "workflow_run": {"id": 2}}
        replies = [{"sha": "a" * 40}, {"workflow_runs": [self.approval_run]}, self.approval_run,
                   {"artifacts": [artifact]}, self.bundle(), self.build_run]
        with patch.object(bridge, "api", side_effect=replies) as api:
            self.assertTrue(bridge.ensure(self.request, 20, self.output))
            self.assertIn("/runs/1/attempts/1", api.call_args_list[-1].args[0])

    def test_exact_unchanged_layout_is_collected_from_the_build_workflow(self):
        artifact = {"id": 99, "name": f"approved-fixed-pages-{self.request['requestId']}-1", "expired": False,
                    "workflow_run": {"id": 1}}
        replies = [{"sha": "a" * 40}, {"workflow_runs": []}, {"workflow_runs": [self.build_run]},
                   self.build_run, {"artifacts": [artifact]}, self.bundle(automatic=True)]
        with patch.object(bridge, "api", side_effect=replies):
            self.assertTrue(bridge.ensure(self.request, 20, self.output))

    def test_new_request_dispatches_only_the_pinned_tag_with_exact_input_id(self):
        with patch.object(bridge, "api", side_effect=[{"sha": "a" * 40}, {"workflow_runs": []}, {"workflow_runs": []}, None]) as api:
            self.assertFalse(bridge.ensure(self.request, 20, self.output))
        payload = api.call_args_list[-1].args[1]
        self.assertEqual(payload["ref"], "engine-r031-v1")
        self.assertEqual(payload["inputs"]["input_artifact_id"], "20")
        self.assertEqual(payload["inputs"]["request_id"], self.request["requestId"])


if __name__ == "__main__":
    unittest.main()
