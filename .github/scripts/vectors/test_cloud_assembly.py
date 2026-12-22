"""A base published from a delta is the one the machine would have uploaded, or the machine uploads it."""
import contextlib
import hashlib
import io
import json
import os
from pathlib import Path
import random
import sys
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import artifact_io
import cloud_assembly as ca
import release_transport as rt
from test_release_transport import FakeGitHub, TransportFixture

TAG, PREVIOUS = "vectors-v44", "vectors-v43"
TRANSFER = f"vectors-transfer-{TAG}"
STEM = "otzaria-vectors-a31f7627-v{}-base"
WINDOW = 64 * 1024


class CloudGitHub(FakeGitHub):
    """FakeGitHub with the workflow: a dispatch runs the assembly, as the hosted runner does."""

    def __init__(self, root):
        super().__init__()
        self.root, self.runs, self.cloud = root, [], None
        self.executable = str(root / "gh")
        Path(self.executable).write_text(
            '#!/bin/sh\n# release download <tag> --repo <repo> --pattern <name> --output -\nexec cat "$(dirname "$0")/store/$3/$7"\n')
        os.chmod(self.executable, 0o755)

    def seed(self, tag, *args, **kwargs):
        super().seed(tag, *args, **kwargs)
        self.releases[tag]["id"] = self.release_ids = getattr(self, "release_ids", 0) + 1

    def put(self, tag, name, data):
        super().put(tag, name, data)
        path = self.root / "store" / tag / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)

    def call(self, args, retry=True, timeout=None):
        if args[:3] == ["api", "--method", "DELETE"] and "/assets/" not in args[3]:
            self.actions.append(list(args))
            number = int(args[3].rsplit("/", 1)[1])
            tag = next(tag for tag, info in self.releases.items() if info["id"] == number)
            for asset in self.releases.pop(tag)["assets"]:
                del self.data[tag, asset["name"]]
            return ""
        if args[:2] == ["workflow", "run"]:
            self.actions.append(list(args))
            fields = dict(value.split("=", 1) for value in args if "=" in value)
            self.runs.append({"databaseId": 7, "displayTitle": f"Assemble x ({fields['nonce']})",
                              **self.cloud(fields["transfer"])})
            return ""
        if args[:2] == ["run", "list"]:
            return json.dumps(self.runs)
        if args[:2] == ["run", "cancel"]:
            self.actions.append(list(args))
            self.runs[-1].update(status="completed", conclusion="cancelled")
            return ""
        return super().call(args, retry, timeout)


class CloudAssembly(TransportFixture):
    def setUp(self):
        super().setUp()
        self.client = CloudGitHub(self.root)
        self.client.cloud = self.assembled
        random.seed(5)
        rows = [random.randbytes(48) for _ in range(12000)]
        self.old = b"".join(rows)
        for at in range(0, 12000, 900):   # new texts shift everything after them
            rows.insert(at, random.randbytes(48))
        self.new = b"".join(rows)
        self.client.seed(PREVIOUS)
        self.state = self.root / "published.json"
        self.release(PREVIOUS, 43, self.old, limit=200_000)
        self.segment = self.root / "release" / "segment.oxv"
        self.segment.parent.mkdir()
        self.segment.write_bytes(self.new)
        self.err = io.StringIO()

    def release(self, tag, version, segment, limit):
        source = self.root / f"v{version}.oxv"
        source.write_bytes(segment)
        stem = STEM.format(version)
        packed = self.root / f"p{version}-{len(segment)}-{limit}"
        files = artifact_io.pack(source, packed / f"{stem}.oxv.zst", limit=limit)
        for row in files:
            self.client.put(tag, row["name"], (packed / row["name"]).read_bytes())
        manifest = json.dumps({"segment": {"size": len(segment), "sha256": hashlib.sha256(segment).hexdigest()},
                               "files": [{"file": row["name"]} for row in files]}).encode()
        self.client.put(tag, f"{stem}.manifest.json", manifest)
        self.state.write_text(json.dumps({"published": tag, "manifest": f"{stem}.manifest.json",
                                          "manifest_sha256": hashlib.sha256(manifest).hexdigest()}))

    def assembled(self, transfer):
        """The hosted runner: only the releases are shared with the machine."""
        work = self.root / "runner"
        work.mkdir()
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                ca.assemble(self.client, transfer, work)
        except Exception as error:
            self.cloud_error = error
            return {"status": "completed", "conclusion": "failure"}
        return {"status": "completed", "conclusion": "success"}

    def publish_base(self, limit=10 ** 9, cloud=True, **options):
        out = self.root / "files"
        rows = artifact_io.pack(self.segment, out / f"{STEM.format(44)}.oxv.zst", limit=limit)
        paths = [out / row["name"] for row in rows] + self.paths[1:]
        plan = {"state": self.state, "segment": self.segment, "window": WINDOW, "min_saved": 1, **options}
        with contextlib.redirect_stderr(self.err), mock.patch.object(ca.time, "sleep"), \
                mock.patch.object(ca, "zstd_version", return_value="1.5.5"):
            result = rt.publish(self.client, TAG, "Vectors", "a" * 40, self.notes, True, paths, self.receipt,
                                recover_empty=True, cloud=plan if cloud else None)
        self.assertTrue(result["published"])
        self.assertEqual({name: self.client.data[TAG, name] for name in result["assets"]},
                         {path.name: path.read_bytes() for path in paths})
        self.assertNotIn(TRANSFER, self.client.releases)   # nothing is left behind
        return [row["name"] for row in rows]

    def machine_uploads(self):
        return [Path(args[3]).name for args in self.client.actions
                if args[:2] == ["release", "upload"] and "runner" not in args[3]]

    def test_the_cloud_uploads_the_same_bytes_and_the_machine_only_the_delta(self):
        self.publish_base()
        self.assertEqual(self.machine_uploads(), [ca.DELTA_NAME, "gates.json", "vectors.manifest.json"])
        sent = int(self.err.getvalue().split("a delta of ")[1].split()[0])
        self.assertLess(sent, len(self.new) // 10)

    def test_the_jobs_token_starts_the_run_and_nothing_else(self):
        used, call = {}, self.client.__class__.call
        def recorded(client, args, retry=True, timeout=None):
            used.setdefault((client.env or {}).get("GH_TOKEN"), set()).add(args[0])
            return call(client, args, retry, timeout)
        with mock.patch.dict(os.environ, VECTORS_DISPATCH_TOKEN="job"), \
                mock.patch.object(self.client.__class__, "call", recorded):
            self.publish_base()
        self.assertEqual(used, {None: {"release", "api"}, "job": {"workflow", "run"}})

    def test_a_split_base_and_a_kept_previous_segment(self):
        kept = self.root / "kept.oxv"
        kept.write_bytes(self.old)
        with mock.patch.object(ca, "published_segment", side_effect=ca.published_segment) as downloaded:
            names = self.publish_base(limit=250_000, local=kept)
        self.assertGreater(len(names), 1)
        self.assertEqual(downloaded.call_count, 1)   # the runner's; the machine read its own copy
        self.assertEqual(self.machine_uploads()[0], ca.DELTA_NAME)
        self.assertFalse(set(names) & set(self.machine_uploads()))

    def test_without_it_the_machine_uploads_the_base(self):
        names = self.publish_base(cloud=False)
        self.assertEqual(self.machine_uploads(), [*names, "gates.json", "vectors.manifest.json"])

    def test_every_failure_falls_back_to_the_machine(self):
        def never(transfer):
            return {"status": "queued", "conclusion": ""}
        def refused(transfer):
            raise RuntimeError("HTTP 403")
        def corrupt(transfer):
            data = bytearray(self.client.data[transfer, ca.DELTA_NAME])
            data[len(data) // 4] ^= 1
            self.client.put(transfer, ca.DELTA_NAME, bytes(data))
            return self.assembled(transfer)
        def cut_off(transfer):
            self.client.failures[("upload", f"{STEM.format(44)}.oxv.zst")] = ["cut_off_forbidden"]
            return self.assembled(transfer)
        def another_zstd(transfer):
            with mock.patch.object(ca, "zstd_version", return_value="1.6.0"):
                return self.assembled(transfer)
        def other_bytes(transfer):
            pack = artifact_io.pack
            with mock.patch.object(artifact_io, "pack", lambda *a, **k: pack(*a, **{**k, "level": 1})):
                return self.assembled(transfer)
        for cloud in (never, refused, corrupt, cut_off, another_zstd, other_bytes):
            with self.subTest(cloud=cloud.__name__):
                self.setUp()
                self.client.cloud = cloud
                with mock.patch.object(ca, "WAIT_S", 0.2), mock.patch.object(ca, "wait_for_run", self.short_wait):
                    names = self.publish_base()
                self.assertTrue(set(names) <= set(self.machine_uploads()))
                self.assertEqual([args[:2] for args in self.client.actions].count(["run", "cancel"]),
                                 1 if cloud is never else 0)

    @staticmethod
    def short_wait(client, nonce, wait=ca.wait_for_run):
        return wait(client, nonce, wait_s=0.2)

    def test_an_unusable_previous_base_falls_back(self):
        def digest():
            self.state.write_text(json.dumps({**json.loads(self.state.read_text()), "manifest_sha256": "0" * 64}))
        def cut():
            name = next(name for tag, name in self.client.data if tag == PREVIOUS and ".part-" in name)
            path = self.root / "store" / PREVIOUS / name
            path.write_bytes(path.read_bytes()[:1000])
        def kept():
            (self.root / "kept.oxv").write_bytes(bytes(len(self.old)))
        def unrelated():
            self.release(PREVIOUS, 43, random.randbytes(len(self.old)), limit=10 ** 9)
        def same():
            self.state.write_text(json.dumps({**json.loads(self.state.read_text()), "published": TAG}))
        for spoil in (digest, cut, kept, unrelated, same):
            with self.subTest(spoil=spoil.__name__):
                self.setUp()
                spoil()
                names = self.publish_base(local=self.root / "kept.oxv")
                self.assertTrue(set(names) <= set(self.machine_uploads()))
                self.assertIn("::warning::no cloud assembly", self.err.getvalue())
                self.assertFalse(self.client.runs)

    def test_a_base_in_its_draft_already_or_a_small_one_is_not_dispatched(self):
        self.publish_base(min_saved=10 ** 9)
        self.assertFalse(self.client.runs)
        with contextlib.redirect_stderr(self.err):   # a rerun of the published release
            rt.publish(self.client, TAG, "Vectors", "a" * 40, self.notes, True,
                       [*(self.root / "files").iterdir(), *self.paths[1:]], self.receipt,
                       cloud={"state": self.state, "segment": self.segment, "min_saved": 1})
        self.assertFalse(self.client.runs)

    def test_a_transfer_an_interrupted_run_left_is_replaced_and_a_foreign_one_kept(self):
        self.client.seed(TRANSFER, {ca.DELTA_NAME: b"old"}, draft=True)
        self.client.releases[TRANSFER]["body"] = ca.MARKER
        self.publish_base()
        self.assertEqual(self.client.runs[-1]["conclusion"], "success")
        self.client.seed(TRANSFER, {ca.DELTA_NAME: b"someone's"}, draft=True)
        with self.assertRaisesRegex(ValueError, "not a transfer draft"):
            ca.discard_transfer(self.client, TRANSFER)
        self.assertIn(TRANSFER, self.client.releases)

    def test_the_runner_uploads_only_to_the_draft_it_was_asked_for(self):
        def published(info):
            info["draft"] = False
        def another(info):
            info["id"] += 100
        def intent(info):
            info["body"] = "another publication"
        for change in (published, another, intent):
            with self.subTest(change=change.__name__):
                self.setUp()
                def cloud(transfer):
                    before = dict(self.client.releases[TAG])
                    change(self.client.releases[TAG])
                    try:
                        return self.assembled(transfer)
                    finally:
                        self.client.releases[TAG].update({k: before[k] for k in ("draft", "id", "body")})
                self.client.cloud = cloud
                names = self.publish_base()
                self.assertIn("gone or changed", str(self.cloud_error))
                self.assertTrue(set(names) <= set(self.machine_uploads()))


if __name__ == "__main__":
    unittest.main()
