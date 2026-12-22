import importlib.util
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import types
import unittest
from unittest import mock


HERE = Path(__file__).parent
SPEC = importlib.util.spec_from_file_location("reap_linker_ner", HERE / "reap_linker_ner.py")
reaper = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(reaper)
LEASE_SPEC = importlib.util.spec_from_file_location("host_lease", HERE / "host_lease.py")
host_lease = importlib.util.module_from_spec(LEASE_SPEC)
assert LEASE_SPEC.loader is not None
LEASE_SPEC.loader.exec_module(host_lease)


class HostSafetyTest(unittest.TestCase):
    def state(self, pid=999_999_999):
        return {
            "schema_version": 1,
            "kind": "ner-gunicorn",
            "identity": {
                "pid": pid,
                "pgid": pid,
                "start_ticks": 123,
                "uid": 1000,
                "cmdline": "gunicorn app:create_app()",
            },
        }

    def test_stale_identity_is_removed_without_signal(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "scope.json"
            path.write_text(json.dumps(self.state(), sort_keys=True, separators=(",", ":")) + "\n")
            with socket.socket() as probe:
                probe.bind(("127.0.0.1", 0))
                port = probe.getsockname()[1]
            args = types.SimpleNamespace(state=str(path), port=port, grace=0.01)
            self.assertEqual(reaper.reap(args), 0)
            self.assertFalse(path.exists())

    def test_stale_leader_with_live_descendants_preserves_scope_and_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "scope.json"
            path.write_text(json.dumps(self.state(), sort_keys=True, separators=(",", ":")) + "\n")
            args = types.SimpleNamespace(state=str(path), port=65534, grace=0.01)
            with mock.patch.object(reaper, "group_has_live_members", return_value=True):
                self.assertEqual(reaper.reap(args), 2)
            self.assertTrue(path.exists())

    def test_open_port_without_identity_fails_closed(self):
        with tempfile.TemporaryDirectory() as tmp, socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            args = types.SimpleNamespace(
                state=str(Path(tmp) / "missing.json"),
                port=listener.getsockname()[1],
                grace=0.01,
            )
            self.assertEqual(reaper.reap(args), 2)

    def test_duplicate_and_boolean_schema_are_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "scope.json"
            path.write_text('{"schema_version":1,"schema_version":1,"kind":"ner-gunicorn","identity":{}}')
            with self.assertRaises(ValueError):
                reaper.strict_json(path)
            value = self.state()
            value["schema_version"] = True
            path.write_text(json.dumps(value))
            with self.assertRaises(ValueError):
                reaper.strict_json(path)

    def test_held_proves_a_live_holder_and_never_changes_state(self):
        value = {"schema_version": 1, "pid": 4242, "pgid": 4242, "start_ticks": 77,
                 "lock": "/run/lock/otzaria/host-heavy.lock", "owner_pid": 1, "owner_start_ticks": 2}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "lease.json"
            path.write_text(json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n")
            args = types.SimpleNamespace(state=str(path))
            holder = "python3 host_lease.py hold --lock /run/lock/otzaria/host-heavy.lock"
            with mock.patch.object(host_lease, "proc_cmdline", return_value=holder), \
                    mock.patch.object(host_lease.os, "getpgid", return_value=4242):
                with mock.patch.object(host_lease, "start_ticks", return_value=77):
                    self.assertEqual(host_lease.held(args), 0)
                with mock.patch.object(host_lease, "start_ticks", return_value=78):
                    self.assertEqual(host_lease.held(args), 1)
                with mock.patch.object(host_lease, "start_ticks", side_effect=FileNotFoundError):
                    self.assertEqual(host_lease.held(args), 1)
            self.assertTrue(path.exists())
            self.assertEqual(host_lease.held(types.SimpleNamespace(state=str(Path(tmp) / "missing"))), 1)

    def test_lease_owner_is_start_time_and_runner_bound(self):
        with mock.patch.object(host_lease, "start_ticks", return_value=77), mock.patch.object(
            host_lease, "proc_cmdline", return_value="Runner.Worker --run"
        ):
            self.assertTrue(host_lease.owner_alive(123, 77))
            self.assertFalse(host_lease.owner_alive(123, 78))
        with mock.patch.object(host_lease, "start_ticks", side_effect=FileNotFoundError):
            self.assertFalse(host_lease.owner_alive(123, 77))

    def test_runner_owner_walks_ancestors_without_guessing(self):
        parents = {300: 200, 200: 100, 100: 1}
        commands = {300: "python host_lease.py", 200: "bash step.sh", 100: "Runner.Worker spawn"}
        with mock.patch.object(host_lease, "proc_parent", side_effect=lambda pid: parents[pid]), mock.patch.object(
            host_lease, "proc_cmdline", side_effect=lambda pid: commands[pid]
        ), mock.patch.object(host_lease, "start_ticks", return_value=55):
            self.assertEqual((100, 55), host_lease.find_runner_owner(300))


LINUX = sys.platform.startswith("linux") and all(map(shutil.which, ("bash", "flock", "jq")))


def executable(path, body):
    path.write_text("#!/usr/bin/env bash\n" + body, encoding="utf-8", newline="\n")
    path.chmod(0o755)


@unittest.skipUnless(LINUX, "needs bash, flock and jq")
class RoomOnTheBuildMachineTest(unittest.TestCase):
    """C: ran low hours before v44's vectors met it, and they then failed 48 times unseen."""

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.state, self.host = self.root / "otzaria-vectors", self.root / "c"
        self.copies = [self.state / f"work/v44-20261218123905/retained.{n}" for n in (1, 2)]
        for age, copy in enumerate(self.copies):
            copy.mkdir(parents=True)
            (copy / "shard").write_bytes(b"x" * 10)
            os.utime(copy, (1000 + age, 1000 + age))
        self.host.mkdir()

    def check(self, free_gib, **environment):
        (self.root / "bin").mkdir(exist_ok=True)
        executable(self.root / "bin/df", f"printf 'Filesystem\\n/dev/x 9 9 {free_gib * 1048576} 9%% /\\n'\n")
        body = self.root / "body.md"
        environment = {**os.environ, "HOME": str(self.root), "HOST_SPACE_PATH": str(self.host),
                       "PATH": f"{self.root / 'bin'}:{os.environ['PATH']}", **environment}
        environment.pop("XDG_CACHE_HOME", None)
        run = subprocess.run(["bash", str(HERE / "host_space.sh"), str(body)], env=environment,
                             text=True, capture_output=True, timeout=60)
        self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
        return body.read_text(encoding="utf-8"), run.stdout + run.stderr

    def test_a_low_windows_disk_is_reported_before_the_build(self):
        body, _ = self.check(44)
        self.assertIn("44GB", body)
        self.assertIn("otzaria-vectors/work", body)
        self.assertIn("compact vdisk", body)

    def test_enough_room_reports_nothing(self):
        self.assertEqual(self.check(77)[0], "")

    def test_a_runner_without_a_windows_host_reports_nothing(self):
        self.host.rmdir()
        self.assertEqual(self.check(1)[0], "")

    def test_leftovers_go_before_the_build_and_the_newest_copy_stays(self):
        self.check(77)
        self.assertEqual([copy.exists() for copy in self.copies], [False, True])

    def test_a_running_vectors_build_is_left_alone(self):
        with (self.state / ".lock").open("w") as lock:
            import fcntl
            fcntl.flock(lock, fcntl.LOCK_EX)
            body, output = self.check(44)
        self.assertTrue(all(copy.exists() for copy in self.copies))
        self.assertIn("::warning::", output)
        self.assertIn("44GB", body, "the report does not depend on the cleanup")


@unittest.skipUnless(LINUX, "needs bash, flock and jq")
class PipelineIssueTest(unittest.TestCase):
    def writes(self, issues, body):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            executable(root / "gh", 'echo "$*" >> "$CALLS"\n[ "$2" != list ] || cat "$ISSUES"\n')
            (root / "issues").write_text(json.dumps(issues), encoding="utf-8")
            (root / "body").write_text(body, encoding="utf-8")
            subprocess.run(["bash", str(HERE / "pipeline_issue.sh"), "אין מקום", str(root / "body")],
                           check=True, capture_output=True, timeout=60, env={
                               **os.environ, "PATH": f"{root}:{os.environ['PATH']}", "CALLS": str(root / "calls"),
                               "ISSUES": str(root / "issues"), "GITHUB_REPOSITORY": "o/r", "GITHUB_RUN_ID": "9"})
            calls = (root / "calls").read_text(encoding="utf-8").splitlines()
            return [" ".join(call.split()[1:3]) for call in calls if call.split()[1] != "list"]

    def test_a_problem_opens_one_issue_and_repeating_it_notifies_nobody(self):
        other, mine = {"number": 4, "title": "אחר"}, {"number": 5, "title": "אין מקום"}
        self.assertEqual(self.writes([other], "x"), ["create -R"])
        self.assertEqual(self.writes([other, mine], "x"), ["edit 5"], "an edit sends no mail; a comment would")
        self.assertEqual(self.writes([other, mine], ""), ["close 5"])
        self.assertEqual(self.writes([other], ""), [])


if __name__ == "__main__":
    unittest.main()
