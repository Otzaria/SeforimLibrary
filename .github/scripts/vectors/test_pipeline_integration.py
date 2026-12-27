"""Small real-file/git/process gates for pipeline boundaries; no network/models."""
import contextlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import cache_retention
import dependency_patches
import metrics_summary
from pipeline_state import sha256


class Fixture(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)


@unittest.skipUnless(shutil.which("git"), "real git is required")
class DependencyPatchContracts(Fixture):
    def git(self, *arguments, strip=True):
        output = subprocess.run(["git", "-C", str(self.source), "-c", "core.hooksPath=/dev/null",
                               "-c", "commit.gpgsign=false", *arguments], check=True,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True).stdout
        return output.strip() if strip else output

    def setUp(self):
        super().setUp()
        self.source = self.root / "checkout with spaces"
        self.source.mkdir()
        self.git("init", "-q")
        self.git("config", "user.name", "Local fixture")
        self.git("config", "user.email", "fixture@example.invalid")
        self.file = self.source / "recipe.txt"
        self.file.write_text("before\n")
        self.git("add", "recipe.txt")
        self.git("commit", "-q", "-m", "fixture")
        self.revision = self.git("rev-parse", "HEAD")
        self.patch = self.root / "reviewed.patch"
        self.manifest = self.root / "manifest.json"
        self.prepare_patch("after\n")

    def prepare_patch(self, content):
        self.file.write_text(content)
        self.patch.write_text(self.git("diff", "--", "recipe.txt", strip=False))
        self.git("checkout", "--", "recipe.txt")
        self.document = {"format": "otzaria-vector-dependencies-v1", "dependencies": {
            "sidecar": {"revision": self.revision, "patch": self.patch.name, "sha256": sha256(self.patch)}}}
        self.manifest.write_text(json.dumps(self.document))

    def test_clean_pinned_tree_accepts_real_patch_and_cannot_be_patched_twice(self):
        dependency_patches.apply(self.manifest, "sidecar", self.source)
        self.assertEqual(self.file.read_text(), "after\n")
        with self.assertRaisesRegex(ValueError, "dirty dependency checkout"):
            dependency_patches.apply(self.manifest, "sidecar", self.source)
        self.assertEqual(self.file.read_text(), "after\n")

    def test_wrong_head_or_dirty_tree_is_preserved_without_patch(self):
        self.git("commit", "-q", "--allow-empty", "-m", "different upstream")
        with self.assertRaisesRegex(ValueError, "wrong upstream checkout"):
            dependency_patches.apply(self.manifest, "sidecar", self.source)
        self.assertEqual(self.file.read_text(), "before\n")
        self.git("checkout", "-q", self.revision)
        self.file.write_text("local changes\n")
        with self.assertRaisesRegex(ValueError, "dirty dependency checkout"):
            dependency_patches.apply(self.manifest, "sidecar", self.source)
        self.assertEqual(self.file.read_text(), "local changes\n")

    def test_tampered_patch_or_escape_path_is_refused_before_application(self):
        self.patch.write_text(self.patch.read_text() + "\n")
        with self.assertRaisesRegex(ValueError, "digest/revision mismatch"):
            dependency_patches.apply(self.manifest, "sidecar", self.source)
        self.assertEqual(self.file.read_text(), "before\n")
        self.document["dependencies"]["sidecar"]["patch"] = "../outside.patch"
        self.manifest.write_text(json.dumps(self.document))
        with self.assertRaisesRegex(ValueError, "beside its manifest"):
            dependency_patches.load(self.manifest)

    def test_real_git_strict_whitespace_check_prevents_any_file_change(self):
        self.prepare_patch("after with forbidden trailing whitespace \n")
        with self.assertRaises(subprocess.CalledProcessError):
            dependency_patches.apply(self.manifest, "sidecar", self.source)
        self.assertEqual(self.file.read_text(), "before\n")
        self.assertEqual(self.git("status", "--porcelain"), "")

    def test_installed_patch_receipts_must_match_all_three_binaries(self):
        state = self.root / "state"
        (state / "bin").mkdir(parents=True)
        for name in ("otzaria-semantic-search", "build-plan", "key-delta"):
            (state / "bin" / (name + ".patches")).write_text(sha256(self.manifest))
        dependency_patches.main(["--manifest", str(self.manifest), "check-installed", "--state", str(state)])
        (state / "bin" / "key-delta.patches").write_text("stale")
        with self.assertRaisesRegex(ValueError, "key-delta"):
            dependency_patches.main(["--manifest", str(self.manifest), "check-installed", "--state", str(state)])


class RetentionContracts(Fixture):
    def completed_work(self, parent, name, timestamp):
        work = parent / name
        (work / "checkpoints").mkdir(parents=True)
        (work / "checkpoints" / "run-context.json").write_text("{}")
        (work / "data").write_bytes(b"completed bytes")
        marker = work / "run-completed.json"
        marker.write_text(json.dumps({"format": "otzaria-complete-run-v1", "tag": "v30"}))
        os.utime(marker, ns=(timestamp, timestamp))
        return work

    def test_completed_work_gc_preserves_current_and_pending_runs(self):
        root = self.root / "work"
        older = self.completed_work(root, "old", 1)
        newest = self.completed_work(root, "new", 2)
        current = self.completed_work(root, "current", 3)
        pending = root / "pending"
        pending.mkdir()
        (pending / "uncommitted.partial").write_bytes(b"preserved failed work")
        first = cache_retention.collect_work(root, current, 1 << 20, keep=2)
        self.assertEqual(first["removed"], ["old"])
        self.assertFalse(older.exists())
        self.assertTrue(newest.exists() and current.exists() and pending.exists())
        second = cache_retention.collect_work(root, current, 0, keep=0)
        self.assertEqual(second["removed"], ["new"])
        self.assertTrue(current.exists() and pending.exists())
        self.assertEqual(second["pending_bytes"], len(b"preserved failed work"))

    def retained(self, work, name, payload, timestamp):
        path = work / name
        (path / "shards").mkdir(parents=True)
        (path / "shards" / "data").write_bytes(payload)
        os.utime(path, ns=(timestamp, timestamp))
        return path

    def test_retained_copies_keep_only_the_newest_within_the_bound_in_every_tree(self):
        root = self.root / "work"
        current = root / "v44"
        (current / "checkpoints").mkdir(parents=True)
        (current / "checkpoints" / "run-context.json").write_text("{}")
        (current / "index").mkdir()
        (current / "index" / "segment").write_bytes(b"live input")
        oldest = self.retained(current, "retained.aaaaaaaa", b"o" * 10, 1)
        middle = self.retained(current, "retained.bbbbbbbb", b"m" * 10, 2)
        newest = self.retained(current, "retained.cccccccc", b"n" * 10, 3)
        pending = root / "pending"
        (pending / "plan").mkdir(parents=True)
        stale = self.retained(pending, "retained.dddddddd", b"p" * 10, 4)
        result = cache_retention.collect_retained(root, keep=1, limit=1 << 20)
        self.assertEqual(sorted(result["removed"]), ["v44/retained.aaaaaaaa", "v44/retained.bbbbbbbb"])
        self.assertEqual(result["removed_bytes"], 20)
        self.assertFalse(oldest.exists() or middle.exists())
        self.assertTrue(newest.exists() and stale.exists())
        # Only retained.* copies go: the live input, checkpoints and the pending plan stay.
        self.assertEqual((current / "index" / "segment").read_bytes(), b"live input")
        self.assertTrue((current / "checkpoints" / "run-context.json").is_file() and (pending / "plan").is_dir())

    def test_a_retained_copy_over_the_bound_is_removed_even_when_newest(self):
        root = self.root / "work"
        work = root / "v44"
        work.mkdir(parents=True)
        big = self.retained(work, "retained.eeeeeeee", b"x" * 64, 1)
        result = cache_retention.collect_retained(root, keep=1, limit=63)
        self.assertEqual(result["removed"], ["v44/retained.eeeeeeee"])
        self.assertFalse(big.exists())
        self.assertEqual(cache_retention.collect_retained(root, keep=0, limit=0)["removed"], [])

    def test_retained_collection_never_follows_links_or_removes_their_targets(self):
        root = self.root / "work"
        work = root / "v44"
        work.mkdir(parents=True)
        outside = self.root / "model-cache"
        outside.mkdir()
        (outside / "model.onnx").write_bytes(b"pinned model")
        copy = self.retained(work, "retained.ffffffff", b"y", 1)
        try:
            (copy / "bin").symlink_to(outside, target_is_directory=True)
        except OSError:
            self.skipTest("symbolic links are not permitted here")
        linked = root / "v44" / "retained.gggggggg"
        linked.symlink_to(outside, target_is_directory=True)
        result = cache_retention.collect_retained(root, keep=0, limit=0)
        self.assertEqual(result["removed"], ["v44/retained.ffffffff"])
        self.assertEqual((outside / "model.onnx").read_bytes(), b"pinned model")
        self.assertTrue(linked.is_symlink())

    def test_negative_retained_bounds_are_refused(self):
        with self.assertRaises(ValueError):
            cache_retention.collect_retained(self.root, keep=-1)
        with self.assertRaises(ValueError):
            cache_retention.collect_retained(self.root, limit=-1)

    def test_a_finished_dry_run_tree_is_collected_once_it_is_not_current(self):
        root = self.root / "work"
        dry = root / "v43"
        (dry / "anchor" / "plan").mkdir(parents=True)
        (dry / "anchor" / "shards").mkdir()
        (dry / "anchor" / "shards" / "data").write_bytes(b"unpublished dry-run shards")
        before = cache_retention.collect_work(root, root / "v44", 0, keep=0)
        self.assertEqual(before["removed"], [])
        self.assertGreater(before["pending_bytes"], 0)
        marked = cache_retention.mark_dry_run(dry, "v43", ["anchor"])
        self.assertTrue(marked["complete"] and marked["dry_run"])
        protected = cache_retention.collect_work(root, dry, 0, keep=0)
        self.assertEqual(protected["removed"], [])
        self.assertTrue(dry.is_dir())
        collected = cache_retention.collect_work(root, root / "v44", 0, keep=0)
        self.assertEqual(collected["removed"], ["v43"])
        self.assertFalse(dry.exists())

    def test_a_dry_run_never_releases_another_familys_unfinished_work(self):
        # A failed base run left "windows" unfinished; a later dry run of "anchor" in the same
        # tree must not make it collectable, either by its own marker or by a forged one.
        root = self.root / "work"
        tree = root / "v43"
        for family in ("windows", "anchor"):
            (tree / family / "plan").mkdir(parents=True)
        shard = tree / "windows" / "shards" / "s000" / "vectors.f32"
        shard.parent.mkdir(parents=True)
        shard.write_bytes(b"paid inference of a failed base run")
        refused = cache_retention.mark_dry_run(tree, "v43", ["anchor"])
        self.assertEqual(refused, {"complete": False, "dry_run": True, "retained_pending_families": ["windows"]})
        self.assertFalse((tree / "run-completed.json").exists())
        (tree / "run-completed.json").write_text(json.dumps(
            {"format": cache_retention.DRY_RUN_FORMAT, "tag": "v43", "families": ["anchor"]}))
        result = cache_retention.collect_work(root, root / "v44", 0, keep=0)
        self.assertEqual(result["removed"], [])
        self.assertGreater(result["pending_bytes"], 0)
        self.assertEqual(shard.read_bytes(), b"paid inference of a failed base run")
        # The same dry run of both families finished them both: its tree is then collectable.
        self.assertTrue(cache_retention.mark_dry_run(tree, "v43", ["windows", "anchor"])["complete"])
        self.assertEqual(cache_retention.collect_work(root, root / "v44", 0, keep=0)["removed"], ["v43"])

    def test_the_cli_reports_retained_collection_before_work_collection(self):
        state = self.root / "state"
        work = state / "work" / "v44"
        work.mkdir(parents=True)
        self.retained(work, "retained.hhhhhhhh", b"z" * 8, 1)
        self.retained(work, "retained.iiiiiiii", b"z" * 8, 2)
        report = self.root / "report.json"
        with mock.patch.object(sys, "argv", ["cache_retention.py", "--state", str(state), "--current-work", str(work),
                                             "--report", str(report)]), contextlib.redirect_stdout(io.StringIO()):
            cache_retention.main()
        result = json.loads(report.read_text())
        self.assertEqual(result["retained"]["removed"], ["v44/retained.hhhhhhhh"])
        self.assertEqual(result["retained"]["keep_per_tree"], 1)
        self.assertEqual(result["work"]["current_run_protected"], str(work))

    def test_completion_marker_requires_every_existing_family_and_ignores_archived_outputs(self):
        work = self.root / "work"
        for name in ("selected", "unrelated", "retained.stale"):
            (work / name / "plan").mkdir(parents=True)
        completion = {"format": "otzaria-vector-context-v1", "values": {"tag": "vectors-v30"}}
        (work / "selected" / "completed.json").write_text(json.dumps(completion))
        refused = cache_retention.mark_complete(work, "v30", ["selected"])
        self.assertFalse(refused["complete"])
        self.assertEqual(refused["retained_pending_families"], ["unrelated"])
        self.assertFalse((work / "run-completed.json").exists())
        (work / "unrelated" / "completed.json").write_text(json.dumps(completion))
        self.assertTrue(cache_retention.mark_complete(work, "v30", ["selected"])["complete"])
        marker = json.loads((work / "run-completed.json").read_text())
        self.assertEqual((marker["format"], marker["tag"]), ("otzaria-complete-run-v1", "v30"))

    def test_stale_completion_cannot_collect_a_new_pending_family(self):
        parent = self.root / "work"
        work = self.completed_work(parent, "previously-complete", 1)
        (work / "new-family" / "plan").mkdir(parents=True)
        result = cache_retention.collect_work(parent, parent / "current", 0, keep=0)
        self.assertEqual(result["removed"], [])
        self.assertTrue(work.is_dir())
        self.assertGreater(result["pending_bytes"], 0)
        refused = cache_retention.mark_complete(work, "v30", ["previous-family"])
        self.assertFalse(refused["complete"])
        self.assertFalse((work / "run-completed.json").exists())
        completion = {"format": "otzaria-vector-context-v1", "values": {"tag": "vectors-v30"}}
        (work / "new-family" / "completed.json").write_text(json.dumps(completion))
        self.assertTrue(cache_retention.mark_complete(work, "v30", ["new-family"])["complete"])
        result = cache_retention.collect_work(parent, parent / "current", 0, keep=0)
        self.assertEqual(result["removed"], ["previously-complete"])
        self.assertFalse(work.exists())


class MetricsContracts(Fixture):
    def test_invalid_numeric_or_phase_records_do_not_prevent_failure_diagnostics(self):
        source = self.root / "events.jsonl"
        malformed = [{"phase": []}, {"phase": "x" * 201}, {"wall_s": "bad"},
                     {"wall_s": -1}, {"wall_s": True}, {"wall_s": float("inf")},
                     {"cpu_user_s": float("nan")}, {"bytes": 10**400}, {"max_rss_kib": None}]
        source.write_text("\n".join(map(json.dumps, malformed + [{"phase": "valid", "wall_s": 2}])))
        result = metrics_summary.summarize(source)
        self.assertEqual(result["truncated_or_invalid_lines"], len(malformed))
        self.assertEqual(result["events"], 1)
        self.assertEqual(result["phases"]["valid"]["wall_s"], 2)

    def test_bounded_event_tail_skips_cut_record_and_shares_artifact_budget(self):
        work, out = self.root / "work", self.root / "diagnostics"
        family = work / "family"
        family.mkdir(parents=True)
        source = self.root / "events.jsonl"
        row = json.dumps({"phase": "bounded", "wall_s": 1, "padding": "x" * 512}).encode() + b"\n"
        source.write_bytes(row * ((metrics_summary.MAX_METRICS_BYTES // len(row)) + 8))
        # Each individually fits the allowance, but both plus events do not.
        (family / "first-metrics.json").write_bytes(b"x" * (10 << 20))
        (family / "second-metrics.json").write_bytes(b"x" * (10 << 20))
        result = subprocess.run([sys.executable, str(HERE / "metrics_summary.py"), "--metrics", str(source),
                                 "--work", str(work), "--out", str(out)], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads((out / "run-metrics.json").read_text())
        self.assertGreater(report["omitted_prefix_bytes"], 0)
        self.assertEqual(report["truncated_or_invalid_lines"], 0)
        retained = (out / "events.jsonl").read_bytes()
        self.assertLessEqual(len(retained), metrics_summary.MAX_METRICS_BYTES)
        self.assertTrue(all(json.loads(line)["phase"] == "bounded" for line in retained.splitlines()))
        self.assertLessEqual(sum(p.stat().st_size for p in out.rglob("*") if p.is_file()),
                             metrics_summary.MAX_ARTIFACT_BYTES)
        self.assertEqual(len(list((out / "family").glob("*-metrics.json"))), 1)

    def test_phase_accounting_reports_overlap_and_partial_line_without_raw_text(self):
        source = self.root / "events.jsonl"
        rows = [{"phase": "embed", "kind": "command", "wall_s": 4, "cpu_user_s": 8, "cpu_system_s": 1,
                 "max_rss_kib": 1024, "exit_code": 0, "raw_text": "must not appear in summary"},
                {"phase": "embed", "kind": "command", "wall_s": 2, "cpu_user_s": 2, "cpu_system_s": 0,
                 "max_rss_kib": 2048, "exit_code": 1},
                {"phase": "upload", "wall_s": 3, "bytes": 100},
                {"phase": "embed", "kind": "cache_hit"}]
        source.write_text("\n".join(map(json.dumps, rows)) + '\n{"truncated":\nnull\n')
        result = metrics_summary.summarize(source)
        self.assertEqual(result["truncated_or_invalid_lines"], 2)
        self.assertEqual(result["events"], 4)
        embed = result["phases"]["embed"]
        self.assertEqual((embed["wall_s"], embed["cpu_s"], embed["calls"], embed["failures"], embed["cache_hits"]), (6, 11, 2, 1, 1))
        self.assertEqual(embed["max_child_rss_kib"], 2048)
        self.assertEqual(result["phases"]["upload"]["bytes"], 100)
        self.assertNotIn("must not appear", json.dumps(result))
        self.assertTrue(any("overlap" in note for note in result["notes"]))

    def test_failure_diagnostics_copy_only_allowlisted_reports_and_append_summary(self):
        work, out = self.root / "work", self.root / "diagnostics"
        family = work / "family"
        family.mkdir(parents=True)
        for name, content in (("worker-metrics.json", '{"elapsed_s":3}'), ("estimate.json", '{"bytes":4}'),
                              ("embed.jsonl", "private passage text"), ("tokenizer.json", "private model contents")):
            (family / name).write_text(content)
        (family / "linked-metrics.json").symlink_to(family / "embed.jsonl")
        (family / "huge-metrics.json").write_bytes(b"x" * (33 << 20))
        metrics = self.root / "missing-events.jsonl"
        summary = self.root / "step-summary.md"
        summary.write_text("existing summary\n")
        result = subprocess.run([sys.executable, str(HERE / "metrics_summary.py"), "--metrics", str(metrics),
                                 "--work", str(work), "--out", str(out), "--summary", str(summary)], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual({p.name for p in (out / "family").iterdir()}, {"worker-metrics.json", "estimate.json"})
        report = json.loads((out / "run-metrics.json").read_text())
        self.assertEqual(report["events"], 0)
        self.assertIn("No phase started", (out / "summary.md").read_text())
        self.assertTrue(summary.read_text().startswith("existing summary\n"))


if __name__ == "__main__":
    unittest.main()
