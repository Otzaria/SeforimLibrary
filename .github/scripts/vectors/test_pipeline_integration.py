"""Small real-file/git/process gates for pipeline boundaries; no network/models."""
import contextlib
import fcntl
import hashlib
import io
import json
import os
import re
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
import input_handoff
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
        for name in ("otzaria-semantic-search", "export_semantic_plan", "validate_semantic_vectors"):
            (state / "bin" / (name + ".patches")).write_text(sha256(self.manifest))
        dependency_patches.main(["--manifest", str(self.manifest), "check-installed", "--state", str(state)])
        (state / "bin" / "validate_semantic_vectors.patches").write_text("stale")
        with self.assertRaisesRegex(ValueError, "validate_semantic_vectors"):
            dependency_patches.main(["--manifest", str(self.manifest), "check-installed", "--state", str(state)])
        new = ["--manifest", str(self.manifest), "check-installed", "--state", str(state), "--new-engine"]
        with self.assertRaisesRegex(ValueError, "build-plan does not match"):
            dependency_patches.main(new)
        for name in ("build-plan", "key-delta"):
            (state / "bin" / (name + ".patches")).write_text(sha256(self.manifest))
        dependency_patches.main(new)


class RetentionContracts(Fixture):
    def receipt(self, root, key, payload, timestamp):
        root.mkdir(parents=True, exist_ok=True)
        key, digest = hashlib.sha256(key.encode()).hexdigest(), hashlib.sha256(payload).hexdigest()
        data = root / (digest + ".data")
        data.write_bytes(payload)
        receipt = root / (key + ".json")
        receipt.write_text(json.dumps({"key": key, "digest": digest, "bytes": len(payload)}))
        os.utime(receipt, ns=(timestamp, timestamp))
        return receipt, data

    def test_lru_evicts_receipts_before_payload_and_preserves_shared_reference(self):
        cache = self.root / "source"
        older, data = self.receipt(cache, "old", b"shared payload" * 30, 1)
        newer, same = self.receipt(cache, "new", data.read_bytes(), 2)
        self.assertEqual(data, same)
        budget = data.stat().st_size + newer.stat().st_size
        result = cache_retention.collect_cache([cache], budget)
        self.assertEqual(result["removed_receipts"], 1)
        self.assertFalse(older.exists())
        self.assertTrue(newer.exists() and data.exists())
        self.assertEqual(result["bytes"], budget)
        cache_retention.collect_cache([cache], 0)
        self.assertFalse(newer.exists() or data.exists())

    def test_orphan_payload_and_uncommitted_temp_are_collected_with_no_live_producer(self):
        source, expected, plan = [self.root / name for name in ("source", "expected", "plan")]
        retained = []
        for index, root in enumerate((source, expected, plan)):
            receipt, data = self.receipt(root, f"key-{index}", f"payload-{index}".encode(), index + 1)
            retained.extend((receipt, data))
            (root / ".tmpInterrupted").write_bytes(b"partial")
            (root / ("f" * 64 + ".data")).write_bytes(b"orphan")
        result = cache_retention.collect_cache([source, expected, plan], 1 << 20)
        self.assertEqual(result["removed_receipts"], 0)
        self.assertTrue(all(path.is_file() for path in retained))
        for root in (source, expected, plan):
            self.assertEqual(set(root.iterdir()), {p for p in retained if p.parent == root})

    def test_invalid_committed_receipt_or_symlink_prevents_committed_eviction(self):
        root = self.root / "source"
        receipt, data = self.receipt(root, "invalid", b"keep", 1)
        document = json.loads(receipt.read_text())
        document["bytes"] = True
        receipt.write_text(json.dumps(document))
        with self.assertRaisesRegex(ValueError, "invalid committed"):
            cache_retention.collect_cache([root], 0)
        self.assertTrue(data.exists() and receipt.exists())
        receipt.write_text(json.dumps(dict(document, bytes=4)))
        (root / "external").symlink_to(self.root / "elsewhere")
        with self.assertRaisesRegex(ValueError, "symbolic-link"):
            cache_retention.collect_cache([root], 0)
        self.assertTrue(data.exists() and receipt.exists())

    def test_each_namespace_is_trimmed_below_its_bound_within_the_combined_budget(self):
        # The plugin admits nothing into a full namespace; the combined budget alone never frees one.
        roots = [self.root / "source-cache/source", self.root / "source-cache/expected", self.root / "plan-cache"]
        made = {}
        for index, root in enumerate(roots):
            made[root] = [self.receipt(root, f"{root.name}-{age}", bytes([index, age]) * 500, 10 * index + age)
                          for age in range(4)]
        entry = sum(path.stat().st_size for path in made[roots[0]][0])
        result = cache_retention.collect_cache(roots, 1 << 30, 2 * entry)
        for root in roots:
            kept = [all(path.exists() for path in pair) for pair in made[root]]
            self.assertEqual(kept, [False, False, True, True])  # least recently used first, per namespace
            self.assertLessEqual(result["namespace_bytes"][root.relative_to(self.root).as_posix()], 2 * entry)
        self.assertEqual(result["removed_receipts"], 6)
        self.assertEqual(set(result["namespace_bytes"]), {"source-cache/source", "source-cache/expected", "plan-cache"})
        self.assertEqual(result["bytes"], sum(result["namespace_bytes"].values()))

    def test_namespace_limit_keeps_a_quarter_of_the_plugin_bound_free(self):
        self.assertEqual(cache_retention.namespace_limit({}), 6 * cache_retention.GIB)
        self.assertEqual(cache_retention.namespace_limit({cache_retention.NAMESPACE_BYTES_ENV: "400"}), 300)
        self.assertIsNone(cache_retention.namespace_limit({cache_retention.NAMESPACE_BYTES_ENV: "0"}))
        for bad in ("-1", "8GiB", ""):
            with self.assertRaisesRegex(ValueError, "nonnegative integer"):
                cache_retention.namespace_limit({cache_retention.NAMESPACE_BYTES_ENV: bad})

    def test_namespace_trim_preserves_shared_payload_until_its_last_receipt(self):
        roots = [self.root / "source", self.root / "plan"]
        older, payload = self.receipt(roots[0], "old", b"shared" * 100, 1)
        newer, _ = self.receipt(roots[0], "new", payload.read_bytes(), 2)
        other, other_payload = self.receipt(roots[1], "other", b"shared" * 100, 3)
        budget = payload.stat().st_size + newer.stat().st_size
        result = cache_retention.collect_cache(roots, 2 * budget, budget)
        self.assertEqual(result["removed_receipts"], 1)
        self.assertFalse(older.exists())
        self.assertTrue(all(path.exists() for path in (newer, payload, other, other_payload)))
        self.assertEqual(result["bytes"], 2 * budget)

    def test_combined_budget_still_applies_after_namespace_trim(self):
        roots = [self.root / "source", self.root / "expected", self.root / "plan"]
        pairs = [self.receipt(root, str(index), bytes([index]) * 100, index)
                 for index, root in enumerate(roots)]
        budget = sum(path.stat().st_size for path in pairs[-1])
        result = cache_retention.collect_cache(roots, budget, budget)
        self.assertEqual(result["removed_receipts"], 2)
        self.assertEqual(result["bytes"], budget)
        self.assertEqual([all(path.exists() for path in pair) for pair in pairs], [False, False, True])

    def test_namespace_bound_is_the_plugins(self):
        patch = (HERE / "patches/plugin.patch").read_text()
        constant = re.search(r"^\+const DEFAULT_NAMESPACE_BYTES: u64 = ([0-9 *]+);$", patch, re.M)
        self.assertIsNotNone(constant, "plugin.patch no longer defines DEFAULT_NAMESPACE_BYTES")
        product = 1
        for factor in constant.group(1).split("*"):
            product *= int(factor)
        self.assertEqual(product, cache_retention.DEFAULT_NAMESPACE_BYTES)
        self.assertIn(f'std::env::var("{cache_retention.NAMESPACE_BYTES_ENV}")', patch)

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


@unittest.skipUnless(all(shutil.which(tool) for tool in ("bash", "jq", "flock", "cp")), "shell handoff tools required")
class IndexHandoffContracts(Fixture):
    def setUp(self):
        super().setUp()
        self.work = self.root / "work with spaces"
        self.state = self.root / "state with spaces"
        for folder in (self.work / "parts", self.work / "index", self.work / "books", self.state / "bin"):
            folder.mkdir(parents=True)
        (self.work / "index" / "meta.json").write_text('{"segments":[]}')
        (self.work / "index" / "segment.data").write_bytes(b"immutable index bytes")
        (self.work / "books" / "seforim.db").write_bytes(b"immutable database fixture")
        self.tag = "v30-20261130120000"
        self.provenance = {"schemaVersion": 1, "libraryReleaseTag": self.tag,
                           "indexArchiveSha256": "a" * 64, "seforimDbZstSha256": "b" * 64}
        self.provenance_file = self.work / "parts" / "otzaria-library-index.provenance.json"
        self.provenance_file.write_text(json.dumps(self.provenance))
        self.catalog = self.work / "parts" / "otzaria-library-index.source-catalog.json"
        self.metadata = self.work / "vector-catalog-metadata.json"
        self.environment = {**os.environ, "VECTORS_STATE": str(self.state), "VECTORS_INPUT_CACHE_GIB": "1",
                            "VECTORS_CAPACITY_RESERVE_GIB": "0", "VECTORS_INPUT_HOST_FREE_PATH": str(self.root)}

    def run_handoff(self, action, **environment):
        return subprocess.run(["bash", str(HERE / "index_handoff.sh"), action, str(self.work), self.tag],
                              capture_output=True, text=True, env={**self.environment, **environment})

    def producer(self):
        body = r'''#!/usr/bin/env python3
import hashlib, json, os, pathlib, sys
destination = pathlib.Path(sys.argv[sys.argv.index("--source-catalog-out")+1])
destination.write_bytes(b'{"fixture":"catalog"}\n')
if os.environ.get("FIXTURE_CATALOG_FAIL") == "1":
    raise SystemExit(19)
digest = hashlib.sha256(destination.read_bytes()).hexdigest()
print(json.dumps({"catalogSha256": "0"*64 if os.environ.get("FIXTURE_CATALOG_BAD_SHA") == "1" else digest}))
'''
        executable = self.state / "bin" / "export_semantic_plan"
        executable.write_text(body)
        executable.chmod(0o755)
        patchset = sha256(HERE / "patches" / "manifest.json")
        for name in ("otzaria-semantic-search", "export_semantic_plan", "validate_semantic_vectors"):
            (self.state / "bin" / (name + ".patches")).write_text(patchset)
        return patchset

    def test_unavailable_or_stale_producer_uses_optional_catalog_fallback(self):
        result = self.run_handoff("catalog")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(self.metadata.read_text()), {})
        self.producer()
        (self.state / "bin" / "export_semantic_plan.patches").write_text("stale")
        result = self.run_handoff("catalog")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(self.catalog.exists())

    def test_catalog_is_bound_to_producer_patchset_and_exact_output_digest(self):
        patchset = self.producer()
        result = self.run_handoff("catalog")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(self.metadata.read_text()), {"sourceCatalogAsset": self.catalog.name,
                         "sourceCatalogSha256": sha256(self.catalog), "sourceCatalogPatchset": patchset})
        failed = self.run_handoff("catalog", FIXTURE_CATALOG_BAD_SHA="1")
        self.assertNotEqual(failed.returncode, 0)
        self.assertIn("catalog producer digest mismatch", failed.stdout)
        self.assertEqual(json.loads(self.metadata.read_text()), {})

    def test_busy_state_or_failed_producer_keeps_verified_download_fallback(self):
        self.producer()
        with (self.state / ".lock").open("a") as held:
            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
            result = self.run_handoff("catalog")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("state is busy", result.stdout)
            self.assertFalse(self.catalog.exists())
        result = self.run_handoff("catalog", FIXTURE_CATALOG_FAIL="1")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(self.catalog.exists())
        self.assertEqual(json.loads(self.metadata.read_text()), {})

    def test_producer_replacement_before_lock_is_rechecked_under_lease(self):
        self.producer()
        wrappers = self.root / "wrappers"
        wrappers.mkdir()
        wrapper = wrappers / "flock"
        wrapper.write_text('#!/usr/bin/env bash\nset -euo pipefail\n'
                           'printf stale > "$VECTORS_STATE/bin/export_semantic_plan.patches"\n'
                           'exec "$FIXTURE_REAL_FLOCK" "$@"\n')
        wrapper.chmod(0o755)
        result = self.run_handoff("catalog", PATH=str(wrappers) + os.pathsep + os.environ["PATH"],
                                  FIXTURE_REAL_FLOCK=shutil.which("flock"))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("producer changed before the state lease", result.stdout)
        self.assertFalse(self.catalog.exists())
        self.assertEqual(json.loads(self.metadata.read_text()), {})

    def test_real_local_snapshot_survives_producer_cleanup_and_restores_verified_bytes(self):
        result = self.run_handoff("publish")
        self.assertEqual(result.returncode, 0, result.stderr)
        cache = self.state / "input-cache"
        snapshot = cache / input_handoff.identity(self.provenance, self.tag)
        self.assertTrue((snapshot / "receipt.json").is_file())
        original = (self.work / "books" / "seforim.db").read_bytes()
        shutil.rmtree(self.work / "index")
        shutil.rmtree(self.work / "books")
        target = self.root / "restored"
        target.mkdir()
        with mock.patch.dict(os.environ, self.environment):
            self.assertTrue(input_handoff.restore(cache, self.tag, self.provenance_file, target))
        self.assertEqual((target / "seforim.db").read_bytes(), original)
        self.assertEqual((target / "index" / "index" / "segment.data").read_bytes(), b"immutable index bytes")
        (snapshot / "seforim.db").write_bytes(b"corrupted cache")
        refused = self.root / "refused"
        refused.mkdir()
        with mock.patch.dict(os.environ, self.environment), self.assertRaisesRegex(ValueError, "handoff digest mismatch"):
            input_handoff.restore(cache, self.tag, self.provenance_file, refused)
        self.assertEqual(list(refused.iterdir()), [])

    def publish_tag(self, cache, tag, keep, mtime):
        provenance = {**self.provenance, "libraryReleaseTag": tag}
        path = self.root / f"provenance-{tag}.json"
        path.write_text(json.dumps(provenance))
        with mock.patch.dict(os.environ, self.environment):
            snapshot = input_handoff.publish(cache, tag, self.work / "index", self.work / "books" / "seforim.db",
                                             path, 1024 ** 3, keep)
        os.utime(snapshot, (mtime, mtime))
        return snapshot.name

    def test_snapshot_count_is_bounded_to_the_newest_tags(self):
        cache = self.state / "input-cache"
        oldest = self.publish_tag(cache, "v41-20261201000000", 2, 1_000)
        middle = self.publish_tag(cache, "v42-20261202000000", 2, 2_000)
        # A staged copy, an unreceipted directory and foreign files are never collected by count.
        (cache / ("f" * 64)).mkdir()
        (cache / "notes.txt").write_text("operator note")
        newest = self.publish_tag(cache, "v43-20261203000000", 2, 3_000)
        kept = sorted(p.name for p in cache.iterdir() if p.name != ".lock")
        self.assertEqual(kept, sorted([middle, newest, "f" * 64, "notes.txt"]))
        self.assertNotIn(oldest, kept)
        # Republishing a kept tag removes nothing more, and keep=1 retains only the published snapshot.
        self.assertEqual(self.publish_tag(cache, "v43-20261203000000", 2, 3_000), newest)
        self.assertTrue((cache / middle).is_dir())
        latest = self.publish_tag(cache, "v44-20261204000000", 1, 4_000)
        self.assertEqual(sorted(p.name for p in cache.iterdir() if re.fullmatch(r"[0-9a-f]{64}", p.name)
                                and (p / "receipt.json").is_file()), [latest])

    def test_snapshot_keep_below_one_is_refused_before_any_change(self):
        cache = self.state / "input-cache"
        kept = self.publish_tag(cache, "v41-20261201000000", 2, 1_000)
        with self.assertRaisesRegex(ValueError, "at least the snapshot it publishes"):
            self.publish_tag(cache, "v42-20261202000000", 0, 2_000)
        self.assertTrue((cache / kept / "receipt.json").is_file())
        result = self.run_handoff("publish", VECTORS_INPUT_CACHE_KEEP="0")
        self.assertEqual(result.returncode, 0)
        self.assertIn("--keep of at least 1", result.stderr)
        self.assertIn("verified release downloads", result.stdout)

    def test_optional_snapshot_failure_does_not_delete_release_inputs(self):
        before = (self.work / "books" / "seforim.db").read_bytes()
        result = self.run_handoff("publish", VECTORS_INPUT_CACHE_GIB="0")
        self.assertEqual(result.returncode, 0)
        self.assertIn("verified release downloads", result.stdout)
        self.assertEqual((self.work / "books" / "seforim.db").read_bytes(), before)
        self.assertTrue(self.provenance_file.exists())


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
