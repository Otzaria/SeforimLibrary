"""Bound disposable caches and completed work while the pipeline holds STATE/.lock.

Pending/failed builds are never collected. Source cache receipts are removed
before their unreferenced payloads; shared content survives until its last ref.
No GitHub release or ledger is deleted by this module.
"""
from __future__ import annotations
import argparse
import json
import os
from pathlib import Path
import re
import shutil
import time
from pipeline_state import atomic_json

GIB = 1024 ** 3
# The plugin's per-namespace admission bound (semantic_plan_cache.rs in patches/plugin.patch).
NAMESPACE_BYTES_ENV = "OTZARIA_VECTOR_CACHE_NAMESPACE_BYTES"
DEFAULT_NAMESPACE_BYTES = 8 * GIB


def tree_bytes(path):
    if path.is_symlink():
        raise ValueError("retention refuses symbolic-link trees")
    if path.is_file():
        return path.stat().st_size
    result = 0
    if path.exists():
        for child in path.rglob("*"):
            if child.is_symlink():
                raise ValueError("retention refuses symbolic-link entries")
            if child.is_file():
                result += child.stat().st_size
    return result


RETAINED_PREFIX = "retained."
DRY_RUN_FORMAT = "otzaria-dry-run-v1"


def stored_bytes(path):
    """Bytes a diagnostic tree occupies, links counted as links and never followed."""
    result = 0
    for parent, dirs, files in os.walk(path, followlinks=False):
        for name in files + [d for d in dirs if os.path.islink(os.path.join(parent, d))]:
            result += os.lstat(os.path.join(parent, name)).st_size
    return result


def collect_retained(root, keep=1, limit=8 * GIB):
    """Bound the diagnostic copies preserve_output leaves in every work tree.

    preserve_output moves a stale or incomplete output into WORK/retained.* so a failure
    can be inspected by hand; no stage reads one back. collect_work protects the current
    tree and every pending one, so on one tag these only grew: the v44 tree reached
    143.5 GB against its 40 GiB bound across runs 50698568734..50739021845 (removed: [])
    while the Windows host disk under WSL fell to 4.3 GB free. Each tree keeps its newest
    `keep` while they fit in `limit` bytes; the rest go, oldest first. Nothing else in a
    tree, and no checkpoint, ledger, cache or release, is touched.
    """
    if limit < 0 or keep < 0:
        raise ValueError("retained limits cannot be negative")
    removed, removed_bytes, kept_bytes = [], 0, 0
    trees = sorted(p for p in root.iterdir() if p.is_dir() and not p.is_symlink()) if root.exists() else []
    for work in trees:
        retained = [p for p in work.iterdir()
                    if p.name.startswith(RETAINED_PREFIX) and p.is_dir() and not p.is_symlink()]
        retained.sort(key=lambda p: (p.stat().st_mtime_ns, p.name), reverse=True)
        used = 0
        for index, path in enumerate(retained):
            size = stored_bytes(path)
            if index < keep and used + size <= limit:
                used += size
                continue
            shutil.rmtree(path)
            removed.append(f"{work.name}/{path.name}")
            removed_bytes += size
        kept_bytes += used
    return {"removed": removed, "removed_bytes": removed_bytes, "kept_bytes": kept_bytes,
            "keep_per_tree": keep, "limit_bytes": limit}


def namespace_limit(environ):
    """What a namespace keeps between runs: a quarter of the plugin's bound stays free, since
    a full namespace admits nothing and the plugin never evicts. None (no trim) for bound 0."""
    value = environ.get(NAMESPACE_BYTES_ENV)
    if value is None:
        bound = DEFAULT_NAMESPACE_BYTES
    elif re.fullmatch(r"[0-9]+", value):
        bound = int(value)
    else:
        raise ValueError(f"{NAMESPACE_BYTES_ENV} must be a nonnegative integer")
    return bound - bound // 4 if bound else None


def collect_cache(roots, limit, per_root_limit=None):
    if limit < 0 or (per_root_limit is not None and per_root_limit < 0):
        raise ValueError("cache limit cannot be negative")
    receipts, payloads, other_bytes, root_bytes = {}, {}, 0, {}
    for root in roots:
        if not root.exists():
            continue
        tree_bytes(root)  # reject symlinks before deleting anything
        # tempfile's uncommitted files cannot be referenced by a receipt. The
        # global state lease proves no producer is currently writing them.
        for path in root.glob(".tmp*"):
            if path.is_file():
                path.unlink()
        for path in root.glob("*.json"):
            if re.fullmatch(r"[0-9a-f]{64}\.json", path.name) is None:
                continue
            row = json.loads(path.read_text())
            if (row.get("key") != path.stem or type(row.get("bytes")) is not int
                    or row["bytes"] < 0 or re.fullmatch(r"[0-9a-f]{64}", row.get("digest", "")) is None):
                raise ValueError("invalid committed cache receipt; preserve for inspection")
            payload = root / (row["digest"] + ".data")
            receipts[path] = (path.stat().st_mtime_ns, payload)
        for path in root.glob("*.data"):
            if re.fullmatch(r"[0-9a-f]{64}\.data", path.name):
                payloads[path] = path.stat().st_size
        unmanaged = sum(path.stat().st_size for path in root.iterdir()
                        if path.is_file() and path not in receipts and path not in payloads)
        other_bytes += unmanaged
        root_bytes[root] = unmanaged
    references = {}
    for _, payload in receipts.values():
        references[payload] = references.get(payload, 0) + 1
    removed, removed_bytes = 0, 0
    # Interrupted atomic writes may leave payloads with no committed receipt.
    for payload, size in list(payloads.items()):
        if payload not in references:
            payload.unlink(); removed_bytes += size; del payloads[payload]
    for payload, size in payloads.items():
        root_bytes[payload.parent] += size
    for receipt in receipts:
        root_bytes[receipt.parent] += receipt.stat().st_size

    def evict(candidates, within):
        nonlocal removed, removed_bytes
        for receipt, (_, payload) in sorted(candidates, key=lambda item: item[1][0]):
            if not within(receipt.parent):
                continue
            size = receipt.stat().st_size
            receipt.unlink(); removed_bytes += size; removed += 1; root_bytes[receipt.parent] -= size
            del receipts[receipt]
            references[payload] -= 1
            if references[payload] == 0 and payload in payloads:
                size = payloads.pop(payload)
                payload.unlink(); removed_bytes += size; root_bytes[payload.parent] -= size

    base = Path(os.path.commonpath(roots)) if len(roots) > 1 else roots[0].parent if roots else None
    label = lambda root: root.relative_to(base).as_posix()  # no host paths in reports
    if per_root_limit is not None:
        evict(list(receipts.items()), lambda root: root_bytes[root] > per_root_limit)
    evict(list(receipts.items()), lambda root: sum(root_bytes.values()) > limit)
    return {"bytes": sum(root_bytes.values()), "unmanaged_bytes_preserved": other_bytes,
            "removed_bytes": removed_bytes, "removed_receipts": removed, "limit_bytes": limit,
            "namespace_limit_bytes": per_root_limit,
            "namespace_bytes": {label(root): used for root, used in root_bytes.items()}}


def collect_work(root, current, limit, keep=2):
    if limit < 0 or keep < 0:
        raise ValueError("work limits cannot be negative")
    if not root.exists():
        return {"removed": [], "pending_bytes": 0, "completed_bytes": 0}
    candidates, pending_bytes, current_bytes = [], 0, 0
    for path in root.iterdir():
        if path.is_symlink() or not path.is_dir():
            continue
        size = tree_bytes(path)
        if path.resolve() == current.resolve():
            current_bytes += size
            continue
        receipt = path / "run-completed.json"
        try:
            data = json.loads(receipt.read_text())
        except (OSError, ValueError):
            data = {}
        # A finished dry run publishes nothing and records no family completion, so before
        # its own marker existed no tree it left was ever collectable, whatever its tag.
        # Its marker covers only the families it built: unfinished work of any other keeps the tree.
        dry_run = (data.get("format") == DRY_RUN_FORMAT and isinstance(data.get("tag"), str)
                   and isinstance(data.get("families"), list)
                   and not set(pending_families(path, data["tag"])) - set(data["families"]))
        if not dry_run and (data.get("format") != "otzaria-complete-run-v1" or not isinstance(data.get("tag"), str)
                or not (path / "checkpoints/run-context.json").is_file() or pending_families(path, data["tag"])):
            pending_bytes += size
            continue
        candidates.append((receipt.stat().st_mtime_ns, path, size))
    used = current_bytes + sum(size for _, _, size in candidates)
    removed = []
    remaining = len(candidates) + int(current_bytes > 0)
    for _, path, size in sorted(candidates):
        if used <= limit and remaining <= keep:
            break
        shutil.rmtree(path); removed.append(path.name); used -= size; remaining -= 1
    return {"removed": removed, "pending_bytes": pending_bytes, "completed_bytes": used,
            "limit_bytes": limit, "current_run_protected": str(current)}


def pending_families(work, tag):
    pending = []
    for child in work.iterdir():
        if not child.is_dir() or child.name.startswith("retained.") or not (child / "plan").is_dir():
            continue
        try:
            completed = json.loads((child / "completed.json").read_text())
        except (OSError, ValueError):
            completed = {}
        if (completed.get("format") != "otzaria-vector-context-v1"
                or not completed.get("values", {}).get("tag", "").endswith("-" + tag)):
            pending.append(child.name)
    return pending


def mark_complete(work, tag, families):
    """An unrelated unfinished family prevents collection of this whole tree."""
    pending = pending_families(work, tag)
    if pending:
        (work / "run-completed.json").unlink(missing_ok=True)
        return {"complete": False, "retained_pending_families": pending}
    atomic_json(work / "run-completed.json", {"format": "otzaria-complete-run-v1", "tag": tag,
                "families": families, "completed_at": time.time()})
    return {"complete": True, "families": families}


def mark_dry_run(work, tag, families):
    """A dry run that finished every family: its tree is collectable like a completed run
    once it is no longer current. A later run in the same tree renames the marker away first.
    Like mark_complete, an unfinished family it did not build (a failed base run's) keeps it."""
    pending = sorted(set(pending_families(work, tag)) - set(families))
    if pending:
        (work / "run-completed.json").unlink(missing_ok=True)
        return {"complete": False, "dry_run": True, "retained_pending_families": pending}
    atomic_json(work / "run-completed.json", {"format": DRY_RUN_FORMAT, "tag": tag,
                "families": families, "completed_at": time.time()})
    return {"complete": True, "dry_run": True, "families": families}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--current-work", type=Path, required=True)
    parser.add_argument("--cache-gib", type=int, default=24)
    parser.add_argument("--work-gib", type=int, default=40)
    parser.add_argument("--keep-runs", type=int, default=2)
    parser.add_argument("--retained-keep", type=int, default=1)
    parser.add_argument("--retained-gib", type=int, default=8)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    result = {"format": "otzaria-vector-retention-v1", "at_unix_s": time.time(),
              "cache": collect_cache([args.state / "source-cache/source", args.state / "source-cache/expected",
                                      args.state / "plan-cache"], args.cache_gib * GIB,
                                     namespace_limit(os.environ)),
              # Diagnostic copies first: collect_work then measures trees without them.
              "retained": collect_retained(args.state / "work", args.retained_keep, args.retained_gib * GIB)}
    result["work"] = collect_work(args.state / "work", args.current_work, args.work_gib * GIB, args.keep_runs)
    atomic_json(args.report, result)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
