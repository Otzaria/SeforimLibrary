"""Verified local index/DB handoff; optional cache with a release-download fallback."""
from __future__ import annotations
import argparse
from contextlib import contextmanager
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
from pipeline_state import atomic_json, fingerprint
import capacity


def identity(provenance: dict, tag: str) -> str:
    if provenance.get("schemaVersion") != 1 or provenance.get("libraryReleaseTag") != tag:
        raise ValueError("input handoff provenance names a different release/schema")
    for name in ("indexArchiveSha256", "seforimDbZstSha256"):
        value = provenance.get(name, "")
        if len(value) != 64 or any(c not in "0123456789abcdef" for c in value):
            raise ValueError(f"invalid provenance digest: {name}")
    return hashlib.sha256(json.dumps(provenance, sort_keys=True,
                                    separators=(",", ":")).encode()).hexdigest()


@contextmanager
def locked(cache: Path):
    cache.mkdir(parents=True, exist_ok=True)
    with (cache / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def copy(source: Path, target: Path):
    if source.is_symlink():
        raise ValueError("handoff cannot contain symbolic links")
    target.parent.mkdir(parents=True, exist_ok=True)
    # Reflink when available; a real copy on another filesystem. Never hard-link
    # writable inputs across a job cleanup boundary.
    if source.is_dir():
        target.mkdir()
        for child in sorted(source.iterdir()):
            copy(child, target / child.name)
    else:
        subprocess.run(["cp", "--reflink=auto", "--", str(source), str(target)], check=True)


def size_of(value):
    if value["kind"] == "file":
        return value["size"]
    return sum(size_of(v) for v in value["files"].values())


def stored_bytes(path):
    """Actual logical file bytes, including receipts; never follow cache symlinks."""
    if path.is_symlink() or not path.is_dir():
        return path.lstat().st_size
    total = 0
    def failed(error):
        raise error
    for root, directories, files in os.walk(path, followlinks=False, onerror=failed):
        for name in list(directories):
            child = Path(root) / name
            if child.is_symlink():
                total += child.lstat().st_size
                directories.remove(name)
        total += sum((Path(root) / name).lstat().st_size for name in files)
    return total


def check_copy_space(path, needed):
    reserve = float(os.environ.get("VECTORS_CAPACITY_RESERVE_GIB", "2"))
    if not math.isfinite(reserve) or reserve < 0:
        raise ValueError("input copy reserve must be finite and nonnegative")
    host = capacity.host_volume(os.environ.get("VECTORS_INPUT_HOST_FREE_PATH")
                                or os.environ.get("VECTORS_HOST_FREE_PATH"))
    checks = capacity.check(path, needed, int(reserve * 1024 ** 3), host)
    if not all(item["passed"] for item in checks):
        raise ValueError("input snapshot copy lacks filesystem/host space plus reserve")


def publish(cache: Path, tag: str, index: Path, db: Path, provenance: Path,
            max_bytes: int = 20 * 1024**3, keep: int = 2):
    prov = json.loads(provenance.read_text())
    key = identity(prov, tag)
    if not (index / "meta.json").is_file() or not db.is_file():
        raise ValueError("handoff needs a complete index and database")
    expected = {"index": fingerprint(index), "db": fingerprint(db)}
    size = sum(size_of(v) for v in expected.values())
    receipt = {"format": "otzaria-vector-input-v1", "provenance": prov,
               "tag": tag, "files": expected, "bytes": size}
    allocation = size + len(json.dumps(receipt, sort_keys=True, ensure_ascii=False,
                                       separators=(",", ":")).encode()) + 1
    if allocation > max_bytes:
        raise ValueError(f"input snapshot {allocation} exceeds cache budget {max_bytes}")
    if type(keep) is not int or keep < 1:
        raise ValueError("input cache must keep at least the snapshot it publishes")
    with locked(cache):
        dest = cache / key
        # This lock excludes every publisher and restorer. A partial directory
        # left by SIGKILL therefore has no live owner and is never a cache hit.
        for partial in cache.iterdir():
            if partial.name.startswith(".partial-") and partial.is_dir() and not partial.is_symlink():
                shutil.rmtree(partial)
        if dest.exists():
            if checked(dest, prov, tag)["files"] != expected:
                raise ValueError("same provenance names different producer input bytes")
        # Cache GC cannot race a restore: both hold the same lock. Only complete
        # cache entries are eligible; failed/staged data never counts as a hit.
        # restore() reads one exact tag, so older snapshots beyond `keep` are never read.
        entries = sorted((p for p in cache.iterdir() if p != dest and p.is_dir()
                          and not p.is_symlink() and re.fullmatch(r"[0-9a-f]{64}", p.name)
                          and (p / "receipt.json").is_file()), key=lambda p: p.stat().st_mtime)
        used = sum(stored_bytes(p) for p in cache.iterdir() if p.name != ".lock")
        needed = 0 if dest.exists() else allocation
        for position, entry in enumerate(entries):
            if used + needed <= max_bytes and len(entries) - position < keep:
                break
            previous = stored_bytes(entry)
            shutil.rmtree(entry)
            used -= previous
        if used + needed > max_bytes:
            raise ValueError("input cache contains protected/unrecognized data beyond its budget")
        if dest.exists():
            return dest
        check_copy_space(cache, allocation)
        temporary = Path(tempfile.mkdtemp(prefix=".partial-", dir=cache))
        try:
            copy(index, temporary / "index")
            copy(db, temporary / "seforim.db")
            actual = {"index": fingerprint(temporary / "index"),
                      "db": fingerprint(temporary / "seforim.db")}
            if actual != expected:
                raise ValueError("source changed during input handoff")
            atomic_json(temporary / "receipt.json", receipt)
            os.replace(temporary, dest)
        finally:
            if temporary.exists():
                shutil.rmtree(temporary)
        return dest


def checked(snapshot: Path, provenance: dict, tag: str):
    receipt = json.loads((snapshot / "receipt.json").read_text())
    if (receipt.get("format") != "otzaria-vector-input-v1" or receipt.get("tag") != tag
            or receipt.get("provenance") != provenance):
        raise ValueError("handoff receipt identity mismatch")
    actual = {"index": fingerprint(snapshot / "index"),
              "db": fingerprint(snapshot / "seforim.db")}
    if actual != receipt.get("files"):
        raise ValueError("handoff digest mismatch")
    return receipt


def restore(cache: Path, tag: str, provenance: Path, out: Path):
    prov = json.loads(provenance.read_text())
    key = identity(prov, tag)
    with locked(cache):
        snapshot = cache / key
        if not snapshot.exists():
            return False
        receipt = checked(snapshot, prov, tag)
        target = out / "index" / "index"
        db = out / "seforim.db"
        if target.exists() or db.exists():
            raise ValueError("handoff destination already exists; preserve it for verified resume")
        check_copy_space(out, sum(size_of(value) for value in receipt["files"].values()))
        try:
            copy(snapshot / "index", target)
            copy(snapshot / "seforim.db", db)
            restored = {"index": fingerprint(target), "db": fingerprint(db)}
            if restored != receipt["files"]:
                raise ValueError("restored input handoff failed its destination digests")
        except BaseException:
            if target.exists():
                shutil.rmtree(target)
            db.unlink(missing_ok=True)
            raise
        os.utime(snapshot, None)
        return True


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action", choices=["publish", "restore"])
    p.add_argument("--cache", type=Path, required=True)
    p.add_argument("--tag", required=True)
    p.add_argument("--provenance", type=Path, required=True)
    p.add_argument("--index", type=Path)
    p.add_argument("--db", type=Path)
    p.add_argument("--out", type=Path)
    p.add_argument("--max-gib", type=int, default=20)
    p.add_argument("--keep", type=int, default=2)
    a = p.parse_args()
    if a.action == "publish":
        if a.index is None or a.db is None or a.max_gib < 1 or a.keep < 1:
            p.error("publish needs --index, --db, a positive cache budget and --keep of at least 1")
        print(publish(a.cache, a.tag, a.index, a.db, a.provenance, a.max_gib * 1024**3, a.keep))
    else:
        if a.out is None:
            p.error("restore needs --out")
        return 0 if restore(a.cache, a.tag, a.provenance, a.out) else 3
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        print(f"input handoff: {error}", file=sys.stderr)
        raise SystemExit(2)
