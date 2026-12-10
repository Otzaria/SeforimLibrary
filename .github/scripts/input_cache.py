#!/usr/bin/env python3
"""Digest-keyed cache of the build's immutable source archives on the runner.

  input_cache.py lookup --sha256 HEX --dest PATH   exit 0 hit (PATH materialised), 3 miss
  input_cache.py store  --sha256 HEX --src PATH     PATH must hash to HEX; then cached
  input_cache.py report

An entry is <cache>/<sha256>.blob, named by the sha256 of its bytes: the same
pinned digest the build verifies a download against. Entries are read-only
and only ever renamed into place whole (atomic). Every lookup re-hashes the
entry before handing it out, so a truncated, replaced or corrupted entry is
evicted and the caller downloads it again; a hit is hard-linked (or copied
across filesystems) to the attempt's own path, never handed out by name.
A linked hit, and a stored src, share the entry's inode and so its 0444 mode.
Callers only read these archives: anything writable (the allocator seed, the
extracted trees, the private overlay) is produced fresh from them per attempt,
and a tool that copies the mode along (unzstd -o) needs an explicit chmod u+w.
All operations hold one flock; the cache keeps at most INPUT_CACHE_MAX_GIB
(default 8) by evicting the least recently used entries. Private inputs are
never stored here.
"""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import os
import re
import shutil
import sys
import time
from pathlib import Path

SHA = re.compile(r"[0-9a-f]{64}")


def cache_dir() -> Path:
    explicit = os.environ.get("INPUT_CACHE_DIR")
    if explicit:
        return Path(explicit)
    base = os.environ.get("XDG_CACHE_HOME") or str(Path.home() / ".cache")
    return Path(base) / "seforimlibrary" / "inputs"


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def link_or_copy(src: Path, dest: Path) -> str:
    try:
        os.link(src, dest)
        return "linked"
    except OSError:
        shutil.copyfile(src, dest)
        return "copied"


class Cache:
    def __init__(self, root: Path):
        self.root = root
        root.mkdir(parents=True, exist_ok=True)
        self.lock = open(root / ".lock", "a")
        fcntl.flock(self.lock, fcntl.LOCK_EX)

    def entry(self, key: str) -> Path:
        return self.root / f"{key}.blob"

    def lookup(self, key: str, dest: Path) -> bool:
        entry = self.entry(key)
        if not entry.is_file():
            print(f"input cache miss: {key[:12]}")
            return False
        actual = sha256(entry)
        if actual != key:
            print(f"::warning::input cache entry {key[:12]} hashes to {actual[:12]} — evicted, downloading again")
            entry.unlink()
            return False
        os.utime(entry)  # least-recently-used order
        how = link_or_copy(entry, dest)
        print(f"input cache hit: {key[:12]} ({entry.stat().st_size} bytes, verified, {how})")
        return True

    def store(self, key: str, src: Path, cap: int) -> None:
        actual = sha256(src)
        if actual != key:
            raise SystemExit(f"refusing to cache {src.name}: it hashes to {actual}, not {key}")
        entry = self.entry(key)
        if not entry.exists():
            tmp = self.root / f".tmp-{os.getpid()}-{key}"
            tmp.unlink(missing_ok=True)
            how = link_or_copy(src, tmp)
            os.chmod(tmp, 0o444)
            os.replace(tmp, entry)
            print(f"input cache stored: {key[:12]} ({entry.stat().st_size} bytes, {how})")
        self.prune(cap, keep=entry)

    def prune(self, cap: int, keep: Path) -> None:
        for stale in self.root.glob(".tmp-*"):
            if time.time() - stale.stat().st_mtime > 86400:
                stale.unlink(missing_ok=True)
        entries = sorted(self.root.glob("*.blob"), key=lambda p: p.stat().st_mtime, reverse=True)
        total = 0
        for path in entries:
            size = path.stat().st_size
            if path != keep and total + size > cap:
                path.unlink()
                print(f"input cache evicted {path.name[:12]} ({size} bytes) to stay under {cap} bytes")
                continue
            total += size

    def report(self) -> None:
        entries = list(self.root.glob("*.blob"))
        print(f"input cache {self.root}: {len(entries)} entries, {sum(p.stat().st_size for p in entries)} bytes")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="action", required=True)
    p = sub.add_parser("lookup")
    p.add_argument("--sha256", required=True)
    p.add_argument("--dest", required=True, type=Path)
    p = sub.add_parser("store")
    p.add_argument("--sha256", required=True)
    p.add_argument("--src", required=True, type=Path)
    sub.add_parser("report")
    args = parser.parse_args()
    if args.action != "report" and not SHA.fullmatch(args.sha256):
        parser.error("--sha256 must be 64 lowercase hex characters")
    cap = int(float(os.environ.get("INPUT_CACHE_MAX_GIB", "8")) * (1 << 30))
    cache = Cache(cache_dir())
    if args.action == "lookup":
        if args.dest.exists():
            raise SystemExit(f"{args.dest} already exists")
        return 0 if cache.lookup(args.sha256, args.dest) else 3
    if args.action == "store":
        cache.store(args.sha256, args.src, cap)
        return 0
    cache.report()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
