"""Bounded streaming compression/expansion with atomic, SHA-256 checked outputs.

Compressed parts are read once while they feed the decoder. Extracted files
remain in a private staging directory until every compressed digest matches.
Packing writes directly to bounded parts; no whole compressed duplicate exists.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import subprocess
import sys
import tarfile
import tempfile
import threading

from pipeline_state import atomic_json, sha256

BLOCK = 1024 * 1024


def pack(source, output, *, limit=1992294400, threads=2, level=10, zstd="zstd"):
    source, output = Path(source), Path(output)
    if limit <= 0 or threads <= 0 or not 1 <= level <= 19:
        raise ValueError("invalid compression budget")
    output.parent.mkdir(parents=True, exist_ok=True)
    if output.exists() or output.is_symlink() or list(output.parent.glob(output.name + ".part-*")):
        raise ValueError(f"compressed output already exists: {output}")
    work = Path(tempfile.mkdtemp(prefix=output.name + ".partial-", dir=output.parent))
    child = None
    parts, hashes, sizes = [], [], []
    try:
        child = subprocess.Popen([zstd, "-q", f"-T{threads}", f"-{level}", "-c", str(source)], stdout=subprocess.PIPE)
        index = 0
        while True:
            block = child.stdout.read(min(BLOCK, limit))
            if not block:
                break
            path, digest, size = work / str(index), hashlib.sha256(), 0
            with path.open("wb") as stream:
                while block:
                    stream.write(block); digest.update(block); size += len(block)
                    if size == limit:
                        break
                    block = child.stdout.read(min(BLOCK, limit - size))
                stream.flush(); os.fsync(stream.fileno())
            parts.append(path); hashes.append(digest.hexdigest()); sizes.append(size)
            index += 1
        if child.wait() or not parts:
            raise ValueError("compression failed or produced no data")
        files = []
        split = len(parts) > 1 or sizes[0] >= limit
        for index, (path, digest, size) in enumerate(zip(parts, hashes, sizes)):
            final = output.with_name(output.name + f".part-{index:03d}") if split else output
            os.replace(path, final)
            files.append({"name": final.name, "sha256": digest, "size": size})
        return files
    finally:
        if child is not None:
            if child.poll() is None:
                child.kill(); child.wait()
            child.stdout.close()
        shutil.rmtree(work, ignore_errors=True)


def unpack(parts, output, expected, *, manifest=None, archive=False, zstd="zstd"):
    parts, output = [Path(p) for p in parts], Path(output)
    if not parts or len(parts) != len(set(parts)) or len(expected) != 64:
        raise ValueError("invalid compressed source inventory/digest")
    expected_parts = None
    if manifest:
        metadata = json.loads(Path(manifest).read_text())
        expected_parts = metadata["parts"]
        if metadata.get("sha256") != expected or [p.name for p in parts] != [p["name"] for p in expected_parts]:
            raise ValueError("part order or archive digest differs from manifest")
    if output.exists() or output.is_symlink():
        raise ValueError(f"refusing to replace an existing decoded output: {output}")
    output.parent.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix=output.name + ".partial-", dir=output.parent))
    payload = work / "payload"
    if archive:
        payload.mkdir()
    try:
        child = subprocess.Popen([zstd, "-dc", "--long=31", "--memory=2048MB"], stdin=subprocess.PIPE, stdout=subprocess.PIPE)
    except BaseException:
        shutil.rmtree(work, ignore_errors=True)
        raise
    errors = []
    def feed():
        total = hashlib.sha256()
        try:
            for index, path in enumerate(parts):
                digest = hashlib.sha256()
                with path.open("rb") as stream:
                    for block in iter(lambda: stream.read(BLOCK), b""):
                        total.update(block); digest.update(block)
                        child.stdin.write(block)
                if expected_parts and digest.hexdigest() != expected_parts[index]["sha256"]:
                    raise ValueError(f"part digest mismatch: {path.name}")
            if total.hexdigest() != expected:
                raise ValueError("whole compressed archive digest mismatch")
        except BaseException as error:
            errors.append(error)
        finally:
            try:
                child.stdin.close()
            except (BrokenPipeError, OSError) as error:
                if not errors:
                    errors.append(error)
    feeder = threading.Thread(target=feed, daemon=True)
    feeder.start()
    try:
        if archive:
            with tarfile.open(fileobj=child.stdout, mode="r|") as tar:
                seen = set()
                for entry in tar:
                    relative = PurePosixPath(entry.name)
                    # Standard `tar -C directory ... .` starts with this harmless
                    # root directory. It creates nothing outside the private stage.
                    if entry.isdir() and entry.name in (".", "./"):
                        continue
                    if (relative.is_absolute() or ".." in relative.parts or not relative.parts
                            or not (entry.isdir() or entry.isfile()) or relative.parts in seen):
                        raise ValueError(f"unsafe or duplicate archive member: {entry.name}")
                    seen.add(relative.parts)
                    target = payload.joinpath(*relative.parts)
                    if entry.isdir():
                        target.mkdir(parents=True, exist_ok=True)
                    else:
                        target.parent.mkdir(parents=True, exist_ok=True)
                        with tar.extractfile(entry) as source, target.open("xb") as stream:
                            shutil.copyfileobj(source, stream, BLOCK)
                            stream.flush(); os.fsync(stream.fileno())
            # Drain padding and trailing compressed frames to validate their digest.
            for _ in iter(lambda: child.stdout.read(BLOCK), b""):
                pass
        else:
            with payload.open("wb") as stream:
                shutil.copyfileobj(child.stdout, stream, BLOCK)
                stream.flush(); os.fsync(stream.fileno())
        feeder.join()
        code = child.wait()
        if errors:
            raise ValueError(str(errors[0]))
        if code:
            raise ValueError(f"decoder exited {code}")
        if archive:
            directories = sorted((p for p in payload.rglob("*") if p.is_dir()),
                                 key=lambda p: len(p.parts), reverse=True)
            for directory in [*directories, payload]:
                fd = os.open(directory, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
        os.replace(payload, output)
        fd = os.open(output.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        if child.poll() is None:
            child.kill()
        child.stdout.close()
        feeder.join(timeout=5)
        child.wait()
        shutil.rmtree(work, ignore_errors=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    p = sub.add_parser("pack")
    p.add_argument("--source", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--limit", type=int, default=1992294400)
    p.add_argument("--threads", type=int, default=2)
    p.add_argument("--level", type=int, default=10)
    p.add_argument("--receipt", type=Path)
    p.add_argument("--zstd", default="zstd")
    p = sub.add_parser("unpack")
    p.add_argument("--input", type=Path, action="append", required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--sha256", required=True)
    p.add_argument("--manifest", type=Path)
    p.add_argument("--tar", action="store_true")
    p.add_argument("--zstd", default="zstd")
    args = parser.parse_args(argv)
    if args.action == "pack":
        files = pack(args.source, args.out, limit=args.limit, threads=args.threads, level=args.level, zstd=args.zstd)
        if args.receipt:
            atomic_json(args.receipt, {"format": "otzaria-compressed-parts-v1", "files": files})
        print(json.dumps(files))
    else:
        unpack(args.input, args.out, args.sha256, manifest=args.manifest, archive=args.tar, zstd=args.zstd)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, tarfile.TarError) as error:
        print(f"artifact I/O: {error}", file=sys.stderr)
        raise SystemExit(2)
