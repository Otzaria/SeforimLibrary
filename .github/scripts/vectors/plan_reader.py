"""Seekable, disposable index for immutable embedding JSONL plans.

The source plan stays untouched. An index is accepted only for the same file
identity and committed SHA-256; building it hashes every source byte once.
Callers still validate every returned record with vector_shard.check_record.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import tempfile
from collections import OrderedDict
import threading

STRIDE = 64
_MEMORY = OrderedDict()
_MEMORY_LOCK = threading.Lock()
MAX_CACHED_PLANS = 4


def _remember(key, body):
    with _MEMORY_LOCK:
        _MEMORY[key] = body
        _MEMORY.move_to_end(key)
        while len(_MEMORY) > MAX_CACHED_PLANS:
            _MEMORY.popitem(last=False)
    return body


def _signature(path):
    s = path.stat()
    return [s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns]


def _seal(body):
    return hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _valid(body, signature, digest, records):
    if (body.get("version") != 1 or body.get("stride") != STRIDE
            or body.get("source") != signature or body.get("sha256") != digest
            or body.get("records") != records):
        return False
    offsets = body.get("offsets")
    return (isinstance(offsets, list) and len(offsets) == (records + STRIDE - 1) // STRIDE
            and all(type(x) is int and 0 <= x < signature[2] for x in offsets)
            and (not offsets or offsets[0] == 0)
            and all(a < b for a, b in zip(offsets, offsets[1:])))


def load_index(plan_dir, manifest):
    """Return verified sparse offsets, rebuilding an absent/stale/corrupt cache."""
    plan_dir = Path(plan_dir)
    source = plan_dir / "embed.jsonl"
    signature = _signature(source)
    digest, records = manifest["plan_sha256"], manifest["records"]
    memory_key = (str(source.resolve()), tuple(signature), digest, records)
    with _MEMORY_LOCK:
        if memory_key in _MEMORY:
            _MEMORY.move_to_end(memory_key)
            return _MEMORY[memory_key]
    cache_dir = plan_dir.parent / ".embed-reader-cache"
    cache_dir.mkdir(exist_ok=True)
    key = hashlib.sha256(str(source.resolve()).encode()).hexdigest()[:20]
    cache = cache_dir / (key + ".json")
    # Workers normally run serially; the lock also prevents a diagnostic warm-up
    # and the next worker from both scanning a multi-GB plan simultaneously.
    import fcntl
    with open(cache_dir / (key + ".lock"), "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            doc = json.loads(cache.read_text())
            body = doc["body"]
            if _valid(body, signature, digest, records) and doc["seal"] == _seal(body):
                return _remember(memory_key, body)
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            pass
        offsets, position, offset = [], 0, 0
        h = hashlib.sha256()
        with source.open("rb") as f:
            for line in f:
                if position % STRIDE == 0:
                    offsets.append(offset)
                h.update(line)
                offset += len(line)
                position += 1
        if _signature(source) != signature:
            raise ValueError("embedding plan changed while its read index was built")
        if position != records or h.hexdigest() != digest:
            raise ValueError("embedding plan count/SHA-256 differs from its committed manifest")
        body = dict(version=1, stride=STRIDE, source=signature, sha256=digest,
                    records=records, offsets=offsets)
        tmp = None
        try:
            with tempfile.NamedTemporaryFile("w", dir=cache_dir, delete=False) as f:
                tmp = Path(f.name)
                json.dump({"body": body, "seal": _seal(body)}, f, separators=(",", ":"))
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, cache)
        finally:
            if tmp is not None and tmp.exists():
                tmp.unlink()
        return _remember(memory_key, body)


def read_window(plan_dir, manifest, skip, take):
    if take <= 0 or skip >= manifest["records"]:
        return
    index = load_index(plan_dir, manifest)
    source = Path(plan_dir) / "embed.jsonl"
    start = skip // STRIDE * STRIDE
    end = min(skip + take, manifest["records"])
    with source.open("rb") as f:
        f.seek(index["offsets"][skip // STRIDE])
        for position in range(start, end):
            line = f.readline()
            if not line:
                raise ValueError("embedding plan ended inside an indexed window")
            if position >= skip:
                yield position, line
    if _signature(source) != index["source"]:
        raise ValueError("embedding plan changed while reading an indexed window")


def read_positions(plan_dir, manifest, positions):
    wanted = sorted(set(positions))
    if not wanted:
        return []
    if wanted[0] < 0 or wanted[-1] >= manifest["records"]:
        raise ValueError("requested position is outside the committed embedding plan")
    index = load_index(plan_dir, manifest)
    source = Path(plan_dir) / "embed.jsonl"
    out, cursor = [], -1
    with source.open("rb") as f:
        for position in wanted:
            block = position // STRIDE
            start = block * STRIDE
            if cursor < start or cursor > position:
                f.seek(index["offsets"][block])
                cursor = start
            while cursor <= position:
                line = f.readline()
                if not line:
                    raise ValueError("embedding plan ended inside an indexed sample")
                cursor += 1
            out.append((position, line))
    if _signature(source) != index["source"]:
        raise ValueError("embedding plan changed while reading indexed samples")
    return out

