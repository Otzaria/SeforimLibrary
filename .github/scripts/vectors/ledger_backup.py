"""Bounded, content-addressed ledger backups with verified incremental reuse.

The caller holds the pipeline state lock and keeps the selected source files
immutable for the snapshot. File identity is also rechecked before commit.
Manifests list every file and every chunk directly; restore never recursively
loads a predecessor. New rows shift everything after them, so an unchanged chunk is rare:
a changed one is stored as a zstd patch against the last full backup's bytes at that place,
which its manifest entry lists as well (never a patch on a patch). Only published release objects with matching SHA256 are
reused. Retention must preserve the manifest's exact retention_dependencies.
The bounded ancestry counter forces periodic independent full backups.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tempfile

from pipeline_state import atomic_json, sha256
from release_transport import GitHub

FORMAT = "otzaria-ledger-backup-v1"
BLOCK = 1024 * 1024
DEFAULT_CHUNK = 64 * BLOCK
MAX_CHUNK = 512 * BLOCK
MAX_MANIFEST = 64 * BLOCK
MIN_PATCHED = BLOCK
MAX_STRIDE = 4096
PATCH = "zstd-patch"
EMPTY_SHA = hashlib.sha256(b"").hexdigest()


def digest(value):
    if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{64}", value) is None:
        raise ValueError("expected a lowercase SHA256 digest")
    return value


def integer(value, minimum=0, maximum=None):
    if type(value) is not int or value < minimum or (maximum is not None and value > maximum):
        raise ValueError("invalid backup size/count")
    return value


def asset_name(value):
    if (not isinstance(value, str) or len(value) > 240
            or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", value) is None):
        raise ValueError("invalid backup asset name")
    return value


def tag_name(value):
    if (not isinstance(value, str) or len(value) > 200 or ".." in value or "//" in value
            or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]*", value) is None):
        raise ValueError("invalid release tag")
    return value


def repository(value):
    if (not isinstance(value, str)
            or re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", value) is None
            or any(part in (".", "..") for part in value.split("/"))):
        raise ValueError("invalid repository")
    return value


def relative_path(value):
    if (not isinstance(value, str) or not value or "\\" in value
            or any(ord(c) < 32 or ord(c) == 127 for c in value)
            or any(part in ("", ".", "..") for part in value.split("/"))):
        raise ValueError("unsafe ledger path")
    return value


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate manifest key")
        result[key] = value
    return result


def load_manifest(path):
    if path.is_symlink() or not path.is_file() or path.stat().st_size > MAX_MANIFEST:
        raise ValueError("manifest must be a regular file below 64 MiB")
    data = path.read_bytes()
    if len(data) > MAX_MANIFEST:
        raise ValueError("manifest exceeds 64 MiB")
    value = json.loads(data, object_pairs_hook=unique_object)
    validate_manifest(value)
    return value, (len(data), hashlib.sha256(data).hexdigest())


def read_manifest(path):
    return load_manifest(path)[0]


def validate_manifest(value):
    if not isinstance(value, dict) or value.get("format") != FORMAT:
        raise ValueError("unknown ledger backup format")
    repository(value["repository"])
    tag = tag_name(value["tag"])
    name = asset_name(value["name"])
    if len(name) > 96 or value["asset"] != f"{name}.ledger-manifest.json":
        raise ValueError("manifest asset/name mismatch")
    size = integer(value["chunk_size"], 1, MAX_CHUNK)
    depth = integer(value["chain_depth"], 0, 64)
    parent = value.get("parent")
    if depth:
        if not isinstance(parent, dict) or tag_name(parent["tag"]) == tag:
            raise ValueError("incremental backup needs a distinct predecessor")
        asset_name(parent["name"])
        digest(parent["sha256"])
    elif parent is not None:
        raise ValueError("a full backup cannot depend on a predecessor")
    base = value.get("base")
    if base is not None:
        if not depth or tag_name(base["tag"]) == tag:
            raise ValueError("only an incremental backup names its full one")
        asset_name(base["name"])
        digest(base["sha256"])
        integer(base["size"], 1, MAX_MANIFEST)
    directories, files = value["directories"], value["files"]
    if not isinstance(directories, list) or not isinstance(files, list):
        raise ValueError("invalid ledger inventory")
    paths = [relative_path(item) for item in directories]
    if paths != sorted(set(paths)):
        raise ValueError("directories must be unique and ordered")
    directory_set = set(paths)
    exclusions = []
    for field in ("excluded_directories", "excluded_files"):
        selected = value.get(field, [])
        if not isinstance(selected, list) or selected != sorted(set(selected)):
            raise ValueError("exclusions must be unique and ordered")
        exclusions.append([relative_path(item) for item in selected])
    files_seen, objects, dependencies = [], {}, set()
    for row in files:
        path = relative_path(row["path"])
        length = integer(row["size"])
        digest(row["sha256"])
        integer(row["mode"], 0, 0o777)
        files_seen.append(path)
        if not isinstance(row["chunks"], list):
            raise ValueError("invalid chunk list")
        offset = 0
        for chunk in row["chunks"]:
            if integer(chunk["offset"]) != offset:
                raise ValueError("chunks must be contiguous and ordered")
            count = integer(chunk["size"], 1, size)
            if count != min(size, length - offset):
                raise ValueError("chunk sizes disagree with the file")
            digest(chunk["sha256"])
            obj = chunk["object"]
            origin = tag_name(obj["tag"])
            asset_name(obj["name"])
            integer(obj["size"], 1, MAX_CHUNK + BLOCK)
            digest(obj["sha256"])
            if obj["codec"] not in ("zstd", "gzip", PATCH):
                raise ValueError("unsupported backup compression")
            references = chunk.get("reference", [])
            if (obj["codec"] == PATCH) != bool(references) or len(references) > 3:
                raise ValueError("a patch, and only a patch, names the chunks it extends")
            if references:
                integer(chunk["stride"], 0, MAX_STRIDE)
            for item in [chunk, *references]:
                stored = item["object"]
                if item is not chunk:
                    if stored["codec"] not in ("zstd", "gzip") or stored["tag"] == tag:
                        raise ValueError("a patch extends whole chunks of an earlier backup")
                    tag_name(stored["tag"])
                    asset_name(stored["name"])
                    integer(stored["size"], 1, MAX_CHUNK + BLOCK)
                    digest(stored["sha256"])
                    integer(item["size"], 1, size)
                    digest(item["sha256"])
                key = (stored["tag"], stored["name"])
                identity = (stored, item["size"], item["sha256"])
                if key in objects and objects[key] != identity:
                    raise ValueError("one remote object has conflicting content identities")
                objects[key] = identity
                if stored["tag"] != tag:
                    dependencies.add(stored["tag"])
            offset += count
        if offset != length or (length == 0 and row["sha256"] != EMPTY_SHA):
            raise ValueError("file length/digest disagrees with its chunks")
    if files_seen != sorted(set(files_seen)) or directory_set.intersection(files_seen):
        raise ValueError("files must be unique, ordered, and distinct from directories")
    for path in [*paths, *files_seen]:
        if any(path == excluded or path.startswith(excluded + "/") for excluded in exclusions[0]):
            raise ValueError("backup contains an excluded directory")
    if set(files_seen).intersection(exclusions[1]):
        raise ValueError("backup contains an excluded file")
    for path in [*paths, *files_seen]:
        for ancestor in Path(path).parents:
            if str(ancestor) != "." and ancestor.as_posix() not in directory_set:
                raise ValueError("ledger parent directory is absent")
    if value["retention_dependencies"] != sorted(dependencies):
        raise ValueError("retention dependencies do not match the referenced objects")
    if bool(depth) != bool(dependencies):
        raise ValueError("full/incremental marker disagrees with object dependencies")
    if len(dependencies) > depth:
        raise ValueError("object retention span exceeds the declared ancestry bound")
    return objects


class RemoteCatalog:
    """One release listing per tag, one digest verification per unique object."""

    def __init__(self, client):
        self.client, self.releases, self.verified = client, {}, set()

    def ensure(self, tag, name, size, expected):
        key = (tag, name, size, expected)
        if key in self.verified:
            return
        if tag not in self.releases:
            release = self.client.release(tag)
            if release is None or release.get("draft"):
                raise ValueError(f"backup release is missing or still a draft: {tag}")
            assets = release.get("assets", [])
            # A chunked backup can have hundreds of objects. Use the explicitly
            # paginated asset endpoint instead of assuming an embedded listing is
            # complete. https://docs.github.com/en/rest/releases/assets
            if "id" in release and not release.get("_assets_complete"):
                release_id = integer(release["id"], 1)
                assets, page = [], 1
                while True:
                    batch = json.loads(self.client.call([
                        "api", f"repos/{self.client.repo}/releases/{release_id}/assets?per_page=100&page={page}"]))
                    if not isinstance(batch, list):
                        raise ValueError("invalid paginated release asset response")
                    assets.extend(batch)
                    if len(batch) < 100:
                        break
                    page += 1
            if len({asset["name"] for asset in assets}) != len(assets):
                raise ValueError("remote release repeats an asset name")
            self.releases[tag] = {asset["name"]: asset for asset in assets}
        asset = self.releases[tag].get(name)
        if (asset is None or asset.get("size") != size
                or asset.get("state", "uploaded") != "uploaded"
                or self.client.digest(tag, asset) != expected):
            raise ValueError(f"backup object is absent or has a different digest: {tag}/{name}")
        self.verified.add(key)

    def manifest(self, value, identity):
        if value["repository"] != self.client.repo:
            raise ValueError("backup repository does not match the selected repository")
        self.ensure(value["tag"], value["asset"], *identity)

    def objects(self, value):
        for (tag, name), (obj, _, _) in validate_manifest(value).items():
            self.ensure(tag, name, obj["size"], obj["sha256"])


def inventory(source, exclude_dirs=(), exclude_files=()):
    if source.is_symlink() or not source.is_dir():
        raise ValueError("ledger source must be a directory, not a symbolic link")
    directories, files = [], []
    exclude_dirs = {relative_path(item) for item in exclude_dirs}
    exclude_files = {relative_path(item) for item in exclude_files}
    def failed(error):
        raise error
    for root, dirs, names in os.walk(source, followlinks=False, onerror=failed):
        dirs[:] = [name for name in dirs
                   if (Path(root) / name).relative_to(source).as_posix() not in exclude_dirs]
        for name in sorted(dirs):
            path = Path(root) / name
            if path.is_symlink():
                raise ValueError("ledger directories cannot be symbolic links")
            directories.append(relative_path(path.relative_to(source).as_posix()))
        for name in sorted(names):
            path = Path(root) / name
            if path.relative_to(source).as_posix() in exclude_files:
                continue
            if path.is_symlink() or not stat.S_ISREG(path.stat().st_mode):
                raise ValueError("ledger entries must be regular files")
            files.append(relative_path(path.relative_to(source).as_posix()))
    return sorted(directories), sorted(files)


def signature(info):
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def blocks(stream, count):
    while count:
        block = stream.read(min(BLOCK, count))
        if not block:
            raise ValueError("ledger changed or ended while reading a chunk")
        count -= len(block)
        yield block


def compress_chunk(stream, offset, count, output, codec, zstd):
    stream.seek(offset)
    with output.open("wb") as target:
        if codec == "gzip":
            with gzip.GzipFile(filename="", mode="wb", fileobj=target,
                               compresslevel=1, mtime=0) as compressor:
                for block in blocks(stream, count):
                    compressor.write(block)
        else:
            with tempfile.TemporaryFile() as errors:
                process = subprocess.Popen([zstd, "-q", "-T1", "-1", "--check", "-c"],
                                           stdin=subprocess.PIPE, stdout=target, stderr=errors)
                try:
                    for block in blocks(stream, count):
                        process.stdin.write(block)
                    process.stdin.close()
                    if process.wait() != 0:
                        errors.seek(0)
                        raise ValueError("zstd compression failed: " + errors.read(4096).decode(errors="replace"))
                except BaseException:
                    process.kill()
                    process.wait()
                    raise
        target.flush()
        os.fsync(target.fileno())


def record_stride(path):
    """The record size of a ledger file whose records hold their book's number, or 0.

    A new book renumbers every record after it, so a patch would touch them all. XORed with
    the record before it (Lagged), a record keeps its bytes. The bare 16-byte keys need none."""
    size = path.stat().st_size
    with path.open("rb") as stream:
        head = stream.read(16)
    count = int.from_bytes(head[8:16], "little")
    if head[:3] != b"OXV" or not count or (size - 16) % count:
        return 0
    stride = (size - 16) // count
    return stride if 16 < stride <= MAX_STRIDE else 0


class Lagged:
    """Bytes XORed with those one record earlier; `undo` restores them. Blocks may have any size."""

    def __init__(self, stride, target=None):
        self.stride, self.target, self.carry = stride, target, bytes(stride)

    def write(self, block):
        before = self.carry + block
        self.carry = before[-self.stride:]
        self.target.write((int.from_bytes(block, "little") ^ int.from_bytes(before[:len(block)], "little"))
                          .to_bytes(len(block), "little"))

    def undo(self, block):
        value = int.from_bytes(block, "little") ^ int.from_bytes(self.carry[:len(block)], "little")
        shift, bits = 8 * self.stride, 8 * len(block)
        while shift < bits:   # a running XOR over the records, doubling its reach
            value = (value ^ (value << shift)) & ((1 << bits) - 1)
            shift *= 2
        block = value.to_bytes(len(block), "little")
        self.carry = (self.carry + block)[-self.stride:]
        return block


def file_kind(path):
    """The ledger's files carry its version: ledger-v44.keys follows ledger-v43.keys."""
    return re.sub(r"-v\d+(?=\.)", "", path)


class FullBackup:
    """The last full backup's chunks, as references of patches; fetched one place at a time."""

    def __init__(self, catalog, previous, previous_identity, chunk_size, work, zstd):
        self.catalog, self.work, self.zstd = catalog, work, zstd
        self.base = previous.get("base")
        if self.base is None:
            if previous["chain_depth"]:
                raise ValueError("the predecessor names no full backup")
            manifest = previous
            self.base = {"tag": previous["tag"], "name": previous["asset"],
                         "size": previous_identity[0], "sha256": previous_identity[1]}
        else:
            manifest, _ = load_manifest(download_object(catalog, self.base, work))
            if manifest["chain_depth"]:
                raise ValueError("the predecessor's full backup is an incremental one")
        if manifest["chunk_size"] != chunk_size:
            raise ValueError("the full backup has another chunk size")
        kinds = [file_kind(row["path"]) for row in manifest["files"]]
        self.files = {kind: row for kind, row in zip(kinds, manifest["files"]) if kinds.count(kind) == 1}

    def around(self, path, offset, count, size):
        """The chunks where these bytes were: proportionally placed, as rows were added throughout."""
        row = self.files.get(file_kind(path))
        if row is None or not row["size"]:
            return []
        middle = (2 * offset + count) * row["size"] // (2 * size)
        at = next(i for i, chunk in enumerate(row["chunks"]) if middle < chunk["offset"] + chunk["size"])
        return [{key: chunk[key] for key in ("object", "size", "sha256")}
                for chunk in row["chunks"][max(0, at - 1):at + 2]]

    def file(self, references, stride):
        path = self.work / "reference"
        write_reference(self.catalog, references, stride, self.work, path, self.zstd)
        needed = {item["object"]["sha256"] for item in references}
        for held in self.work.iterdir():   # the next place shares at most these chunks
            if held.name not in needed and held != path:
                held.unlink()
        return path


def write_reference(catalog, references, stride, cache, path, zstd):
    """The bytes a patch extends: its reference chunks, one after the other."""
    with path.open("wb") as stream:
        target = Lagged(stride, stream) if stride else stream
        for item in references:
            restore_chunk(download_object(catalog, item["object"], cache), item, target, hashlib.sha256(), zstd)


def patch_chunk(stream, offset, count, stride, output, reference, zstd):
    stream.seek(offset)
    current = reference.with_name("current")
    with current.open("wb") as plain:
        target = Lagged(stride, plain) if stride else plain
        for block in blocks(stream, count):
            target.write(block)
    done = subprocess.run([zstd, "-q", "-f", "-T2", "-9", "--long=30", "--check", f"--patch-from={reference}",
                           str(current), "-o", str(output)], capture_output=True)
    current.unlink()
    if done.returncode:
        raise ValueError("zstd patch failed: " + done.stderr[-4096:].decode(errors="replace"))
    with output.open("rb") as written:
        os.fsync(written.fileno())


def create(source, out, client, tag, name="ledger", previous_manifest=None,
           chunk_size=DEFAULT_CHUNK, max_chain_depth=4, codec="zstd", zstd="zstd",
           exclude_dirs=(), exclude_files=()):
    source, out = Path(source).absolute(), Path(out).absolute()
    repository(client.repo)
    tag_name(tag)
    asset_name(name)
    integer(chunk_size, 1, MAX_CHUNK)
    integer(max_chain_depth, 0, 64)
    if len(name) > 96 or codec not in ("zstd", "gzip"):
        raise ValueError("invalid backup name/codec")
    source_real, out_real = source.resolve(), out.resolve()
    if source_real == out_real or source_real in out_real.parents or out_real in source_real.parents:
        raise ValueError("backup source and output must be separate directories")
    exclude_dirs = sorted({relative_path(item) for item in exclude_dirs})
    exclude_files = sorted({relative_path(item) for item in exclude_files})
    directories, paths = inventory(source, exclude_dirs, exclude_files)
    out.mkdir(parents=True, exist_ok=True)
    if out.is_symlink():
        raise ValueError("backup output cannot be a symbolic link")
    catalog, previous, fallback, previous_identity = RemoteCatalog(client), None, None, None
    if previous_manifest is not None:
        try:
            path = Path(previous_manifest)
            previous, previous_identity = load_manifest(path)
            if previous["name"] != name or previous["tag"] == tag:
                raise ValueError("predecessor has another name or the current release tag")
            if previous["chain_depth"] >= max_chain_depth:
                raise ValueError("periodic full backup: ancestry limit reached")
            catalog.manifest(previous, previous_identity)
            catalog.objects(previous)
        except (ValueError, OSError, RuntimeError, KeyError, TypeError) as error:
            fallback, previous = str(error), None
    reusable = {}
    if previous is not None:
        for row in previous["files"]:
            for chunk in row["chunks"]:
                obj = chunk["object"]
                if obj["codec"] == codec:
                    reusable[(chunk["sha256"], chunk["size"])] = obj
    local, reused, patches, rows, source_signatures = {}, {}, {}, [], {}
    scratch = tempfile.TemporaryDirectory(prefix="references-", dir=out)
    full_backup = base = None
    if previous is not None and codec == "zstd":
        try:
            full_backup = FullBackup(catalog, previous, previous_identity, chunk_size, Path(scratch.name), zstd)
            base = full_backup.base
        except (ValueError, OSError, RuntimeError, KeyError, TypeError) as error:
            fallback = f"no patches: {error}"
    for relative in paths:
        path, chunks, full = source / relative, [], hashlib.sha256()
        file_stride = record_stride(path)
        with path.open("rb") as stream:
            before = os.fstat(stream.fileno())
            source_signatures[relative] = signature(before)
            offset = 0
            while offset < before.st_size:
                count = min(chunk_size, before.st_size - offset)
                raw = hashlib.sha256()
                stream.seek(offset)
                for block in blocks(stream, count):
                    raw.update(block)
                    full.update(block)
                key, references, stride = (raw.hexdigest(), count), [], file_stride
                if key in reusable:
                    obj = reusable[key]
                    reused[(obj["tag"], obj["name"])] = obj
                elif key in local:
                    obj = local[key]
                    references, stride = patches.get(key, ([], 0))
                else:
                    suffix = "zst" if codec == "zstd" else "gz"
                    destination = out / f"{name}-{key[0]}.chunk.{suffix}"
                    fd, temporary = tempfile.mkstemp(prefix="chunk-", suffix=".partial", dir=out)
                    os.close(fd)
                    try:
                        if full_backup is not None and count >= MIN_PATCHED:
                            try:
                                references = full_backup.around(relative, offset, count, before.st_size)
                                if references:
                                    patch_chunk(stream, offset, count, stride, Path(temporary),
                                                full_backup.file(references, stride), zstd)
                                    if os.path.getsize(temporary) > count // 2:
                                        references = []   # too little in common to depend on another backup
                            except (ValueError, OSError, RuntimeError) as error:
                                full_backup, references, fallback = None, [], f"no further patches: {error}"
                        if references:
                            patches[key] = references, stride
                            destination = out / f"{name}-{key[0]}.patch.zst"
                        else:
                            compress_chunk(stream, offset, count, Path(temporary), codec, zstd)
                        obj = {"tag": tag, "name": destination.name, "codec": PATCH if references else codec,
                               "size": os.path.getsize(temporary), "sha256": sha256(Path(temporary))}
                        os.replace(temporary, destination)
                    finally:
                        if os.path.exists(temporary):
                            os.unlink(temporary)
                    local[key] = obj
                chunks.append({"offset": offset, "size": count, "sha256": key[0], "object": obj,
                               **({"reference": references, "stride": stride} if references else {})})
                offset += count
            if signature(before) != signature(os.fstat(stream.fileno())) or signature(before) != signature(path.stat()):
                raise ValueError(f"ledger file changed while backing it up: {relative}")
        rows.append({"path": relative, "size": before.st_size, "sha256": full.hexdigest(),
                     "mode": stat.S_IMODE(before.st_mode) & 0o777, "chunks": chunks})
    scratch.cleanup()
    if inventory(source, exclude_dirs, exclude_files) != (directories, paths):
        raise ValueError("ledger inventory changed while backing it up")
    for relative, expected in source_signatures.items():
        path = source / relative
        if path.is_symlink() or signature(path.stat()) != expected:
            raise ValueError(f"ledger file changed before snapshot commit: {relative}")
    dependencies = sorted({obj["tag"] for obj in reused.values()}
                          | {item["object"]["tag"] for references, _ in patches.values() for item in references})
    manifest = {"format": FORMAT, "repository": client.repo, "tag": tag, "name": name,
                "asset": f"{name}.ledger-manifest.json", "chunk_size": chunk_size,
                "chain_depth": previous["chain_depth"] + 1 if dependencies else 0,
                "parent": {"tag": previous["tag"], "name": previous["asset"],
                           "sha256": previous_identity[1]} if dependencies else None,
                "retention_dependencies": dependencies, "directories": directories, "files": rows,
                "excluded_directories": exclude_dirs, "excluded_files": exclude_files}
    if base is not None and base["tag"] in dependencies:
        manifest["base"] = base   # the next backup's patches extend it too
    validate_manifest(manifest)
    manifest_path = out / manifest["asset"]
    atomic_json(manifest_path, manifest)
    return {"format": FORMAT, "manifest": str(manifest_path),
            "new_assets": sorted(str(out / obj["name"]) for obj in local.values()),
            "new_bytes": sum(obj["size"] for obj in local.values()),
            "reused_bytes": sum(obj["size"] for obj in reused.values()),
            "source_bytes": sum(row["size"] for row in rows),
            "patched_chunks": len(patches),
            "retention_dependencies": dependencies, "chain_depth": manifest["chain_depth"],
            "full": not dependencies, "fallback_reason": fallback}


def download_object(catalog, obj, cache):
    catalog.ensure(obj["tag"], obj["name"], obj["size"], obj["sha256"])
    path = cache / obj["sha256"]
    if path.exists():
        if path.is_symlink() or not path.is_file():
            raise ValueError("backup cache entry is not a regular file")
        if path.stat().st_size == obj["size"] and sha256(path) == obj["sha256"]:
            return path
        path.unlink()
    fd, partial = tempfile.mkstemp(prefix="download-", suffix=".partial", dir=cache)
    os.close(fd)
    os.unlink(partial)  # gh requires an absent output file.
    try:
        catalog.client.download(obj["tag"], {"name": obj["name"], "size": obj["size"],
                                            "digest": "sha256:" + obj["sha256"]}, Path(partial))
        temporary = Path(partial)
        if temporary.stat().st_size != obj["size"] or sha256(temporary) != obj["sha256"]:
            raise ValueError("downloaded backup object fails its declared digest")
        os.replace(temporary, path)
        return path
    finally:
        if os.path.exists(partial):
            os.unlink(partial)


def restore_chunk(path, chunk, target, full, zstd, reference=None):
    """Stream at most the declared raw bytes; compressed bombs cannot grow output."""
    obj, raw, count = chunk["object"], hashlib.sha256(), 0
    process = None
    lagged = Lagged(chunk["stride"]) if reference is not None and chunk["stride"] else None
    errors = tempfile.TemporaryFile()
    source = None
    try:
        if obj["codec"] == "gzip":
            stream = gzip.open(path, "rb")
        else:
            source = path.open("rb")
            options = ["--memory=128MB"] if reference is None else [
                "--memory=1024MB", "--long=30", f"--patch-from={reference}"]
            process = subprocess.Popen([zstd, "-q", "-d", *options, "-c"],
                                       stdin=source, stdout=subprocess.PIPE, stderr=errors)
            stream = process.stdout
        with stream:
            while True:
                block = stream.read(min(BLOCK, chunk["size"] - count + 1))
                if not block:
                    break
                count += len(block)
                if count > chunk["size"]:
                    raise ValueError("decompressed backup chunk exceeds its declared size")
                if lagged is not None:
                    block = lagged.undo(block)
                raw.update(block)
                full.update(block)
                target.write(block)
        if process is not None and process.wait() != 0:
            errors.seek(0)
            raise ValueError("zstd restore failed: " + errors.read(4096).decode(errors="replace"))
        if count != chunk["size"] or raw.hexdigest() != chunk["sha256"]:
            raise ValueError("decompressed backup chunk fails its declared digest/size")
    finally:
        if process is not None and process.poll() is None:
            process.kill()
            process.wait()
        if source is not None:
            source.close()
        errors.close()


def restore(manifest_path, client, out, cache=None, zstd="zstd"):
    manifest_path, out = Path(manifest_path), Path(out).absolute()
    value, identity = load_manifest(manifest_path)
    catalog = RemoteCatalog(client)
    catalog.manifest(value, identity)
    catalog.objects(value)
    if out.exists() or out.is_symlink():
        raise ValueError("restore target must be absent; existing state is preserved")
    out.parent.mkdir(parents=True, exist_ok=True)
    if any(path.is_symlink() for path in [out.parent, *out.parent.parents]):
        raise ValueError("restore destination ancestors cannot be symbolic links")
    temporary_cache = tempfile.TemporaryDirectory(prefix="ledger-chunks-") if cache is None else None
    cache = Path(temporary_cache.name if temporary_cache else cache)
    cache.mkdir(parents=True, exist_ok=True)
    if cache.is_symlink():
        raise ValueError("backup cache cannot be a symbolic link")
    stage = Path(tempfile.mkdtemp(prefix=out.name + ".restore-", dir=out.parent))
    try:
        for directory in value["directories"]:
            (stage / directory).mkdir()
        for row in value["files"]:
            path, full = stage / row["path"], hashlib.sha256()
            with path.open("xb") as target:
                for chunk in row["chunks"]:
                    compressed = download_object(catalog, chunk["object"], cache)
                    reference = None
                    if "reference" in chunk:
                        reference = cache / "reference"
                        write_reference(catalog, chunk["reference"], chunk["stride"], cache, reference, zstd)
                    restore_chunk(compressed, chunk, target, full, zstd, reference)
                    if reference is not None:
                        reference.unlink()
                target.flush()
                os.fsync(target.fileno())
            if path.stat().st_size != row["size"] or full.hexdigest() != row["sha256"]:
                raise ValueError("restored ledger file fails its declared digest/size")
            path.chmod(row["mode"])
        # Persist the complete verified tree before exposing its root name.
        for directory in [*(stage / name for name in reversed(value["directories"])), stage]:
            descriptor = os.open(directory, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
        os.rename(stage, out)
        directory = os.open(out.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if stage.exists():
            shutil.rmtree(stage)
        if temporary_cache is not None:
            temporary_cache.cleanup()
    return {"format": FORMAT, "restored": str(out), "files": len(value["files"]),
            "bytes": sum(row["size"] for row in value["files"]),
            "retention_dependencies": value["retention_dependencies"]}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    for action in ("create", "restore"):
        part = actions.add_parser(action)
        part.add_argument("--repository", required=True)
        part.add_argument("--out", required=True, type=Path)
        part.add_argument("--result", type=Path)
        part.add_argument("--gh", default="gh")
        part.add_argument("--zstd", default="zstd")
        if action == "create":
            part.add_argument("--source", required=True, type=Path)
            part.add_argument("--tag", required=True)
            part.add_argument("--name", "--prefix", default="ledger")
            part.add_argument("--previous-manifest", type=Path)
            part.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK)
            part.add_argument("--max-chain-depth", type=int, default=4)
            part.add_argument("--codec", choices=("zstd", "gzip"), default="zstd")
            part.add_argument("--exclude-dir", action="append", default=[])
            part.add_argument("--exclude-file", action="append", default=[])
        else:
            part.add_argument("--manifest", required=True, type=Path)
            part.add_argument("--cache", type=Path)
    args = parser.parse_args(argv)
    client = GitHub(repository(args.repository), executable=args.gh)
    if args.action == "create":
        result = create(args.source, args.out, client, args.tag, args.name,
                        args.previous_manifest, args.chunk_size, args.max_chain_depth,
                        args.codec, args.zstd, args.exclude_dir, args.exclude_file)
    else:
        result = restore(args.manifest, client, args.out, args.cache, args.zstd)
    if args.result:
        atomic_json(args.result, result)
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError, RuntimeError, KeyError, TypeError) as error:
        print(f"ledger backup: {error}", file=sys.stderr)
        raise SystemExit(2)
