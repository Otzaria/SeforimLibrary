"""Publish a base by uploading only what changed since the previous published base.

Consecutive bases share almost all their content (v43 to v44: 29 MB and 109 MB of about
1.9 GB), and the build machine's uplink moves 1-2 MB/s. The machine uploads a delta to a
draft of its own; a GitHub-hosted runner reads the previous base from its release, rebuilds
the segment, compresses it with the same zstd release and uploads the result to the base's
draft. Both the segment and every compressed asset must have the SHA-256 the machine stated,
so what is published is byte for byte what the machine would have uploaded.

It is an optimization only: whatever goes wrong, the machine uploads the assets itself.
"""
from __future__ import annotations

import argparse
import contextlib
import copy
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time

import artifact_io
import capacity
from pipeline_state import append_event, sha256
import release_transport as transport

FORMAT = "otzaria-vector-cloud-assembly-v1"
MARKER = "<!-- otzaria-vector-cloud-assembly -->"
WORKFLOW = "assemble-vector-base.yml"
DELTA_NAME = "base.delta"
BLOCK = 1024 * 1024
WINDOW = 256 * BLOCK          # zstd --patch-from takes no input above 2 GB, and its memory follows the window
MAX_HEADER = 4 * BLOCK
MIN_SAVED = 256 * BLOCK       # below this the dispatch costs more than the upload
WAIT_S = 720                  # queue, assembly and upload; about 3 minutes when a runner is free
CANCEL_S = 120


def zstd_version(zstd):
    text = subprocess.run([zstd, "--version"], capture_output=True, text=True, check=True).stdout
    found = re.search(r"\bv(\d+\.\d+\.\d+)\b", text)
    if found is None:
        raise ValueError("zstd states no version")
    return found.group(1)


class Reference:
    """Windows of the previous segment, read forward once from a stream and hashed on the way."""

    def __init__(self, stream, size):
        self.stream, self.size = stream, size
        self.start, self.data, self.digest = 0, bytearray(), hashlib.sha256()

    def _read(self, count):
        while count:
            block = self.stream.read(min(BLOCK, count))
            if not block:
                raise ValueError("the previous segment ended early")
            self.digest.update(block)
            self.data += block
            count -= len(block)

    def write(self, start, count, path):
        end = min(start + count, self.size)
        self._read(max(0, end - self.start - len(self.data)))
        del self.data[:start - self.start]
        self.start = start
        path.write_bytes(memoryview(self.data)[:end - start])

    def finish(self, expected):
        self.data = bytearray()
        while block := self.stream.read(BLOCK):
            self.digest.update(block)
        if self.digest.hexdigest() != expected:
            raise ValueError("the previous segment has another digest")


def reference_start(index, window, old_size, new_size):
    """Where window `index` of the new segment lies in the old one, half a window earlier."""
    return min(max(0, index * window * old_size // new_size - window // 2), old_size)


def make_delta(old, old_info, new, output, *, zstd, window=WINDOW, threads=2, limit=None):
    """Append to `output` one zstd patch per window of `new`; returns their sizes."""
    new_size, sizes = new.stat().st_size, []
    reference = Reference(old, old_info["size"])
    with tempfile.TemporaryDirectory(prefix="cloud-delta-", dir=output.parent) as work, \
            new.open("rb") as source, output.open("wb") as target:
        ref, current, patch = (Path(work) / name for name in ("ref", "current", "patch"))
        for index in range((new_size + window - 1) // window):
            reference.write(reference_start(index, window, old_info["size"], new_size), 2 * window, ref)
            current.write_bytes(source.read(window))
            subprocess.run([zstd, "-q", "-f", f"-T{threads}", "-9", "--long=31", f"--patch-from={ref}",
                            str(current), "-o", str(patch)], check=True)
            sizes.append(patch.stat().st_size)
            if limit is not None and sum(sizes) > limit:
                raise ValueError(f"the delta passes {limit} bytes; the bases have too little in common")
            with patch.open("rb") as stream:
                shutil.copyfileobj(stream, target, BLOCK)
        reference.finish(old_info["sha256"])
    return sizes


def apply_delta(old, old_info, stream, sizes, new_info, output, *, zstd, window):
    reference, digest = Reference(old, old_info["size"]), hashlib.sha256()
    with tempfile.TemporaryDirectory(prefix="cloud-apply-", dir=output.parent) as work, output.open("wb") as target:
        ref, patch, current = (Path(work) / name for name in ("ref", "patch", "current"))
        for index, size in enumerate(sizes):
            reference.write(reference_start(index, window, old_info["size"], new_info["size"]), 2 * window, ref)
            patch.write_bytes(stream.read(size))
            subprocess.run([zstd, "-q", "-d", "-f", "--long=31", "--memory=2048MB", f"--patch-from={ref}",
                            str(patch), "-o", str(current)], check=True)
            with current.open("rb") as rebuilt:
                while block := rebuilt.read(BLOCK):
                    digest.update(block)
                    target.write(block)
    if output.stat().st_size != new_info["size"] or digest.hexdigest() != new_info["sha256"]:
        raise ValueError("the rebuilt segment has another digest")


@contextlib.contextmanager
def published_segment(client, previous, zstd):
    """The previous segment as a stream, from its release; no copy of it is written to disk.

    Reference.finish or the rebuilt segment's digest verifies the bytes."""
    decoder = subprocess.Popen([zstd, "-q", "-dc", "--long=31", "--memory=2048MB"],
                               stdin=subprocess.PIPE, stdout=subprocess.PIPE)
    child = None
    stopped = threading.Event()

    def feed():
        nonlocal child
        with contextlib.suppress(OSError):
            for name in previous["files"]:
                if stopped.is_set():
                    break
                child = subprocess.Popen([client.executable, "release", "download", previous["tag"], "--repo", client.repo,
                                          "--pattern", name, "--output", "-"], stdout=subprocess.PIPE)
                shutil.copyfileobj(child.stdout, decoder.stdin, BLOCK)
                child.stdout.close()
                if child.wait():
                    break   # the stream ends early, and its reader refuses it
        with contextlib.suppress(OSError):
            decoder.stdin.close()

    feeder = threading.Thread(target=feed, daemon=True)
    feeder.start()
    try:
        yield decoder.stdout
    finally:
        stopped.set()
        decoder.kill()
        if child is not None and child.poll() is None:
            child.kill()
        feeder.join(30)
        decoder.stdout.close()
        decoder.wait()


def previous_base(client, state, work, tag):
    """The published base `state` (a ledger's published.json) names, held to the digests published with it."""
    value = json.loads(Path(state).read_bytes())
    previous, name = value["published"], transport.safe_name(value["manifest"])
    if previous == tag:
        raise ValueError("the ledger is already this release's")
    path = work / "previous.manifest.json"
    client.call(["release", "download", previous, "--repo", client.repo, "--pattern", name, "--output", str(path)])
    if sha256(path) != value["manifest_sha256"]:
        raise ValueError(f"{name} of {previous} has another digest")
    manifest = json.loads(path.read_bytes())
    segment = manifest["segment"]
    if not transport.valid_sha(segment["sha256"]) or type(segment["size"]) is not int or segment["size"] <= 0:
        raise ValueError("the previous base states no segment")
    files = [transport.safe_name(row["file"]) for row in manifest["files"]]
    if not files or any(re.search(r"\.oxv\.zst(\.part-\d{3})?$", name) is None for name in files):
        raise ValueError("the previous base is not published as a segment")
    return {"tag": previous, "files": files, "size": segment["size"], "sha256": segment["sha256"]}


def discard_transfer(client, tag, marker=MARKER):
    info = client.release(tag)
    if info is None:
        return
    if info.get("draft") is not True or marker not in (info.get("body") or ""):
        raise ValueError(f"{tag} is not a transfer draft of this publisher")
    client.call(["api", "--method", "DELETE", f"repos/{client.repo}/releases/{info['id']}"])


def dispatcher(client, variable="VECTORS_DISPATCH_TOKEN"):
    """The client that starts and stops the run: the job's own token, which may in this repository."""
    token = os.environ.get(variable)
    if not token:
        return client
    result = copy.copy(client)
    result.env = {**os.environ, "GH_TOKEN": token}
    return result


def find_run(client, nonce, workflow=WORKFLOW):
    runs = json.loads(client.call(["run", "list", "--repo", client.repo, "--workflow", workflow,
                                   "--event", "workflow_dispatch", "--limit", "20",
                                   "--json", "databaseId,displayTitle,status,conclusion"]))
    return next((run for run in runs if nonce in run["displayTitle"]), None)


def wait_for_run(client, nonce, *, workflow=WORKFLOW, wait_s=WAIT_S, clock=time.monotonic, sleep=time.sleep):
    """Whether the assembly succeeded. When it did not, it no longer runs, as far as GitHub tells."""
    deadline, run = clock() + wait_s, None
    try:
        while clock() < deadline:
            run = find_run(client, nonce, workflow) or run
            if run is not None and run["status"] == "completed":
                print(f"cloud assembly: run {run['databaseId']} ended: {run['conclusion']}", file=sys.stderr)
                return run["conclusion"] == "success"
            sleep(10)
        print(f"cloud assembly: no result after {wait_s} s", file=sys.stderr)
    finally:
        # Also on an error: its upload must not run beside the machine's own.
        if run is not None and run["status"] != "completed":
            with contextlib.suppress(RuntimeError):
                client.call(["run", "cancel", str(run["databaseId"]), "--repo", client.repo], retry=False)
            deadline = clock() + CANCEL_S
            while clock() < deadline and (find_run(client, nonce, workflow) or run)["status"] != "completed":
                sleep(5)
    return False


def offload(client, tag, info, marker, target, expected, *, state, segment, local=None,
            zstd="zstd", threads=2, level=10, metrics=None, window=WINDOW, min_saved=MIN_SAVED):
    """Have the cloud put the base's data assets in its draft `info`; True when it did."""
    data = [{"name": name, **row} for name, row in sorted(expected.items())
            if re.search(r"\.oxv\.zst(\.part-\d{3})?$", name)]
    total = sum(row["size"] for row in data)
    present = transport.asset_map(info)
    if not info.get("draft") or total < min_saved or any(row["name"] in present for row in data):
        return False
    started, segment, transfer = time.monotonic(), Path(segment), f"vectors-transfer-{tag}"
    limit = total // 2
    checks = capacity.check(segment.parent, 4 * window + limit, capacity_reserve(),
                            capacity.host_volume(os.environ.get("VECTORS_HOST_FREE_PATH")))
    if not all(row["passed"] for row in checks):
        raise ValueError("no room for the delta's working files")
    discard_transfer(client, transfer)   # what an interrupted run left
    try:
        with tempfile.TemporaryDirectory(prefix="cloud-assembly-", dir=segment.parent) as work:
            work = Path(work)
            previous = previous_base(client, state, work, tag)
            delta = work / DELTA_NAME
            local = Path(local) if local is not None else None
            if local is not None and local.is_file() and local.stat().st_size == previous["size"]:
                source = local.open("rb")
            else:
                source = published_segment(client, previous, zstd)
            with source as old:
                sizes = make_delta(old, previous, segment, delta, zstd=zstd, window=window, threads=threads, limit=limit)
            first = data[0]["name"]
            header = {"format": FORMAT, "repository": client.repo, "tag": tag, "release_id": info["id"],
                      "target": target, "marker": marker, "assets": expected, "data": data,
                      "output": re.sub(r"\.part-\d{3}$", "", first),
                      "previous": previous, "window": window, "deltas": sizes,
                      "segment": {"size": segment.stat().st_size, "sha256": sha256(segment)},
                      "zstd": zstd_version(zstd), "threads": threads, "level": level,
                      "part_limit": data[0]["size"] if len(data) > 1 else artifact_limit(first, data[0]["size"])}
            encoded = json.dumps(header, sort_keys=True).encode()
            with delta.open("ab") as stream:   # the header last: the patches are written as they are made
                stream.write(encoded + len(encoded).to_bytes(8, "big"))
            size, made = delta.stat().st_size, time.monotonic()
            print(f"cloud assembly: a delta of {size} bytes from {previous['tag']} in place of {total}", file=sys.stderr)
            notes = work / "notes.md"
            notes.write_text(f"Working files of the publication of {tag}. Deleted when it ends.\n", encoding="utf-8")
            transport.create_release(client, transfer, f"Transfer of {tag}", target, notes, True, MARKER, draft=True)
            client.call(["release", "upload", transfer, str(delta), "--repo", client.repo, "--clobber"],
                        timeout=client.transfer_timeout(size))
        sent, nonce = time.monotonic(), os.urandom(8).hex()
        actions = dispatcher(client)
        actions.call(["workflow", "run", WORKFLOW, "--repo", client.repo,
                     "--ref", os.environ.get("GITHUB_REF_NAME") or "otzaria",
                     "-f", f"transfer={transfer}", "-f", f"nonce={nonce}"], retry=False)
        assembled = wait_for_run(actions, nonce)
    finally:
        discard_transfer(client, transfer)
    if metrics:
        append_event(metrics, {"phase": "cloud-assembly", "asset": first, "bytes": size, "replaced_bytes": total,
                               "delta_s": made - started, "upload_s": sent - made,
                               "wall_s": time.monotonic() - started, "assembled": assembled})
    return assembled


def artifact_limit(name, size):
    """A part limit artifact_io.pack gives the same single file under."""
    return size if ".part-" in name else size + 1


def capacity_reserve():
    return int(float(os.environ.get("VECTORS_CAPACITY_RESERVE_GIB") or 2) * 1024 ** 3)


def read_header(path, expected_format=FORMAT):
    size = path.stat().st_size
    with path.open("rb") as stream:
        stream.seek(size - 8)
        length = int.from_bytes(stream.read(8), "big")
        if not 0 < length <= min(MAX_HEADER, size - 8):
            raise ValueError("the transfer has no header")
        stream.seek(size - 8 - length)
        header = json.loads(stream.read(length))
    if header.get("format") != expected_format or sum(header["deltas"]) + length + 8 != size:
        raise ValueError("the transfer is incomplete or of another format")
    return header


def assemble(client, transfer, work, *, zstd="zstd"):
    """On the GitHub-hosted runner: rebuild the base's data assets and upload them to its draft."""
    delta = work / DELTA_NAME
    client.call(["release", "download", transfer, "--repo", client.repo, "--pattern", DELTA_NAME, "--output", str(delta)])
    header = read_header(delta)
    if header["repository"] != client.repo or transfer != f"vectors-transfer-{header['tag']}":
        raise ValueError("the transfer belongs to another release")
    if zstd_version(zstd) != header["zstd"]:
        raise ValueError(f"zstd {zstd_version(zstd)} here, and {header['zstd']} on the build machine: the bytes would differ")
    segment = work / "segment.oxv"
    with published_segment(client, header["previous"], zstd) as old, delta.open("rb") as stream:
        apply_delta(old, header["previous"], stream, header["deltas"], header["segment"], segment,
                    zstd=zstd, window=header["window"])
    output = work / "assets" / transport.safe_name(header["output"])
    packed = artifact_io.pack(segment, output, limit=header["part_limit"], threads=header["threads"],
                              level=header["level"], zstd=zstd)
    if packed != header["data"]:
        raise ValueError("the compressed assets differ from the build machine's")
    info = client.release(header["tag"])
    if (info is None or info.get("draft") is not True or info.get("id") != header["release_id"]
            or info.get("target_commitish") != header["target"] or header["marker"] not in (info.get("body") or "")):
        raise ValueError("the draft of this publication is gone or changed")
    transport.upload_files(client, header["tag"], info, [output.parent / row["name"] for row in packed],
                           header["assets"], allow_append=False, metrics=None)
    print(f"assembled {', '.join(row['name'] for row in packed)} for {header['tag']}")


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--repo", required=True)
    p.add_argument("--gh", default="gh")
    p.add_argument("--zstd", default="zstd")
    p.add_argument("--transfer", required=True)
    p.add_argument("--work", type=Path, required=True)
    a = p.parse_args(argv)
    a.work.mkdir(parents=True, exist_ok=True)
    assemble(transport.GitHub(a.repo, a.gh), a.transfer, a.work, zstd=a.zstd)


if __name__ == "__main__":
    main()
