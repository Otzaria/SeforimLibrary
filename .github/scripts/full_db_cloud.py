#!/usr/bin/env python3
"""Publish the full DB by uploading only what changed since the previous release's.

Consecutive DBs share almost everything (v43 to v44: 212 MB of 2.2 GB), and the build
machine's uplink moves 1-2 MB/s. While full_db_early.sh compresses the DB here, `send` puts a
delta against the previous DB in a draft of its own and starts assemble-full-db.yml. There
`assemble` rebuilds the DB, compresses it with the same zstd release and waits for the digests
of the archive this machine staged. Only an archive with exactly those bytes is uploaded.

It is an optimization only: whatever goes wrong, the machine uploads the archive itself.
"""
from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parent / "vectors"))
import cloud_assembly as cloud
from pipeline_state import sha256
import release_transport as transport

FORMAT = "otzaria-full-db-cloud-assembly-v1"
MARKER = "<!-- otzaria-full-db-cloud-assembly -->"
WORKFLOW = "assemble-full-db.yml"
EXPECTED_NAME = "expected.json"
LEVEL = 19                    # full_db_early.sh's; its -T count does not change the bytes
ARCHIVE = r"(seforim|seforim-schema([1-9]\d*))\.db\.zst"
STAGED_WAIT_S = 45 * 60       # the runner, for the machine's own compression
RUN_WAIT_S = 20 * 60          # the machine, for the rest of the run once both have compressed
BLOCK = cloud.BLOCK


def transfer_tag(tag):
    return f"full-db-transfer-{tag}"


def published_archive(info):
    """The asset names that make up the full DB of a release, in order."""
    found = {}
    for name in transport.asset_map(info):
        match = re.fullmatch(ARCHIVE + r"(\.part-\d{3})?", name)
        if match:
            found.setdefault(int(match.group(2) or 0), []).append(name)
    if not found:
        raise ValueError(f"{info.get('tag_name')} has no full DB")
    names = sorted(found[max(found)])
    return names[:1] if names[0].endswith(".zst") else names


@contextlib.contextmanager
def decompressed(archive, zstd):
    decoder = subprocess.Popen([zstd, "-q", "-dc", "--long=31", "--memory=2048MB", str(archive)], stdout=subprocess.PIPE)
    try:
        yield decoder.stdout
    finally:
        decoder.kill()
        decoder.stdout.close()
        decoder.wait()


def stream_info(stream):
    size, digest = 0, hashlib.sha256()
    while block := stream.read(BLOCK):
        size += len(block)
        digest.update(block)
    return {"size": size, "sha256": digest.hexdigest()}


def draft(client, header):
    """The draft of this build, or an error: nothing is ever uploaded to or deleted from another."""
    info = client.release(header["tag"])
    if (info is None or info.get("draft") is not True or info.get("id") != header["release_id"]
            or info.get("target_commitish") != header["target"]):
        raise ValueError(f"the draft of {header['tag']} is gone or changed")
    return info


def discard_incomplete(client, header, names):
    """GitHub keeps the name of an upload that was cut off, and refuses the next one."""
    for name, asset in transport.asset_map(draft(client, header)).items():
        if name in names and transport.incomplete(asset):
            client.call(["api", "--method", "DELETE", f"repos/{client.repo}/releases/assets/{asset['id']}"])


def archive_rows(assets, name):
    """The rows of the archive itself: whole or in parts, without the small manifest."""
    return [row for row in assets if re.fullmatch(re.escape(name) + r"(\.part-\d{3})?", row["name"])]


def wait_for_staged(staged, done, sleep=time.sleep):
    """The descriptors full_db_early.sh writes once the archive is staged."""
    while not staged.is_file():
        if done.is_file() and not staged.is_file():
            raise ValueError("the compression on this machine failed")
        sleep(5)
    return json.loads(staged.read_bytes())["assets"]


def send(client, tag, target, *, root, database, previous_tag, asset, zstd="zstd", threads=2, window=cloud.WINDOW):
    """On the build machine: True when the cloud put the archive in the draft of `tag`."""
    previous_archive, transfer = root / "previous.db.zst", transfer_tag(tag)
    header = {"format": FORMAT, "repository": client.repo, "tag": tag, "target": target, "asset": asset,
              "window": window, "zstd": cloud.zstd_version(zstd)}
    info = client.release(tag)
    header["release_id"] = info and info.get("id")
    draft(client, header)
    names, assembled = None, False
    cloud.discard_transfer(client, transfer, MARKER)   # what an interrupted run left
    try:
        started = time.monotonic()
        with tempfile.TemporaryDirectory(prefix="cloud-", dir=root) as work:
            delta = Path(work) / cloud.DELTA_NAME
            with decompressed(previous_archive, zstd) as stream:
                previous = stream_info(stream)
            header["previous"] = {**previous, "tag": previous_tag, "files": published_archive(client.release(previous_tag))}
            with decompressed(previous_archive, zstd) as stream:
                header["deltas"] = cloud.make_delta(stream, previous, database, delta, zstd=zstd, window=window,
                                                    threads=threads, limit=previous_archive.stat().st_size // 2)
            header["database"] = {"size": database.stat().st_size, "sha256": sha256(database)}
            encoded = json.dumps(header, sort_keys=True).encode()
            with delta.open("ab") as stream:
                stream.write(encoded + len(encoded).to_bytes(8, "big"))
            size = delta.stat().st_size
            print(f"full DB in the cloud: a delta of {size} bytes from {previous_tag} in {time.monotonic() - started:.0f}s", flush=True)
            notes = Path(work) / "notes.md"
            notes.write_text(f"Working files of the publication of {tag}. Deleted when it ends.\n", encoding="utf-8")
            transport.create_release(client, transfer, f"Transfer of {tag}", target, notes, True, MARKER, draft=True)
            client.call(["release", "upload", transfer, str(delta), "--repo", client.repo, "--clobber"],
                        timeout=client.transfer_timeout(size))
        nonce, actions = os.urandom(8).hex(), cloud.dispatcher(client, "FULL_DB_DISPATCH_TOKEN")
        actions.call(["workflow", "run", WORKFLOW, "--repo", client.repo,
                      "--ref", os.environ.get("GITHUB_REF_NAME") or "otzaria",
                      "-f", f"transfer={transfer}", "-f", f"nonce={nonce}"], retry=False)
        print(f"full DB in the cloud: started {time.monotonic() - started:.0f}s after the DB was final", flush=True)
        wait_s = 30   # an error before the archive is staged: only find the run, to cancel it
        try:
            assets = wait_for_staged(root / "staged.json", root / "run.done")
            names = {row["name"] for row in assets}
            with tempfile.TemporaryDirectory(prefix="cloud-", dir=root) as work:
                expected = Path(work) / EXPECTED_NAME
                expected.write_text(json.dumps({"assets": assets}), encoding="utf-8")
                client.call(["release", "upload", transfer, str(expected), "--repo", client.repo, "--clobber"])
            wait_s = RUN_WAIT_S
        finally:
            assembled = cloud.wait_for_run(actions, nonce, workflow=WORKFLOW, wait_s=wait_s)
        print(f"full DB in the cloud: {'uploaded' if assembled else 'not assembled'} "
              f"{time.monotonic() - started:.0f}s after the DB was final", flush=True)
    finally:
        with contextlib.suppress(Exception):   # an unfinished transfer draft is replaced by the next run
            cloud.discard_transfer(client, transfer, MARKER)
        if names and not assembled:
            discard_incomplete(client, header, names)
    return assembled


def wait_for_expected(client, transfer, work, *, wait_s=STAGED_WAIT_S, clock=time.monotonic, sleep=time.sleep):
    deadline = clock() + wait_s
    while clock() < deadline:
        info = client.release(transfer)
        if info is None:
            raise ValueError("the build machine gave up")
        asset = transport.asset_map(info).get(EXPECTED_NAME)
        if asset is not None and not transport.incomplete(asset):
            path = work / EXPECTED_NAME
            client.download(transfer, asset, path)
            return json.loads(path.read_bytes())["assets"]
        sleep(10)
    raise ValueError(f"the build machine stated no archive in {wait_s} s")


def cut(archive, rows, output):
    """The archive as the machine staged it: whole or in parts, each with the stated digest."""
    if not rows or sum(row["size"] for row in rows) != archive.stat().st_size:
        raise ValueError("the compressed DB has another size than the build machine's")
    paths = []
    with archive.open("rb") as source:
        for row in rows:
            path, digest, left = output / transport.safe_name(row["name"]), hashlib.sha256(), row["size"]
            with path.open("wb") as target:
                while left:
                    block = source.read(min(BLOCK, left))
                    digest.update(block)
                    target.write(block)
                    left -= len(block)
            if digest.hexdigest() != row["sha256"]:
                raise ValueError(f"{row['name']} differs from the build machine's")
            paths.append(path)
    return paths


def upload(client, header, path, wanted):
    for attempt in range(client.attempts):
        discard_incomplete(client, header, {path.name})
        present = transport.asset_map(draft(client, header)).get(path.name)
        if present is not None:
            if transport.matches(client, header["tag"], present, wanted):
                return
            raise ValueError(f"{path.name} is in the draft with another digest")
        try:
            client.call(["release", "upload", header["tag"], str(path), "--repo", client.repo], retry=False,
                        timeout=client.transfer_timeout(wanted["size"]))
            return
        except RuntimeError as error:
            if not transport.transient(error) or attempt + 1 == client.attempts:
                raise
            time.sleep(2 ** attempt)


def assemble(client, transfer, work, *, zstd="zstd"):
    """On the GitHub-hosted runner: rebuild the archive and upload it to the build's draft."""
    delta, database = work / cloud.DELTA_NAME, work / "seforim.db"
    client.call(["release", "download", transfer, "--repo", client.repo, "--pattern", cloud.DELTA_NAME, "--output", str(delta)])
    header = cloud.read_header(delta, FORMAT)
    if header["repository"] != client.repo or transfer != transfer_tag(header["tag"]):
        raise ValueError("the transfer belongs to another release")
    if cloud.zstd_version(zstd) != header["zstd"]:
        raise ValueError(f"zstd {cloud.zstd_version(zstd)} here, and {header['zstd']} on the build machine: the bytes would differ")
    with cloud.published_segment(client, header["previous"], zstd) as old, delta.open("rb") as stream:
        cloud.apply_delta(old, header["previous"], stream, header["deltas"], header["database"], database,
                          zstd=zstd, window=header["window"])
    archive = work / "archive.zst"
    subprocess.run([zstd, "-q", f"-T{os.cpu_count() or 1}", f"-{LEVEL}", "-f", "-o", str(archive), str(database)], check=True)
    database.unlink()
    rows = archive_rows(wait_for_expected(client, transfer, work), header["asset"])
    output = work / "assets"
    output.mkdir()
    for path, row in zip(cut(archive, rows, output), rows):
        upload(client, header, path, row)
    print(f"assembled {', '.join(row['name'] for row in rows)} for {header['tag']}")


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--repo", required=True)
    commands = p.add_subparsers(dest="command", required=True)
    s = commands.add_parser("send")
    s.add_argument("--tag", required=True)
    s.add_argument("--target", required=True)
    s.add_argument("--root", type=Path, required=True)
    s.add_argument("--db", type=Path, required=True)
    s.add_argument("--previous-tag", required=True)
    s.add_argument("--asset", required=True)
    c = commands.add_parser("assemble")
    c.add_argument("--transfer", required=True)
    c.add_argument("--work", type=Path, required=True)
    c.add_argument("--zstd", default="zstd")
    a = p.parse_args(argv)
    client = transport.GitHub(a.repo)
    if a.command == "assemble":
        a.work.mkdir(parents=True, exist_ok=True)
        assemble(client, a.transfer, a.work, zstd=a.zstd)
        return 0
    # An aborted build still cancels the run and deletes the transfer draft.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    try:
        return 0 if send(client, a.tag, a.target, root=a.root, database=a.db, previous_tag=a.previous_tag, asset=a.asset) else 1
    except Exception as error:   # an optimization never fails the publication
        print(f"::warning::the full DB of {a.tag} is not assembled in the cloud, uploading it whole: {error}", flush=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())
