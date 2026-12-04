#!/usr/bin/env python3
"""Durable "assets prepared" checkpoint, so a failed upload/publish resumes at publish (#183 T27).

  release_checkpoint.py prepare <stage-dir>        link (or copy) staged files into the pending checkpoint
  release_checkpoint.py seal    <stage-dir> <descriptors.json> --tag T --db-version N
  release_checkpoint.py resume  <stage-dir> <descriptors.json>   prints resume/release_tag/db_version outputs
  release_checkpoint.py drop
  release_checkpoint.py report

Kept under ${XDG_CACHE_HOME:-~/.cache}/seforimlibrary/release-checkpoints/run-<run id>, outside
the workspace, read-only, renamed into place only once sealed with checkpoint.json. It binds the
run id, release tag and db_version, source and control commits, every dispatch input, the
acronymizer pin, the allocator seed, and the frozen descriptors (name/size/sha256) of every staged
file. `prepare` must run before release_descriptors.py freezes the stage (linking moves ctime).

`resume` adopts it only when every bound field matches this attempt, no release has taken its
db_version or replaced its seed, and every restored byte re-hashes to its descriptor; it then
rebuilds release-staging from the checkpoint alone and writes fresh descriptors. Anything else
is the full path, said explicitly; a published release with this tag fails closed.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import release_descriptors  # noqa: E402

FORMAT = "otzaria-release-checkpoint-v1"
KEEP = 2
MAX_AGE_S = 7 * 86400
TAG = re.compile(r"v([1-9][0-9]*)-[0-9]{14}")


class Refused(Exception):
    """Not adoptable: the full path runs instead."""


class FailClosed(Exception):
    """Neither resuming nor rebuilding is safe."""


def root() -> Path:
    explicit = os.environ.get("RELEASE_CHECKPOINT_DIR")
    base = Path(explicit) if explicit else Path(os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache") \
        / "seforimlibrary" / "release-checkpoints"
    base.mkdir(parents=True, exist_ok=True)
    return base


def lock(base: Path):
    handle = open(base / ".lock", "a")
    fcntl.flock(handle, fcntl.LOCK_EX)
    return handle


def env(name: str) -> str:
    value = os.environ.get(name)
    if value is None:
        raise SystemExit(f"{name} is not set")
    return value


def identity(tag: str, db_version: int) -> dict:
    """Everything this attempt's staged bytes depend on, as this attempt sees it."""
    seed = None
    if os.environ.get("ALLOCATOR_SEED_TAG"):
        seed = {"tag": env("ALLOCATOR_SEED_TAG"), "asset": env("ALLOCATOR_SEED_ASSET"),
                "sha256": env("ALLOCATOR_SEED_SHA256")}
    return {
        "run_id": int(env("GITHUB_RUN_ID")),
        "release_tag": tag,
        "db_version": db_version,
        "source_commit": env("SOURCE_COMMIT"),
        "control_commit": env("CONTROL_COMMIT"),
        "inputs": json.loads(env("DISPATCH_INPUTS_JSON")),
        "acronymizer": {"tag": env("ACRONYMIZER_TAG"), "asset": env("ACRONYMIZER_ASSET"),
                        "sha256": env("ACRONYMIZER_SHA256")},
        "allocator_seed": seed,
    }


def pending(base: Path) -> Path:
    return base / f".tmp-run-{env('GITHUB_RUN_ID')}-{env('GITHUB_RUN_ATTEMPT')}"


def sealed(base: Path) -> Path:
    return base / f"run-{env('GITHUB_RUN_ID')}"


def place(src: Path, dest: Path) -> None:
    try:
        os.link(src, dest)
    except OSError:
        shutil.copyfile(src, dest)
    os.chmod(dest, 0o444)


def prepare(stage: Path) -> None:
    base = root()
    with lock(base):
        work = pending(base) / "assets"
        work.mkdir(parents=True, exist_ok=True)
        # Only files not held yet: chmod and link move ctime, which a freeze has recorded.
        for entry in release_descriptors.files(stage):
            if not (work / entry.name).exists():
                os.chmod(entry, 0o444)
                place(entry, work / entry.name)
    print(f"checkpoint: {len(list(work.iterdir()))} staged files held for this attempt")


def seal(stage: Path, descriptors: Path, tag: str, db_version: int) -> None:
    base = root()
    with lock(base):
        work = pending(base)
        frozen = release_descriptors.load(descriptors)
        release_descriptors.check(stage, descriptors)
        held = {p.name: p for p in (work / "assets").iterdir()}
        if set(held) != {item["name"] for item in frozen}:
            raise SystemExit("checkpoint holds a different file set than the frozen stage")
        for item in frozen:
            stat = held[item["name"]].stat()
            if (stat.st_dev, stat.st_ino) != (item["stat"]["dev"], item["stat"]["ino"]) \
                    and release_descriptors.describe(held[item["name"]])["sha256"] != item["sha256"]:
                raise SystemExit(f"checkpoint copy of {item['name']} differs from the frozen bytes")
        meta = {"format": FORMAT, "identity": identity(tag, db_version),
                "created_by_attempt": int(env("GITHUB_RUN_ATTEMPT")), "sealed_unix_s": int(time.time()),
                "descriptors": [{k: item[k] for k in ("name", "size", "sha256")} for item in frozen]}
        tmp = work / "checkpoint.json.tmp"
        with tmp.open("w", encoding="utf-8") as stream:
            stream.write(json.dumps(meta, sort_keys=True) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, work / "checkpoint.json")
        target = sealed(base)
        if target.exists():
            shutil.rmtree(target)
        os.replace(work, target)
        prune(base, keep=target)
    print(f"checkpoint sealed: {target.name} {tag} ({len(frozen)} assets)")


def prune(base: Path, keep: Path) -> None:
    for stale in base.glob(".tmp-run-*"):
        if time.time() - stale.stat().st_mtime > MAX_AGE_S:
            shutil.rmtree(stale, ignore_errors=True)
    runs = sorted((p for p in base.glob("run-*") if p != keep), key=lambda p: p.stat().st_mtime, reverse=True)
    for index, path in enumerate(runs):
        if index >= KEEP - 1 or time.time() - path.stat().st_mtime > MAX_AGE_S:
            shutil.rmtree(path, ignore_errors=True)
            print(f"checkpoint pruned: {path.name}")


def releases() -> list:
    raw = subprocess.run(["gh", "api", "--paginate", f"repos/{env('GITHUB_REPOSITORY')}/releases?per_page=100"],
                         check=True, capture_output=True, text=True).stdout
    # --paginate concatenates one JSON array per page.
    decoder, items, index = json.JSONDecoder(), [], 0
    while index < len(raw):
        if raw[index].isspace():
            index += 1
            continue
        page, index = decoder.raw_decode(raw, index)
        items.extend(page)
    return items


def check_releases(bound: dict) -> None:
    """The version and seed this checkpoint was built on must still be the newest published state."""
    published = [r for r in releases() if not r.get("draft")]
    if any(r.get("tag_name") == bound["release_tag"] for r in published):
        raise FailClosed(f"release {bound['release_tag']} is already published by an earlier attempt; "
                         "dispatch a new run, whose reconcile reuses it")
    versions = {}
    for r in published:
        match = TAG.fullmatch(r.get("tag_name", ""))
        if match:
            versions.setdefault(int(match.group(1)), []).append(r)
    newest = max(versions, default=0)
    if bound["db_version"] != newest + 1:
        raise Refused(f"db_version {bound['db_version']} is no longer next (newest published is v{newest})")
    seed = bound["allocator_seed"]
    if seed is None:
        if newest:
            raise Refused("built without a seed, but a release exists now")
        return
    if len(versions[newest]) != 1 or versions[newest][0]["tag_name"] != seed["tag"]:
        raise Refused(f"the seed release {seed['tag']} is no longer the newest published release")
    digests = [a.get("digest") for a in versions[newest][0].get("assets", []) if a.get("name") == seed["asset"]]
    if digests != ["sha256:" + seed["sha256"]]:
        raise Refused(f"the seed asset {seed['tag']}/{seed['asset']} no longer has the recorded digest")


def resume(stage: Path, descriptors: Path) -> dict:
    base = root()
    with lock(base):
        target = sealed(base)
        if not target.is_dir():
            raise Refused(f"no sealed checkpoint for run {env('GITHUB_RUN_ID')} on this runner")
        try:
            meta = json.loads((target / "checkpoint.json").read_text(encoding="utf-8"))
            bound = meta["identity"]
            if meta["format"] != FORMAT:
                raise ValueError("format")
            expected = identity(bound["release_tag"], bound["db_version"])
            expected["allocator_seed"] = bound["allocator_seed"]  # re-checked against the releases below
            for field in expected:
                if bound.get(field) != expected[field]:
                    raise Refused(f"bound field {field} differs from this attempt")
            if set(bound) != set(expected):
                raise Refused("bound field set differs")
        except (OSError, ValueError, KeyError, TypeError) as error:
            raise Refused(f"checkpoint metadata is unreadable or partial ({type(error).__name__}: {error})")
        check_releases(bound)
        if stage.exists() or descriptors.exists():
            shutil.rmtree(stage, ignore_errors=True)
            descriptors.unlink(missing_ok=True)
            print("checkpoint: discarded what the workspace still held; restoring from the checkpoint only")
        stage.mkdir()
        assets = target / "assets"
        names = sorted(p.name for p in assets.iterdir())
        wanted = {item["name"]: item for item in meta["descriptors"]}
        if names != sorted(wanted):
            raise Refused("checkpoint file set differs from its descriptors")
        for name in names:
            place(assets / name, stage / name)
        release_descriptors.save(descriptors, [release_descriptors.describe(p) for p in release_descriptors.files(stage)])
        for item in release_descriptors.load(descriptors):
            if (item["size"], item["sha256"]) != (wanted[item["name"]]["size"], wanted[item["name"]]["sha256"]):
                raise Refused(f"{item['name']} no longer hashes to its frozen descriptor")
    return bound


def drop() -> None:
    base = root()
    with lock(base):
        target = sealed(base)
        if target.exists():
            shutil.rmtree(target)
            print(f"checkpoint dropped: {target.name} (published)")
        shutil.rmtree(pending(base), ignore_errors=True)


def main(argv: list) -> int:
    action = argv[0] if argv else ""
    if action == "prepare":
        prepare(Path(argv[1]))
    elif action == "seal":
        args = dict(zip(argv[3::2], argv[4::2]))
        seal(Path(argv[1]), Path(argv[2]), args["--tag"], int(args["--db-version"]))
    elif action == "resume":
        stage, descriptors = Path(argv[1]), Path(argv[2])
        out = Path(env("GITHUB_OUTPUT"))
        try:
            bound = resume(stage, descriptors)
        except FailClosed as reason:
            print(f"::error::{reason}")
            return 1
        except Refused as reason:
            # Never half-restored: the full path rebuilds the stage itself.
            shutil.rmtree(stage, ignore_errors=True)
            descriptors.unlink(missing_ok=True)
            base = root()
            with lock(base):
                shutil.rmtree(sealed(base), ignore_errors=True)
            print(f"checkpoint not used — full path: {reason}")
            out.open("a").write("resume=false\n")
            return 0
        print(f"checkpoint adopted: resuming at publish for {bound['release_tag']} "
              f"(db_version {bound['db_version']}); every staged byte re-verified")
        with out.open("a") as stream:
            stream.write(f"resume=true\nrelease_tag={bound['release_tag']}\ndb_version={bound['db_version']}\n")
    elif action == "drop":
        drop()
    elif action == "report":
        base = root()
        print(f"release checkpoints {base}: {sorted(p.name for p in base.glob('run-*'))}")
    else:
        raise SystemExit(__doc__)
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
