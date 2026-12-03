#!/usr/bin/env python3
"""One local descriptor manifest for the frozen release assets.

  release_descriptors.py freeze <stage-dir> <descriptors.json>
  release_descriptors.py add    <stage-dir> <descriptors.json> <name>
  release_descriptors.py check  <stage-dir> <descriptors.json>
  release_descriptors.py sha256 <descriptors.json> <name>
  release_descriptors.py verify-remote <descriptors.json> <remote-assets.json>

The bytes of every staged asset are hashed exactly once (freeze/add). Each
descriptor also records the file's stat identity (device, inode, size, mtime
and ctime in ns): `check` proves, without re-reading any bytes, that the stage
directory still holds exactly those files unchanged, since any write moves
ctime. `verify-remote` compares GitHub's name/size/digest to the descriptors,
so an eventual-consistency retry re-queries remote metadata only.
"""
from __future__ import annotations

import hashlib
import json
import os
import sys
from pathlib import Path

FORMAT = "otzaria-release-descriptors-v1"


def identity(path: Path) -> dict:
    stat = path.stat()
    return {"dev": stat.st_dev, "ino": stat.st_ino, "size": stat.st_size,
            "mtime_ns": stat.st_mtime_ns, "ctime_ns": stat.st_ctime_ns}


def describe(path: Path) -> dict:
    before = identity(path)
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1 << 20), b""):
            digest.update(chunk)
    if identity(path) != before:
        raise SystemExit(f"{path.name} changed while it was being hashed")
    return {"name": path.name, "size": before["size"], "sha256": digest.hexdigest(), "stat": before}


def load(path: Path) -> list:
    value = json.loads(path.read_text(encoding="utf-8"))
    if value.get("format") != FORMAT:
        raise SystemExit(f"{path} is not a {FORMAT} manifest")
    return value["assets"]


def save(path: Path, assets: list) -> None:
    assets = sorted(assets, key=lambda item: item["name"].encode("utf-8"))
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps({"format": FORMAT, "assets": assets}, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def files(stage: Path) -> list:
    entries = sorted(stage.iterdir(), key=lambda item: item.name.encode("utf-8"))
    for entry in entries:
        if entry.is_symlink() or not entry.is_file():
            raise SystemExit(f"{entry.name} in {stage} is not a regular file")
    return entries


def check(stage: Path, descriptors: Path) -> None:
    assets = {item["name"]: item for item in load(descriptors)}
    present = {entry.name: entry for entry in files(stage)}
    if set(present) != set(assets):
        raise SystemExit(f"{stage} changed after its assets were frozen: "
                         f"added {sorted(set(present) - set(assets))}, removed {sorted(set(assets) - set(present))}")
    for name, entry in present.items():
        if identity(entry) != assets[name]["stat"]:
            raise SystemExit(f"{name} changed after its assets were frozen")


def verify_remote(descriptors: Path, remote_path: Path) -> bool:
    remote = json.loads(remote_path.read_text(encoding="utf-8"))["assets"]
    actual = {}
    for item in remote:
        if item["name"] in actual:
            return False
        actual[item["name"]] = (item["size"], item.get("digest"))
    expected = {item["name"]: (item["size"], "sha256:" + item["sha256"]) for item in load(descriptors)}
    return actual == expected


def main(argv: list) -> int:
    action, args = argv[0], argv[1:]
    if action == "freeze":
        stage, out = Path(args[0]), Path(args[1])
        save(out, [describe(entry) for entry in files(stage)])
    elif action == "add":
        stage, out, name = Path(args[0]), Path(args[1]), args[2]
        assets = [item for item in load(out) if item["name"] != name]
        save(out, assets + [describe(stage / name)])
    elif action == "check":
        check(Path(args[0]), Path(args[1]))
    elif action == "sha256":
        matches = [item["sha256"] for item in load(Path(args[0])) if item["name"] == args[1]]
        if len(matches) != 1:
            raise SystemExit(f"{args[1]} is not a frozen release asset")
        print(matches[0])
    elif action == "verify-remote":
        if not verify_remote(Path(args[0]), Path(args[1])):
            raise SystemExit("remote release descriptors do not exactly match staged bytes")
    else:
        raise SystemExit(f"unknown action {action}")
    return 0


if __name__ == "__main__":
    if len(sys.argv) < 2:
        raise SystemExit(__doc__)
    raise SystemExit(main(sys.argv[1:]))
