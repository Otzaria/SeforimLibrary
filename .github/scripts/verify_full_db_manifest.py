#!/usr/bin/env python3
"""Verify a published split DB manifest, optionally against a cached whole archive."""

import argparse
import hashlib
import json
from pathlib import Path
import re
import sys

SHA256 = re.compile(r"[0-9a-f]{64}")


def load(raw):
    def unique(pairs):
        value = {}
        for key, item in pairs:
            if key in value:
                raise ValueError(f"duplicate JSON key: {key}")
            value[key] = item
        return value
    return json.loads(raw, object_pairs_hook=unique)


def positive(value):
    return type(value) is int and value > 0


def digest(value):
    return isinstance(value, str) and SHA256.fullmatch(value) is not None


def verify(name, manifest_bytes, release, archive=None):
    if not re.fullmatch(r"(?:seforim|seforim-schema[1-9][0-9]*)\.db\.zst", name):
        raise ValueError("invalid full DB archive name")
    if not isinstance(release, dict) or not isinstance(release.get("assets"), list):
        raise ValueError("release has no asset array")
    remote = {}
    for asset in release["assets"]:
        if not isinstance(asset, dict) or not isinstance(asset.get("name"), str) or asset["name"] in remote:
            raise ValueError("invalid or duplicate release asset name")
        remote[asset["name"]] = asset

    def expect(asset_name, size, sha):
        asset = remote.get(asset_name, {})
        if (not positive(asset.get("size")) or asset["size"] != size
                or asset.get("digest") != "sha256:" + sha):
            raise ValueError(f"release descriptor differs for {asset_name}")

    expect(name + ".manifest.json", len(manifest_bytes), hashlib.sha256(manifest_bytes).hexdigest())
    manifest = load(manifest_bytes)
    if (not isinstance(manifest, dict)
            or set(manifest) != {"schemaVersion", "archive", "size", "sha256", "parts",
                                 "partSizeLimit", "githubAssetLimit"}
            or type(manifest["schemaVersion"]) is not int or manifest["schemaVersion"] != 1
            or manifest["archive"] != name or not positive(manifest["size"])
            or not digest(manifest["sha256"])
            or not positive(manifest["partSizeLimit"])
            or type(manifest["githubAssetLimit"]) is not int or manifest["githubAssetLimit"] != 2147483648
            or manifest["partSizeLimit"] >= manifest["githubAssetLimit"]):
        raise ValueError("invalid full DB manifest identity/schema/size/digest")
    parts = manifest["parts"]
    if not isinstance(parts, list) or not parts:
        raise ValueError("full DB manifest lists no parts")
    names = []
    for number, part in enumerate(parts):
        if (not isinstance(part, dict) or set(part) != {"name", "size", "sha256"}
                or part["name"] != f"{name}.part-{number:03d}"
                or not positive(part["size"]) or part["size"] > manifest["partSizeLimit"]
                or not digest(part["sha256"])):
            raise ValueError("invalid full DB manifest part name/order/size/digest")
        expect(part["name"], part["size"], part["sha256"])
        names.append(part["name"])
    if sum(part["size"] for part in parts) != manifest["size"]:
        raise ValueError("full DB manifest part sizes differ from archive size")
    if {key for key in remote if key.startswith(name + ".part-")} != set(names) or name in remote:
        raise ValueError("release full DB layout differs from its split manifest")

    if archive is not None:
        if archive.stat().st_size != manifest["size"]:
            raise ValueError("cached archive size differs from split manifest")
        whole = hashlib.sha256()
        with archive.open("rb") as source:
            for part in parts:
                remaining, sha = part["size"], hashlib.sha256()
                while remaining:
                    chunk = source.read(min(remaining, 1 << 20))
                    if not chunk:
                        raise ValueError("cached archive ended before its declared parts")
                    remaining -= len(chunk)
                    sha.update(chunk)
                    whole.update(chunk)
                if sha.hexdigest() != part["sha256"]:
                    raise ValueError(f"cached archive bytes differ from part {part['name']}")
            if source.read(1) or whole.hexdigest() != manifest["sha256"]:
                raise ValueError("cached archive differs from split manifest digest")
    return manifest["sha256"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--name", required=True)
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--release", required=True, type=Path)
    parser.add_argument("--archive", type=Path)
    args = parser.parse_args()
    try:
        print(verify(args.name, args.manifest.read_bytes(), load(args.release.read_bytes()), args.archive))
    except (ValueError, OSError) as error:
        print(f"::error::{error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
