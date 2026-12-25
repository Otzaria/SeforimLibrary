"""Apply the reviewed, digest-locked Rust dependency patches in this repository.

Both binaries use one sidecar tree. The upstream revisions remain explicit;
bootstrap refuses a dirty/wrong checkout and never applies a fuzzy patch.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys

from pipeline_state import sha256


def load(path):
    data = json.loads(path.read_text(encoding="utf-8"))
    if data.get("format") != "otzaria-vector-dependencies-v1":
        raise ValueError("unsupported dependency patch manifest")
    for name, entry in data["dependencies"].items():
        patch = path.parent / entry["patch"]
        if patch.parent.resolve() != path.parent.resolve():
            raise ValueError("dependency patch must be beside its manifest")
        if len(entry["revision"]) != 40 or sha256(patch) != entry["sha256"]:
            raise ValueError(f"dependency patch digest/revision mismatch: {name}")
    return data


def git(source, *args):
    return subprocess.run(["git", "-C", str(source), *args], check=True,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True).stdout.strip()


def apply(manifest, name, source):
    data = load(manifest)
    entry = data["dependencies"][name]
    if git(source, "rev-parse", "HEAD") != entry["revision"]:
        raise ValueError(f"wrong upstream checkout for {name}")
    if git(source, "status", "--porcelain"):
        raise ValueError(f"refusing to patch dirty dependency checkout: {source}")
    patch = (manifest.parent / entry["patch"]).resolve()
    git(source, "apply", "--check", "--whitespace=error", str(patch))
    git(source, "apply", "--whitespace=error", str(patch))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, default=Path(__file__).parent / "patches/manifest.json")
    sub = parser.add_subparsers(dest="action", required=True)
    sub.add_parser("identity")
    p = sub.add_parser("apply")
    p.add_argument("--name", choices=["sidecar", "plugin"], required=True)
    p.add_argument("--source", type=Path, required=True)
    p = sub.add_parser("check-installed")
    p.add_argument("--state", type=Path, required=True)
    p.add_argument("--new-engine", action="store_true", help="the tools a build for the new engine runs")
    args = parser.parse_args(argv)
    load(args.manifest)
    identity = sha256(args.manifest)
    if args.action == "identity":
        print(identity)
    elif args.action == "apply":
        apply(args.manifest, args.name, args.source)
    else:
        tools = ("build-plan", "key-delta") if args.new_engine else ("export_semantic_plan", "validate_semantic_vectors")
        for name in ("otzaria-semantic-search", *tools):
            receipt = args.state / "bin" / (name + ".patches")
            if not receipt.is_file() or receipt.read_text().strip() != identity:
                raise ValueError(f"{name} does not match dependency patchset {identity}; run bootstrap")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError) as error:
        print(f"dependency patches: {error}", file=sys.stderr)
        raise SystemExit(2)
