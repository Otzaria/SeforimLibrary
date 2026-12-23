#!/usr/bin/env python3
"""Take the Linux DEB of an application CI run, for a dry run of the index build only.

    ci_app_bundle.py select  --run run.json --artifacts artifacts.json --run-id N --arch A --receipt S
    ci_app_bundle.py extract --selection S --archive artifact.zip --arch A --out APP --receipt R

run.json and artifacts.json are GitHub's own descriptors of a build-and-announce.yml run of
Otzaria/otzaria. The run must have built its own head commit: a pull_request run builds a merge
commit no source lookup names. The artifact is held to the SHA-256 GitHub states for it, and the
DEB inside it is extracted exactly as a published one is. The receipt has its own format, so
nothing that asks for a published application accepts it.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import zipfile

from released_app_bundle import (ARCHITECTURES, REPOSITORY, SHA256, extract_deb, load_json, positive,
                                 safe_path, verify_archive)

WORKFLOW = ".github/workflows/build-and-announce.yml"
ARTIFACTS = {"x86_64": "otzaria-linux-deb", "aarch64": "otzaria-linux-deb-arm64"}
EVENTS = ("workflow_dispatch", "push", "release")
COMMIT = re.compile(r"[0-9a-f]{40}")


def repository_of(run, key):
    value = run.get(key)
    return value.get("full_name") if isinstance(value, dict) else None


def selection(run, artifacts, run_id, architecture):
    if architecture not in ARCHITECTURES:
        raise ValueError(f"unsupported runner architecture: {architecture}")
    if (not isinstance(run, dict) or not positive(run.get("id")) or run["id"] != run_id
            or repository_of(run, "repository") != REPOSITORY or repository_of(run, "head_repository") != REPOSITORY
            or str(run.get("path", "")).split("@", 1)[0] != WORKFLOW):
        raise ValueError(f"run {run_id} is not a {WORKFLOW} run of {REPOSITORY} itself")
    if run.get("event") not in EVENTS:
        raise ValueError(f"run {run_id} is a {run.get('event')} run; dispatch {WORKFLOW} on the branch instead")
    sha, branch = run.get("head_sha"), run.get("head_branch")
    if (not isinstance(sha, str) or not COMMIT.fullmatch(sha) or not isinstance(branch, str) or not branch
            or any(ord(c) < 32 for c in branch)):
        raise ValueError(f"run {run_id} names no exact commit and branch")
    listed = artifacts.get("artifacts") if isinstance(artifacts, dict) else None
    name = ARTIFACTS[architecture]
    # A rerun may add another artifact of the same name; the newest is the run's result.
    found = [a for a in listed if isinstance(a, dict) and a.get("name") == name and a.get("expired") is False
             and positive(a.get("id"))] if isinstance(listed, list) else []
    if not found:
        raise ValueError(f"run {run_id} holds no unexpired {name} artifact")
    artifact = max(found, key=lambda a: a["id"])
    digest = artifact.get("digest")
    if (not positive(artifact.get("size_in_bytes")) or not isinstance(digest, str)
            or not digest.startswith("sha256:") or not SHA256.fullmatch(digest[7:])):
        raise ValueError(f"{name} of run {run_id} states no exact size and SHA-256")
    return {"format": "otzaria-ci-app-v1", "repository": REPOSITORY, "runId": run_id, "headSha": sha,
            "headBranch": branch, "event": run["event"], "architecture": architecture,
            "artifact": {"id": artifact["id"], "name": name, "size": artifact["size_in_bytes"], "sha256": digest[7:]}}


def extract(archive, output, selected):
    verify_archive(archive, selected["artifact"])
    with tempfile.TemporaryDirectory(prefix=".ci-app-", dir=output.parent) as temporary:
        deb = Path(temporary) / "app.deb"
        with zipfile.ZipFile(archive) as stream:
            files = [item for item in stream.infolist() if not item.is_dir()]
            if len(files) != 1 or not files[0].filename.endswith(".deb"):
                raise ValueError(f"{selected['artifact']['name']} must hold exactly one DEB")
            name = safe_path(files[0].filename)
            with stream.open(files[0]) as source, deb.open("wb") as target:
                shutil.copyfileobj(source, target, 1 << 20)
        sha = hashlib.sha256()
        with deb.open("rb") as source:
            for block in iter(lambda: source.read(1 << 20), b""):
                sha.update(block)
        asset = {"name": name, "size": deb.stat().st_size, "sha256": sha.hexdigest()}
        return extract_deb(deb, output, {**selected, "asset": asset})


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="action", required=True)
    choose = sub.add_parser("select")
    choose.add_argument("--run", type=Path, required=True)
    choose.add_argument("--artifacts", type=Path, required=True)
    choose.add_argument("--run-id", type=int, required=True)
    take = sub.add_parser("extract")
    take.add_argument("--selection", type=Path, required=True)
    take.add_argument("--archive", type=Path, required=True)
    take.add_argument("--out", type=Path, required=True)
    for command in (choose, take):
        command.add_argument("--arch", choices=ARCHITECTURES, required=True)
        command.add_argument("--receipt", type=Path, required=True)
    args = parser.parse_args()
    try:
        if args.action == "select":
            result = selection(load_json(args.run.read_bytes()), load_json(args.artifacts.read_bytes()),
                               args.run_id, args.arch)
        else:
            selected = load_json(args.selection.read_bytes())
            if selected.get("format") != "otzaria-ci-app-v1" or selected.get("architecture") != args.arch:
                raise ValueError("the selected CI application is not for this runner's architecture")
            result = extract(args.archive, args.out, selected)
        args.receipt.write_text(json.dumps(result, sort_keys=True, indent=2) + "\n")
    except (ValueError, OSError, zipfile.BadZipFile, tarfile.TarError, subprocess.SubprocessError) as error:
        print(f"::error::{error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
