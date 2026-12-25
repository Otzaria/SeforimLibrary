#!/usr/bin/env python3
"""Select and extract an already-published Otzaria DEB without installing it.

The release manifest, REST descriptors and downloaded DEB must agree. Extraction
copies only the complete application subtree, never package-maintainer scripts.
This helper does not infer an engine identity or compile any application code.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import posixpath
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile

REPOSITORY = "Otzaria/otzaria"
MANIFEST = "otzaria-release-manifest.json"
ARCHITECTURES = {
    "x86_64": ("x64", "amd64", 62),
    "aarch64": ("arm64", "arm64", 183),
}
SHA256 = re.compile(r"[0-9a-f]{64}")
# The native library of each search engine package an application may be built with.
ENGINE_LIBRARIES = {
    "otzaria_search_engine": "lib/libsearch_engine.so",
    "otzaria_search": "lib/libseforim_search_native.so",
}


def required_files(engine):
    return (
        "otzaria", "otzaria.bin", "lib/libapp.so", "lib/libflutter_linux_gtk.so",
        ENGINE_LIBRARIES[engine], "lib/libWPEInjectedBundle.so",
        "lib/WPEWebProcess", "lib/WPENetworkProcess", "data/flutter_assets/version.json",
    )


REQUIRED = required_files("otzaria_search_engine")  # the bundle the published application ships today


def load_json(raw):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError(f"duplicate JSON key: {key}")
            result[key] = value
        return result
    return json.loads(raw, object_pairs_hook=unique)


def positive(value):
    return type(value) is int and value > 0


def safe_path(value):
    if not isinstance(value, str) or not value or "\\" in value or any(ord(c) < 32 for c in value):
        raise ValueError("invalid archive path")
    while value.startswith("./"):
        value = value[2:]
    path = PurePosixPath(value)
    if path.is_absolute() or not path.parts or ".." in path.parts:
        raise ValueError(f"unsafe archive path: {value}")
    return path.as_posix()


def descriptor(asset):
    if not isinstance(asset, dict) or not positive(asset.get("id")) or not positive(asset.get("size")):
        raise ValueError("release asset lacks an exact ID/size")
    name = safe_path(asset.get("name"))
    if "/" in name or asset.get("state") != "uploaded":
        raise ValueError("release asset is not an uploaded basename")
    digest = asset.get("digest", "")
    if not isinstance(digest, str) or not digest.startswith("sha256:") or not SHA256.fullmatch(digest[7:]):
        raise ValueError(f"release asset has no SHA-256: {name}")
    return {"id": asset["id"], "name": name, "size": asset["size"], "sha256": digest[7:]}


def selection(release, manifest_bytes, architecture):
    if architecture not in ARCHITECTURES:
        raise ValueError(f"unsupported runner architecture: {architecture}")
    platform_arch = ARCHITECTURES[architecture][0]
    if (not isinstance(release, dict) or not positive(release.get("id"))
            or release.get("draft") is not False or release.get("prerelease") is not False
            or not isinstance(release.get("tag_name"), str) or not release["tag_name"]
            or not isinstance(release.get("published_at"), str) or not release["published_at"]
            or not isinstance(release.get("assets"), list)):
        raise ValueError("application release must already be published and stable")
    assets = {}
    for asset in release["assets"]:
        if not isinstance(asset, dict) or not isinstance(asset.get("name"), str) or asset["name"] in assets:
            raise ValueError("invalid or duplicate release asset name")
        assets[asset["name"]] = asset
    manifest_asset = descriptor(assets.get(MANIFEST))
    if (len(manifest_bytes) != manifest_asset["size"]
            or hashlib.sha256(manifest_bytes).hexdigest() != manifest_asset["sha256"]):
        raise ValueError("release manifest bytes differ from their published descriptor")
    manifest = load_json(manifest_bytes)
    if (not isinstance(manifest, dict) or type(manifest.get("schemaVersion")) is not int
            or manifest["schemaVersion"] != 1 or manifest.get("releaseTag") != release["tag_name"]
            or not isinstance(manifest.get("releaseVersion"), str) or not manifest["releaseVersion"]
            or not isinstance(manifest.get("components"), list)):
        raise ValueError("release manifest has the wrong schema or release identity")
    wanted = f"otzaria-linux-deb-{platform_arch}"
    components = [item for item in manifest["components"] if isinstance(item, dict) and item.get("id") == wanted]
    if len(components) != 1:
        raise ValueError(f"release must declare exactly one {wanted} component")
    component = components[0]
    if (component.get("type") != "application" or component.get("origin") != "built"
            or component.get("platform") != "linux" or component.get("architecture") != platform_arch
            or component.get("packageFormat") != "deb" or not isinstance(component.get("assets"), list)
            or len(component["assets"]) != 1):
        raise ValueError("released application component is not a single DEB for this architecture")
    declared = component["assets"][0]
    if (not isinstance(declared, dict) or declared.get("kind") != "single"
            or declared.get("repository") != REPOSITORY or declared.get("releaseTag") != release["tag_name"]
            or not isinstance(declared.get("name"), str)):
        raise ValueError("application component names a different repository/release")
    archive = descriptor(assets.get(declared.get("name")))
    if (not archive["name"].endswith(".deb") or declared.get("size") != archive["size"]
            or type(declared.get("size")) is not int or declared.get("sha256") != archive["sha256"]):
        raise ValueError("DEB component differs from the published release descriptor")
    return {"format": "otzaria-released-app-v1", "repository": REPOSITORY,
            "releaseId": release["id"], "releaseTag": release["tag_name"],
            "releaseVersion": manifest.get("releaseVersion"),
            "targetCommitish": release.get("target_commitish"),
            "architecture": architecture, "releaseManifest": manifest_asset, "asset": archive}


def verify_archive(path, expected):
    if path.stat().st_size != expected["size"]:
        raise ValueError("downloaded DEB has the wrong size")
    sha = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1 << 20), b""):
            sha.update(block)
    if sha.hexdigest() != expected["sha256"]:
        raise ValueError("downloaded DEB has the wrong SHA-256")


def same_binary(recorded, expected):
    """Index reuse follows immutable executable identity, not later manifest edits."""
    if (not isinstance(recorded, dict) or recorded.get("format") != "otzaria-released-app-v1"
            or not positive(recorded.get("releaseId")) or not isinstance(recorded.get("asset"), dict)
            or not positive(recorded["asset"].get("id")) or not positive(recorded["asset"].get("size"))):
        return False
    return all(recorded.get(key) == expected[key] for key in
               ("repository", "releaseId", "releaseTag", "architecture", "asset"))


def verify_live_release(release, selected):
    """Refuse replacement/removal while queued, allowing unrelated metadata additions."""
    if (not isinstance(release, dict) or type(release.get("id")) is not int
            or release["id"] != selected["releaseId"] or release.get("tag_name") != selected["releaseTag"]
            or release.get("draft") is not False or release.get("prerelease") is not False
            or not isinstance(release.get("published_at"), str) or not release["published_at"]
            or not isinstance(release.get("assets"), list)):
        raise ValueError("application release is no longer the pinned published release")
    matches = [asset for asset in release["assets"] if isinstance(asset, dict) and asset.get("name") == selected["asset"]["name"]]
    if len(matches) != 1 or descriptor(matches[0]) != selected["asset"]:
        raise ValueError("published application asset changed after it was pinned")


def validate_elf(path, machine):
    with path.open("rb") as source:
        header = source.read(20)
    if (len(header) != 20 or header[:6] != b"\x7fELF\x02\x01"
            or int.from_bytes(header[18:20], "little") != machine):
        raise ValueError(f"released native file has the wrong ELF architecture: {path.name}")


def extract_application(tar_path, output, architecture):
    """Validate all tar paths, then copy just one complete relocatable app tree."""
    if architecture not in ARCHITECTURES:
        raise ValueError("unsupported application architecture")
    if output.exists() or output.is_symlink():
        raise ValueError("application destination already exists")
    with tarfile.open(tar_path, "r:") as archive:
        members = {}
        for member in archive:
            if member.name in (".", "./") and member.isdir():
                continue
            name = safe_path(member.name)
            if name in members:
                raise ValueError(f"duplicate DEB payload path: {name}")
            members[name] = member
        candidates = []
        for name in members:
            if PurePosixPath(name).name == "otzaria.bin":
                parent = PurePosixPath(name).parent.as_posix()
                for engine in ENGINE_LIBRARIES:
                    if all(f"{parent}/{required}" in members for required in required_files(engine)):
                        candidates.append((parent, engine))
        if len(candidates) != 1:
            raise ValueError("DEB must contain exactly one complete Otzaria application bundle with one search engine")
        application, engine = candidates[0]
        needed = required_files(engine)
        prefix = application + "/"
        selected = {name[len(prefix):]: member for name, member in members.items() if name.startswith(prefix)}
        for name, member in selected.items():
            if not (member.isdir() or member.isfile() or member.issym() or member.islnk()):
                raise ValueError(f"unsupported application entry: {name}")
            if member.mode & 0o7000:
                raise ValueError(f"special mode in application entry: {name}")
            for parent in PurePosixPath(name).parents:
                if str(parent) in selected and not selected[str(parent)].isdir():
                    raise ValueError(f"application parent is not a directory: {parent}")
            if member.issym() or member.islnk():
                if member.issym():
                    target = member.linkname
                    if not target or target.startswith("/") or "\\" in target or any(ord(c) < 32 for c in target):
                        raise ValueError(f"unsafe application symlink: {name}")
                    target = posixpath.normpath(posixpath.join(posixpath.dirname(name), target))
                else:
                    target = safe_path(member.linkname)
                    if not target.startswith(prefix):
                        raise ValueError(f"application hardlink leaves its bundle: {name}")
                    target = target[len(prefix):]
                if target == ".." or target.startswith("../") or target not in selected:
                    raise ValueError(f"application link leaves its bundle or dangles: {name}")
                if member.islnk() and not selected[target].isfile():
                    raise ValueError(f"application hardlink does not name a regular file: {name}")
        for required in needed:
            if not selected[required].isfile():
                raise ValueError(f"required application file is not regular: {required}")
        output.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix=".released-app-", dir=output.parent) as temporary:
            root = Path(temporary) / "app"
            root.mkdir()
            for name, member in selected.items():
                destination = root / name
                destination.parent.mkdir(parents=True, exist_ok=True)
                if member.isdir():
                    destination.mkdir(exist_ok=True)
                elif member.isfile():
                    source = archive.extractfile(member)
                    if source is None:
                        raise ValueError(f"cannot read application file: {name}")
                    with source, destination.open("xb") as target:
                        shutil.copyfileobj(source, target)
                    os.chmod(destination, member.mode & 0o777)
            for name, member in selected.items():
                if member.issym():
                    (root / name).symlink_to(member.linkname)
                elif member.islnk():
                    os.link(root / safe_path(member.linkname)[len(prefix):], root / name)
            for name, member in selected.items():
                if member.issym():
                    try:
                        (root / name).resolve(strict=True).relative_to(root.resolve())
                    except (OSError, RuntimeError, ValueError) as error:
                        raise ValueError(f"unresolvable application symlink: {name}") from error
            for name in ("otzaria", "otzaria.bin", "lib/WPEWebProcess", "lib/WPENetworkProcess"):
                if not (root / name).stat().st_mode & 0o111:
                    raise ValueError(f"released executable lacks execute permission: {name}")
            machine = ARCHITECTURES[architecture][2]
            for name in needed:
                if name not in ("otzaria", "data/flutter_assets/version.json"):
                    validate_elf(root / name, machine)
            for name, member in sorted(selected.items(), key=lambda item: item[0].count("/"), reverse=True):
                if member.isdir():
                    os.chmod(root / name, member.mode & 0o777)
            os.rename(root, output)
    return application


def extract_deb(path, output, selected):
    verify_archive(path, selected["asset"])
    control = subprocess.run(["dpkg-deb", "--field", str(path), "Package", "Version", "Architecture"],
                             check=True, capture_output=True, text=True, timeout=60).stdout
    fields = {}
    for line in control.splitlines():
        key, separator, value = line.partition(":")
        if not separator or key in fields:
            raise ValueError("invalid DEB control identity")
        fields[key] = value.strip()
    if (fields.get("Package") != "otzaria" or not fields.get("Version")
            or fields.get("Architecture") != ARCHITECTURES[selected["architecture"]][1]):
        raise ValueError("DEB control identity/architecture does not match the requested application")
    with tempfile.TemporaryDirectory(prefix="released-deb-") as temporary:
        data = Path(temporary) / "data.tar"
        with data.open("wb") as stream:
            subprocess.run(["dpkg-deb", "--fsys-tarfile", str(path)], stdout=stream,
                           check=True, timeout=180)
        prefix = extract_application(data, output, selected["architecture"])
    return {**selected, "package": fields, "packageApplicationPath": prefix}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("select", "extract"))
    parser.add_argument("--release", required=True, type=Path)
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--arch", required=True, choices=ARCHITECTURES)
    parser.add_argument("--archive", type=Path)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--receipt", type=Path)
    parser.add_argument("--live-release", type=Path)
    args = parser.parse_args()
    try:
        result = selection(load_json(args.release.read_bytes()), args.manifest.read_bytes(), args.arch)
        if args.live_release:
            verify_live_release(load_json(args.live_release.read_bytes()), result)
        if args.action == "extract":
            if args.archive is None or args.out is None:
                parser.error("extract requires --archive and --out")
            result = extract_deb(args.archive, args.out, result)
        text = json.dumps(result, sort_keys=True, indent=2) + "\n"
        if args.receipt:
            args.receipt.write_text(text)
        else:
            print(text, end="")
    except (ValueError, OSError, tarfile.TarError, subprocess.SubprocessError) as error:
        print(f"::error::{error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
