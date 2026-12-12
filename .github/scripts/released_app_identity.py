#!/usr/bin/env python3
"""Inspect released application bytes and locked source metadata without building.

The release asset is the application identity. Source metadata supplies compatibility
expectations which the running application's version and freshly emitted index must
confirm; it is never substituted for the published executable.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import tarfile
import tomllib

import yaml

from app_index_identity import engine_const
from released_app_bundle import load_json, positive, safe_path

ENGINE = "otzaria_search_engine"
ENGINE_FILES = ("rust/src/api/search_engine.rs", "rust/Cargo.toml")
SHA = re.compile(r"[0-9a-f]{40}")
SHA256 = re.compile(r"[0-9a-f]{64}")
VERSION = re.compile(r"[0-9]+\.[0-9]+\.[0-9]+(?:[-+][0-9A-Za-z.+-]+)?")


class UniqueLoader(yaml.SafeLoader):
    pass


def unique_mapping(loader, node, deep=False):
    result = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if key in result:
            raise ValueError(f"duplicate YAML key: {key}")
        result[key] = loader.construct_object(value_node, deep=deep)
    return result


UniqueLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, unique_mapping)


def source_plan(source):
    pubspec = yaml.load((source / "pubspec.yaml").read_text(), Loader=UniqueLoader)
    lock = yaml.load((source / "pubspec.lock").read_text(), Loader=UniqueLoader)
    version = pubspec.get("version") if isinstance(pubspec, dict) else None
    if not isinstance(version, str) or not VERSION.fullmatch(version):
        raise ValueError("released source pubspec.yaml has no exact application version")
    packages = lock.get("packages") if isinstance(lock, dict) else None
    package = packages.get(ENGINE) if isinstance(packages, dict) else None
    if not isinstance(package, dict) or not isinstance(package.get("description"), dict):
        raise ValueError("released source lock does not resolve the search engine")
    engine_version = package.get("version")
    if not isinstance(engine_version, str) or not VERSION.fullmatch(engine_version):
        raise ValueError("released source lock has no exact engine package version")
    desc = package["description"]
    engine = {"source": package.get("source"), "packageVersion": engine_version}
    if engine["source"] == "hosted":
        digest = desc.get("sha256")
        url = desc.get("url")
        if (desc.get("name") != ENGINE or not isinstance(url, str) or url.rstrip("/") != "https://pub.dev"
                or not isinstance(digest, str) or not SHA256.fullmatch(digest)):
            raise ValueError("hosted engine must have an exact pub.dev archive SHA-256")
        engine.update(archiveUrl=f"https://pub.dev/api/archives/{ENGINE}-{engine_version}.tar.gz",
                      archiveSha256=digest)
    elif engine["source"] == "git":
        url = desc.get("url")
        repository = url.removesuffix(".git").rstrip("/") if isinstance(url, str) else None
        commit = desc.get("resolved-ref")
        path = desc.get("path", ".")
        if (repository != "https://github.com/Otzaria/otzaria_search_engine"
                or not isinstance(commit, str) or not SHA.fullmatch(commit)):
            raise ValueError("git engine must pin an exact Otzaria search-engine commit")
        engine.update(repository=repository, commit=commit, path="" if path == "." else safe_path(path))
    else:
        raise ValueError("released engine must have a hosted digest or a resolved git commit")
    constants = (source / "lib/data/constants/database_constants.dart").read_text()
    readable = re.search(r"static const int readableDbSchemaVersion = ([0-9]+);", constants)
    if not readable or int(readable.group(1)) < 1:
        raise ValueError("released source states no readable DB schema")
    flutter = pubspec.get("flutter", {})
    assets = (flutter.get("assets") or []) if isinstance(flutter, dict) else []
    if not isinstance(assets, list):
        raise ValueError("released source declares an invalid Flutter asset list")
    declares_semantic = any(isinstance(path, str) and path.startswith("assets/semantic/") for path in assets)
    return {"appVersion": version, "readableDbSchemaVersion": int(readable.group(1)),
            "lineContentCodec": (source / "lib/migration/database/line_content_codec.dart").is_file(),
            "declaresSemanticAssets": declares_semantic,
            "engine": engine}


def engine_sources(plan, archive=None, git_root=None):
    engine = plan["engine"]
    if engine["source"] == "hosted":
        if archive is None or git_root is not None:
            raise ValueError("hosted engine requires its locked archive only")
        digest = hashlib.sha256()
        with archive.open("rb") as stream:
            for block in iter(lambda: stream.read(1 << 20), b""):
                digest.update(block)
        if digest.hexdigest() != engine["archiveSha256"]:
            raise ValueError("engine archive differs from the released source lock")
        with tarfile.open(archive, "r:gz") as stream:
            members = {}
            for member in stream:
                if member.name in (".", "./") and member.isdir():
                    continue
                name = safe_path(member.name)
                if name in ENGINE_FILES:
                    if name in members or not member.isfile() or member.size > 8 * 1024 * 1024:
                        raise ValueError("engine archive has an ambiguous or invalid source file")
                    members[name] = member
            if set(members) != set(ENGINE_FILES):
                raise ValueError("engine archive lacks its schema source or Cargo manifest")
            return {name: stream.extractfile(member).read().decode("utf-8") for name, member in members.items()}
    if git_root is None or archive is not None:
        raise ValueError("git engine requires its exact locked checkout only")
    actual = subprocess.run(["git", "-C", str(git_root), "rev-parse", "HEAD"],
                            check=True, capture_output=True, text=True, timeout=30).stdout.strip()
    if actual != engine["commit"]:
        raise ValueError("engine checkout differs from the released source lock")
    prefix = engine["path"] + "/" if engine["path"] else ""
    return {name: subprocess.run(["git", "-C", str(git_root), "show", f"{actual}:{prefix}{name}"],
                                 check=True, capture_output=True, text=True, timeout=30).stdout
            for name in ENGINE_FILES}


def semantic_models(bundle):
    semantic = bundle / "data/flutter_assets/assets/semantic"
    models = {}

    def model_identity(value):
        if (not isinstance(value, dict) or not isinstance(value.get("family_id"), str) or not value["family_id"]
                or not positive(value.get("chunking_identity")) or value["chunking_identity"] >= 1 << 64):
            raise ValueError("released semantic model lacks a valid family or chunking identity")
        return {"familyId": value["family_id"], "chunkingIdentity": str(value["chunking_identity"])}

    for model in sorted(semantic.glob("*/model.json")):
        models[model.parent.name] = model_identity(load_json(model.read_bytes()))
    required = [name for name in ("meivin-qa491-onnx", "meivin-qa491-windows-onnx") if name in models]
    catalog = semantic / "catalog.json"
    if catalog.exists():
        value = load_json(catalog.read_bytes())
        if not isinstance(value, dict) or not isinstance(value.get("profiles"), list):
            raise ValueError("released semantic catalog has no profiles")
        for profile in value["profiles"]:
            if (not isinstance(profile, dict) or not isinstance(profile.get("id"), str) or not profile["id"]
                    or not isinstance(profile.get("identityJson"), str)
                    or not isinstance(profile.get("vectorReleasePrefix"), str) or not profile["vectorReleasePrefix"]):
                raise ValueError("released semantic catalog has an invalid profile")
            name = profile["id"]
            identity = model_identity(load_json(profile["identityJson"]))
            if name in models and models[name] != identity:
                raise ValueError("released semantic catalog disagrees with its model identity")
            models[name] = {**identity, "releasePrefix": profile["vectorReleasePrefix"]}
            if name not in required:
                required.append(name)
    return models, required


def identity(plan, sources, bundle, info, source_sha):
    if not SHA.fullmatch(source_sha):
        raise ValueError("released source identity must be an exact commit SHA")
    runtime = info.get("app") if isinstance(info, dict) else None
    if (not isinstance(runtime, dict) or info.get("topic") != "app" or runtime.get("platform") != "linux"
            or runtime.get("fullVersion") != plan["appVersion"]):
        raise ValueError("released application's runtime version differs from its pinned source")
    commit = runtime.get("buildCommit")
    if commit is not None and (not isinstance(commit, str) or not re.fullmatch(r"[0-9a-f]{7,40}", commit)
                               or not source_sha.startswith(commit)):
        raise ValueError("released application's reported build commit differs from its pinned source")
    native_version = tomllib.loads(sources["rust/Cargo.toml"]).get("package", {}).get("version")
    if not isinstance(native_version, str) or not VERSION.fullmatch(native_version):
        raise ValueError("locked native engine Cargo manifest has no exact version")
    code = sources["rust/src/api/search_engine.rs"]
    index_format = engine_const(code, "INDEX_FORMAT")
    schema = engine_const(code, "INDEX_SCHEMA_VERSION")
    if not index_format or not (schema or "").isdigit() or int(schema) < 1:
        raise ValueError("locked engine declares no index format/schema")
    optional = {}
    for key, name in (("minReadableSchemaVersion", "MIN_READABLE_SCHEMA_VERSION"),
                      ("lineTextVersion", "LINE_TEXT_VERSION")):
        value = engine_const(code, name)
        if value is not None and (not value.isdigit() or int(value) < 1):
            raise ValueError(f"locked engine declares an invalid {name}")
        optional[key] = int(value) if value is not None else None
    models, required = semantic_models(bundle)
    if plan.get("declaresSemanticAssets") and not models:
        raise ValueError("released application declares semantic assets but its bundle contains no model identities")
    return {"indexFormat": index_format, "indexSchemaVersion": int(schema), **optional,
            "appVersion": runtime["fullVersion"], "searchEngineVersion": native_version,
            "semanticModels": models, "requiredSemanticModels": required,
            "readableDbSchemaVersion": plan["readableDbSchemaVersion"], "lineContentCodec": plan["lineContentCodec"],
            "sourceExpectation": {"sha": source_sha, "engine": plan["engine"]},
            "runtimeApp": {key: runtime[key] for key in ("version", "buildNumber", "fullVersion", "buildCommit") if key in runtime}}


def verify_index(expected, actual):
    if not isinstance(actual, dict):
        raise ValueError("generated index has no metadata object")
    pairs = (("format", "indexFormat"), ("schema_version", "indexSchemaVersion"),
             ("engine_version", "searchEngineVersion"), ("line_text_version", "lineTextVersion"))
    for observed, wanted in pairs:
        value = actual.get(observed)
        if value != expected.get(wanted) or type(value) is not type(expected.get(wanted)):
            raise ValueError(f"generated index {observed} differs from the released engine expectation")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    plan_cmd = sub.add_parser("plan")
    plan_cmd.add_argument("--source", type=Path, required=True)
    inspect = sub.add_parser("inspect")
    inspect.add_argument("--source", type=Path, required=True)
    inspect.add_argument("--source-sha", required=True)
    inspect.add_argument("--engine-archive", type=Path)
    inspect.add_argument("--engine-git", type=Path)
    inspect.add_argument("--bundle", type=Path, required=True)
    inspect.add_argument("--runtime-info", type=Path, required=True)
    verify = sub.add_parser("verify-index")
    verify.add_argument("--identity", type=Path, required=True)
    verify.add_argument("--metadata", type=Path, required=True)
    args = parser.parse_args()
    try:
        if args.action == "verify-index":
            verify_index(load_json(args.identity.read_bytes()), load_json(args.metadata.read_bytes()))
            print("generated index matches the released application engine")
            return 0
        plan = source_plan(args.source)
        value = plan if args.action == "plan" else identity(
            plan, engine_sources(plan, args.engine_archive, args.engine_git), args.bundle,
            load_json(args.runtime_info.read_bytes()), args.source_sha)
        print(json.dumps(value, sort_keys=True, indent=2))
    except (ValueError, OSError, yaml.YAMLError, tarfile.TarError, subprocess.SubprocessError) as error:
        print(f"::error::{error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
