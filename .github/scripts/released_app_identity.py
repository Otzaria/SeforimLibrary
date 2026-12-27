#!/usr/bin/env python3
"""Inspect released application bytes and locked source metadata without building.

The release asset is the application identity. Source metadata supplies compatibility
expectations which the running application's version and freshly emitted index must
confirm; it is never substituted for the published executable.

The search engine is the otzaria_search package the application's pubspec.lock resolves: its
library index is in <index>/library, and its Dart source names the index format and schema.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import re
import subprocess
import sys

import yaml

from released_app_bundle import load_json, positive, safe_path

ENGINE = "otzaria_search"
ENGINE_REPOSITORY = "https://github.com/Otzaria/SeforimSearchEngine"
# The engine's source files that state its version and index format.
ENGINE_FILES = ("lib/index_format.dart", "pubspec.yaml")
# A schema name reaches logs, JSON and shell variables: one plain token.
SCHEMA_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
INDEX_OPTIONS = ("positions", "keepMarks", "textParts")
SHA = re.compile(r"[0-9a-f]{40}")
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
        raise ValueError(f"released source lock does not resolve {ENGINE}, the engine this index is built with")
    engine_version = package.get("version")
    if not isinstance(engine_version, str) or not VERSION.fullmatch(engine_version):
        raise ValueError("released source lock has no exact engine package version")
    desc = package["description"]
    if package.get("source") != "git":
        raise ValueError("released engine must have a resolved git commit")
    url = desc.get("url")
    repository = url.removesuffix(".git").rstrip("/") if isinstance(url, str) else None
    commit = desc.get("resolved-ref")
    path = desc.get("path", ".")
    if repository != ENGINE_REPOSITORY or not isinstance(commit, str) or not SHA.fullmatch(commit):
        raise ValueError("git engine must pin an exact Otzaria search-engine commit")
    engine = {"package": ENGINE, "source": "git", "packageVersion": engine_version,
              "repository": repository, "commit": commit, "path": "" if path == "." else safe_path(path)}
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


def engine_sources(plan, git_root):
    engine = plan["engine"]
    actual = subprocess.run(["git", "-C", str(git_root), "rev-parse", "HEAD"],
                            check=True, capture_output=True, text=True, timeout=30).stdout.strip()
    if actual != engine["commit"]:
        raise ValueError("engine checkout differs from the released source lock")
    prefix = engine["path"] + "/" if engine["path"] else ""
    return {name: subprocess.run(["git", "-C", str(git_root), "show", f"{actual}:{prefix}{name}"],
                                 check=True, capture_output=True, text=True, timeout=30).stdout
            for name in ENGINE_FILES}


def dart_const(source, name):
    """A `const String <name> = '<value>';` of the engine package."""
    match = re.search(rf"""^const String {name} = (['"])([^'"\\$]+)\1;""", source, re.M)
    return match.group(2) if match else None


def index_format(source):
    """(format, schema) that the engine's lib/index_format.dart states, or None."""
    stated = dart_const(source, "indexFormat"), dart_const(source, "indexSchemaVersion")
    return stated if all(value and SCHEMA_NAME.fullmatch(value) for value in stated) else None


def engine_identity(plan, sources):
    """The version and index format the locked engine source states."""
    package = yaml.load(sources["pubspec.yaml"], Loader=UniqueLoader)
    version = package.get("version") if isinstance(package, dict) else None
    if version != plan["engine"]["packageVersion"]:
        raise ValueError("locked search engine package states another version than the released source lock")
    stated = index_format(sources["lib/index_format.dart"])
    if stated is None:
        raise ValueError("locked engine declares no index format/schema")
    # lineTextVersion: the engine states none; the application's own index metadata may (confirm_index).
    return {"searchEngineVersion": version, "indexFormat": stated[0], "indexSchemaVersion": stated[1],
            "minReadableSchemaVersion": None, "lineTextVersion": None}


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
    # The engine installs only the catalog's families; any other bundled model needs no vectors.
    required = []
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
    engine = engine_identity(plan, sources)
    models, required = semantic_models(bundle)
    if plan.get("declaresSemanticAssets") and not models:
        raise ValueError("released application declares semantic assets but its bundle contains no model identities")
    return {"searchEngine": ENGINE, **engine, "appVersion": runtime["fullVersion"],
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


def library_payload(index):
    """The payload of <index>/library, refused by the rule the application's needsBuild applies."""
    for name in ("meta.json", ".managed.json", "user"):
        if (index / name).exists():
            raise ValueError(f"the index of {ENGINE} must not hold {name} at its root")
    meta = load_json((index / "library/meta.json").read_bytes())
    raw = meta.get("payload") if isinstance(meta, dict) else None
    payload = load_json(raw) if isinstance(raw, str) and raw else None
    if not isinstance(payload, dict) or not positive(payload.get("lines")) or "chunk_keys" in payload:
        raise ValueError("the library index is not a completed build")
    if not isinstance(meta.get("segments"), list) or not meta["segments"]:
        raise ValueError("the library index holds no segment")
    return payload


def confirm_index(expected, actual, index):
    """The identity the freshly built index confirms: what the provenance records."""
    if expected.get("searchEngine") != ENGINE:
        raise ValueError(f"the released engine expectation is not {ENGINE}'s")
    if not isinstance(actual, dict):
        raise ValueError("generated index has no metadata object")
    line_text = actual.get("line_text_version")
    if line_text is not None and not positive(line_text):
        raise ValueError("generated index line_text_version is neither absent nor a positive integer")
    confirmed = {**expected, "lineTextVersion": line_text}
    verify_index(confirmed, actual)
    options = actual.get("options")
    if not isinstance(options, dict) or any(type(options.get(key)) is not bool for key in INDEX_OPTIONS):
        raise ValueError(f"generated index states no options ({', '.join(INDEX_OPTIONS)})")
    payload = library_payload(index)
    if options["textParts"] and payload.get("note_layout") != "otzaria":
        raise ValueError("the library index has lines of parts without Otzaria's note layout")
    return confirmed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    plan_cmd = sub.add_parser("plan")
    plan_cmd.add_argument("--source", type=Path, required=True)
    inspect = sub.add_parser("inspect")
    inspect.add_argument("--source", type=Path, required=True)
    inspect.add_argument("--source-sha", required=True)
    inspect.add_argument("--engine-git", type=Path, required=True)
    inspect.add_argument("--bundle", type=Path, required=True)
    inspect.add_argument("--runtime-info", type=Path, required=True)
    verify = sub.add_parser("verify-index")
    verify.add_argument("--identity", type=Path, required=True)
    verify.add_argument("--metadata", type=Path, required=True,
                        help="<index>/otzaria_index_meta.json; its directory is the index")
    args = parser.parse_args()
    try:
        if args.action == "verify-index":
            confirmed = confirm_index(load_json(args.identity.read_bytes()), load_json(args.metadata.read_bytes()),
                                      args.metadata.parent)
            print("generated index matches the released application engine", file=sys.stderr)
            print(json.dumps(confirmed, sort_keys=True, indent=2))
            return 0
        plan = source_plan(args.source)
        value = plan if args.action == "plan" else identity(
            plan, engine_sources(plan, args.engine_git), args.bundle,
            load_json(args.runtime_info.read_bytes()), args.source_sha)
        print(json.dumps(value, sort_keys=True, indent=2))
    except (ValueError, OSError, yaml.YAMLError, subprocess.SubprocessError) as error:
        print(f"::error::{error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
