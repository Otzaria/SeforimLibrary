"""Rebuild any registered edition outside the Mikraot Gedolot family with the generator that made it.

fixed-pages/book-engine.json pins one commit of the private repository, by an immutable books-* tag. There the
folder of each generator declares its own editions, so a new book needs an entry in editions.json and a commit
that declares it, and no code here. The request, the public runner and the approval are those of
private_fixed_page_engine; only the workflow differs.

An approved layout is published once, as the release <edition>-<input hash>, before the pull request that pins it.
A later build of the same text finds it there and needs neither a build nor an approval.
"""
import argparse
import json
import os
from pathlib import Path
import shutil
import sqlite3

import private_fixed_page_engine as bridge
from private_fixed_page_engine import EDITIONS_REPO, canonical, file_hash

FAMILY_PREFIX = "mikra-"
# What the interface shows and where the last build is; neither is part of what was built.
OUTSIDE = ("presentation", "releaseAsset", "artifact")


def release_tag(edition, input_hash):
    return f"{edition}-{input_hash}"


def built_part(spec):
    return {key: value for key, value in spec.items() if key not in OUTSIDE}


def wanted(registry, plan, skip=()):
    """The registered editions of this module that the plan says need a build, except those the release may lose."""
    import fixed_pages as fp
    books = {edition for edition in fp.registry_editions(registry) if not edition.startswith(FAMILY_PREFIX)}
    needed = sorted(row["editionId"] for row in plan if row["needsBuild"] and row["editionId"] in books)
    for edition in sorted(set(needed) & set(skip)):
        print(f"::warning::{edition} needs a build, but this release may do without it; it is not requested")
    return [edition for edition in needed if edition not in skip]


def input_hashes(db, registry, editions):
    import fixed_pages as fp
    specs = fp.registry_editions(registry)
    cache, inputs = {}, fp.SourceInputs(db)
    return {edition: fp.input_state(db, specs[edition], cache, inputs)[0] for edition in editions}


def published(edition, input_hash, directory):
    """Download the finished release of exactly these inputs; False if there is none."""
    import fixed_page_release_assets as assets
    tag, name = release_tag(edition, input_hash), f"{edition}.json.zst"
    release = bridge._editions_release(EDITIONS_REPO, tag)
    if release is None or release.get("draft") or release.get("prerelease"):
        return False
    digests = {asset["name"]: asset.get("digest") for asset in release["assets"]}
    manifest_path, target = directory / f"{edition}.manifest.json", directory / name
    for asset, path in (("manifest.json", manifest_path), (name, target)):
        pin = {"repo": EDITIONS_REPO, "tag": tag, "name": asset}
        size = next((a["size"] for a in release["assets"] if a["name"] == asset), None)
        if size is None or not (digests[asset] or "").startswith("sha256:"):
            raise ValueError(f"Release {tag} has no verifiable {asset}")
        assets.download(assets.asset_url(assets.BASE_URL, pin), path,
                        pin | {"bytes": size, "sha256": digests[asset].removeprefix("sha256:")})
    manifest = json.loads(manifest_path.read_text("utf-8"))
    pin, pages = describe(target, edition, input_hash, tag)
    entry = {"editionId": edition, "pageCount": pages} | {key: pin[key] for key in pin if key not in ("repo", "tag")}
    if manifest["tag"] != tag or manifest["editions"] != [entry]:
        raise ValueError(f"The manifest of release {tag} describes another edition")
    print(f"{edition}: these inputs were already built, in {EDITIONS_REPO}@{tag}")
    return True


def prepare(db, registry_path, plan_path, lock_path, work, requester_repo, run_id, head_sha, library_sha, skip=()):
    """Fill `work`: reused/ with the layouts already published, and input/ with a request for the others.

    Returns the request, or None. `work` is made only if some edition needs attention.
    """
    from mikraot_gedolot import export_engine_source, source_connection
    import zstandard
    registry = json.loads(registry_path.read_text("utf-8"))
    plan = json.loads(plan_path.read_text("utf-8"))
    editions = wanted(registry, plan, skip)
    if not editions:
        return None
    planned = {row["editionId"]: row["inputHash"] for row in plan}
    with source_connection(db) as source:
        hashes = input_hashes(source, registry, editions)
    for edition in editions:
        if hashes[edition] != planned[edition]:
            raise ValueError(f"The build plan of {edition} belongs to other inputs than this database")
    reused = work / "reused"
    reused.mkdir(parents=True)
    rest = [edition for edition in editions if not published(edition, hashes[edition], reused)]
    if not rest:
        return None
    engine, rebuild = bridge.read_lock(lock_path)
    if rebuild:
        raise ValueError("book-engine.json has no rebuild list: change the recipe of the edition instead")
    entries = {spec["id"]: spec for spec in registry["editions"]}
    # Only the requested editions: the source of the other books stays here.
    handoff = {"editions": [entries[edition] for edition in rest]}
    directory = work / "input"
    directory.mkdir()
    snapshot = directory / "source.db"
    export_engine_source(db, handoff, snapshot)
    try:
        with snapshot.open("rb") as src, (directory / "source.db.zst").open("wb") as dest:
            zstandard.ZstdCompressor(level=9).copy_stream(src, dest)
    finally:
        snapshot.unlink(missing_ok=True)
    (directory / "registry.json").write_bytes(canonical(handoff) + b"\n")
    request = {
        "protocolVersion": 1, "mode": "book", "engine": engine, "libraryCommit": library_sha,
        "requester": {"repo": requester_repo, "runId": run_id, "headSha": head_sha},
        "editions": rest, "inputHashes": {edition: hashes[edition] for edition in rest},
        "source": {"file": "source.db.zst", "sha256": file_hash(directory / "source.db.zst"),
                   "registrySha256": file_hash(directory / "registry.json")},
    }
    request["requestId"] = bridge.request_id(request)
    bridge.validate_request(request)
    (directory / "request.json").write_bytes(canonical(request) + b"\n")
    return request


def reviewed(candidate, request, registry):
    """Check an unpacked approved bundle again, byte for byte, against its receipt and the registry."""
    bridge.validate_request(request)
    receipt = json.loads((candidate / "approved-receipt.json").read_text("utf-8"))
    files = receipt["files"]
    present = {path.relative_to(candidate).as_posix() for path in candidate.rglob("*") if path.is_file()}
    if (receipt.get("requestId") != request["requestId"] or present != set(files) | {"approved-receipt.json"}
            or any(file_hash(candidate / name) != digest for name, digest in files.items())):
        raise ValueError("The approved bundle changed before its import")
    if set(files) != {"registry.json", "LICENSE"} | {f"{edition}.json.zst" for edition in request["editions"]}:
        raise ValueError("The approved bundle holds unexpected files")
    specs = {spec["id"]: spec for spec in json.loads((candidate / "registry.json").read_text("utf-8"))["editions"]}
    for edition in request["editions"]:
        if built_part(specs[edition]) != built_part(registry[edition]):
            raise ValueError(f"The registry entry of {edition} changed after its build was requested")
    return receipt


def describe(path, edition, input_hash, tag):
    """The registry pin of an artifact, and its number of pages."""
    import fixed_pages as fp
    with path.open("rb") as stream:
        decoded, _ = bridge.decoded_digest(stream)
    artifact, sha = fp.read_artifact(path, None, decoded)
    if artifact.get("editionId") != edition or artifact.get("inputHash") != input_hash:
        raise ValueError(f"The artifact of {edition} belongs to another edition or to other inputs")
    pin = {"repo": EDITIONS_REPO, "tag": tag, "name": f"{edition}.json.zst", "sha256": sha,
           "bytes": path.stat().st_size, "decodedSha256": decoded, "inputHash": input_hash}
    return pin, len(artifact["pages"])


def import_books(db_path, registry_path, work, report_path):
    """Import every finished edition into the release database, and stage the new releases and pins."""
    import fixed_pages as fp
    registry = json.loads(registry_path.read_text("utf-8"))
    entries = fp.registry_editions(registry)
    artifacts, origins = {}, {}
    for path in sorted((work / "reused").glob("*.json.zst")):
        artifacts[path.name.removesuffix(".json.zst")] = path
    receipt, candidate = None, work / "reviewed"
    if (work / "input/request.json").is_file():
        request = json.loads((work / "input/request.json").read_text("utf-8"))
        receipt = reviewed(candidate, request, entries)
        origin = {"kind": "reviewed-request", "requestId": request["requestId"], "engine": request["engine"],
                  "approvalReceiptSha256": file_hash(candidate / "approved-receipt.json")}
        for edition in request["editions"]:
            artifacts[edition], origins[edition] = candidate / f"{edition}.json.zst", origin
    if not artifacts:
        raise ValueError("There is no finished edition to import")
    ready = work / "artifacts"
    ready.mkdir()
    db = sqlite3.connect(db_path.resolve().as_uri() + "?mode=rw", uri=True)
    try:
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("BEGIN IMMEDIATE")
        # Contract 3 signs the text, so a source that changed during the review no longer fits the artifact.
        hashes = input_hashes(db, registry, artifacts)
        pins, pages = {}, {}
        for edition, path in artifacts.items():
            pins[edition], pages[edition] = describe(path, edition, hashes[edition], release_tag(edition, hashes[edition]))
            shutil.copyfile(path, ready / path.name)
        if receipt is not None:
            bridge.check_small_change(receipt, entries, pins)
        merged = {"editions": [spec | {"releaseAsset": pins[spec["id"]]} if spec["id"] in pins else spec
                               for spec in registry["editions"]]}
        report = fp.sync(db, merged, registry_path.parent, artifact_dir=ready)
        # The family may still wait for its own build; it is requested after this step.
        left = [row["editionId"] for row in report if row["needsBuild"] and row["editionId"] in pins]
        if left:
            raise ValueError(f"The import left {', '.join(left)} incomplete")
        db.commit()
    except BaseException:
        db.rollback()
        raise
    finally:
        db.close()
    for edition, origin in origins.items():
        tag = pins[edition]["tag"]
        files = {"LICENSE": (candidate / "LICENSE").read_bytes()}
        manifest = bridge.release_manifest(tag, origin, {edition: pins[edition]}, pages, files) | {"family": edition}
        bridge.write_release(work / "releases" / tag, {f"{edition}.json.zst": artifacts[edition]} | files, manifest)
    (work / "pins.json").write_bytes(canonical(pins) + b"\n")
    report_path.write_bytes(canonical(report) + b"\n")
    return pins


def publish(work):
    """Publish each staged release, once and unchanged."""
    for staging in sorted((work / "releases").glob("*")):
        print(bridge.publish_release(staging, EDITIONS_REPO, staging.name))


def adopt(root, pins):
    """Pin the imported editions in editions.json; nothing else of their entries changes."""
    import fixed_pages as fp
    path = root / "editions.json"
    registry = json.loads(path.read_text("utf-8"))
    missing = set(pins) - set(fp.registry_editions(registry))
    if missing:
        raise ValueError(f"editions.json does not register {', '.join(sorted(missing))}")
    for spec in registry["editions"]:
        if spec["id"] in pins:
            spec["releaseAsset"] = pins[spec["id"]]
    fp.registry_editions(registry)
    path.write_bytes(canonical(registry) + b"\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("prepare")
    for name in ("db", "registry", "plan", "lock", "work"):
        p.add_argument(f"--{name}", required=True, type=Path)
    p.add_argument("--repo", default="Otzaria/SeforimLibrary")
    p.add_argument("--run-id", type=int, default=int(os.environ.get("GITHUB_RUN_ID", "0")))
    p.add_argument("--head-sha", required=True)
    p.add_argument("--library-sha", required=True)
    p.add_argument("--skip", default="", help="Comma-separated editions that this release may lose")
    p = sub.add_parser("import", help="Import the reused and the approved editions, and stage their releases")
    for name in ("db", "registry", "work", "report"):
        p.add_argument(f"--{name}", required=True, type=Path)
    p = sub.add_parser("publish")
    p.add_argument("--work", required=True, type=Path)
    p = sub.add_parser("adopt", help="Pin the imported editions in <root>/editions.json")
    for name in ("root", "work"):
        p.add_argument(f"--{name}", required=True, type=Path)
    args = parser.parse_args()
    if args.command == "prepare":
        request = prepare(args.db, args.registry, args.plan, args.lock, args.work, args.repo, args.run_id,
                          args.head_sha, args.library_sha, {name.strip() for name in args.skip.split(",")} - {""})
        with open(os.environ.get("GITHUB_OUTPUT", os.devnull), "a", encoding="utf-8") as out:
            out.write(f"required={'true' if request else 'false'}\n")
            out.write(f"pending={'true' if args.work.exists() else 'false'}\n")
            if request:
                out.write(f"request_id={request['requestId']}\n")
    elif args.command == "import":
        print(canonical(import_books(args.db, args.registry, args.work, args.report)).decode("utf-8"))
    elif args.command == "publish":
        publish(args.work)
    else:
        adopt(args.root, json.loads((args.work / "pins.json").read_text("utf-8")))


if __name__ == "__main__":
    main()
