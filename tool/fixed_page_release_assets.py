"""Fetch the release assets an edition registry pins, for fixed_pages.py --release-dir.

Each asset is checked against its pinned size and SHA-256 before it is kept. An edition whose
pinned inputHash differs from the database's current input state is not fetched: the importer
then reports it as needsBuild, exactly like a stale artifact in the registry.
"""
import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import time
import urllib.error
import urllib.parse
import urllib.request

import fixed_pages as fp

BASE_URL = "https://github.com"


def asset_url(base_url, pin):
    tag = urllib.parse.quote(pin["tag"], safe="")
    return f"{base_url.rstrip('/')}/{pin['repo']}/releases/download/{tag}/{pin['name']}"


def file_sha256(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def download(url, destination, pin, attempts=3):
    """Keep the asset only if it has exactly the pinned bytes; a missing asset is an error."""
    partial = destination.with_name(destination.name + ".partial")
    for attempt in range(1, attempts + 1):
        try:
            hasher, size = hashlib.sha256(), 0
            with urllib.request.urlopen(url, timeout=120) as response, partial.open("wb") as output:
                while block := response.read(1024 * 1024):
                    size += len(block)
                    if size > pin["bytes"]:
                        raise ValueError(f"Release asset {pin['name']} is larger than its pinned {pin['bytes']} bytes")
                    hasher.update(block)
                    output.write(block)
            if size != pin["bytes"]:
                raise ValueError(f"Release asset {pin['name']} has {size} bytes, not its pinned {pin['bytes']}")
            if hasher.hexdigest() != pin["sha256"]:
                raise ValueError(f"Release asset {pin['name']} differs from its pinned SHA-256")
            os.replace(partial, destination)
            return
        except urllib.error.HTTPError as error:
            partial.unlink(missing_ok=True)
            if error.code == 404:
                raise ValueError(f"Release asset {pin['repo']}@{pin['tag']}/{pin['name']} is missing") from error
            if attempt == attempts or (error.code < 500 and error.code != 429):
                raise
        except urllib.error.URLError as error:
            partial.unlink(missing_ok=True)
            if isinstance(error.reason, FileNotFoundError):
                raise ValueError(f"Release asset {pin['repo']}@{pin['tag']}/{pin['name']} is missing") from error
            if attempt == attempts:
                raise
        except (TimeoutError, ConnectionError):
            partial.unlink(missing_ok=True)
            if attempt == attempts:
                raise
        except BaseException:
            partial.unlink(missing_ok=True)
            raise
        time.sleep(5 * attempt)


def current_states(db_path, specs):
    """{edition: current input state, or None when it cannot be computed (a missing source book)}."""
    states = {}
    uri = Path(db_path).resolve().as_uri() + "?mode=ro"
    with contextlib.closing(sqlite3.connect(uri, uri=True)) as db:
        stamp = db.execute("SELECT value FROM schema_meta WHERE key='db_schema_version'").fetchone()
        if stamp is None or not str(stamp[0]).isdecimal() or int(stamp[0]) != fp.SCHEMA["version"]:
            # The importer leaves an older library untouched, and rejects an unknown one itself.
            return {edition: None for edition in specs}
        db.execute("BEGIN")
        cache, inputs = {}, fp.SourceInputs(db)
        for edition, spec in specs.items():
            try:
                states[edition] = fp.input_state(db, spec, cache, inputs)[0]
            except ValueError as error:
                print(f"::notice::{edition}: {error}; its release asset is not fetched")
                states[edition] = None
    return states


def fetch(registry, output, db_path=None, artifact_dir=None, base_url=BASE_URL):
    specs = fp.registry_editions(registry)
    pinned = {edition: pin for edition, spec in specs.items() if (pin := fp.release_asset_pin(spec)) is not None}
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    states = current_states(db_path, {k: specs[k] for k in pinned}) if db_path is not None and pinned else {}
    report = []
    for edition, pin in pinned.items():
        entry = {"editionId": edition, "repo": pin["repo"], "tag": pin["tag"], "name": pin["name"]}
        if artifact_dir is not None and any(
                (Path(artifact_dir) / f"{edition}{suffix}").exists() for suffix in (".json", ".json.zst")):
            entry["status"] = "provided-by-artifact-dir"
        elif db_path is not None and states.get(edition) != pin["inputHash"]:
            entry["status"] = "stale"
            print(f"::notice::{edition}: pinned asset {pin['tag']}/{pin['name']} was built for other inputs; "
                  "the edition needs a build")
        else:
            destination = output / pin["name"]
            if (destination.is_file() and destination.stat().st_size == pin["bytes"]
                    and file_sha256(destination) == pin["sha256"]):
                entry["status"] = "present"
            else:
                download(asset_url(base_url, pin), destination, pin)
                entry["status"] = "fetched"
        report.append(entry)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("fetch", help="Download and verify the pinned release assets")
    p.add_argument("--registry", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--db", type=Path, help="Skip assets built for other inputs than this database's")
    p.add_argument("--artifact-dir", type=Path, help="Skip editions this artifact directory already provides")
    p.add_argument("--base-url", default=os.environ.get("FIXED_PAGE_RELEASE_BASE_URL") or BASE_URL,
                   help="Release download host; tests point it at a local fixture")
    args = parser.parse_args()
    registry = json.loads(args.registry.read_text(encoding="utf-8"))
    report = fetch(registry, args.output, args.db, args.artifact_dir, args.base_url)
    print(json.dumps(report, ensure_ascii=False))


if __name__ == "__main__":
    main()
