#!/usr/bin/env python3
"""Automatic post-Dump checkpoint: a run whose Phase1 inputs did not change skips Generate and Dump (#183).

  phase1_checkpoint.py save      right after "Dump lines snapshot for the linker"; never fails the job
  phase1_checkpoint.py restore   right after "Auto-discover prior releases"; writes restored= and
                                 release_tag= outputs, and SNAPSHOT_ZST_SHA256 + ALLOCATOR_SEED_* env

The same six files phase1_recovery.py restores by hand (FILES), kept on the runner's disk under
${XDG_CACHE_HOME:-~/.cache}/seforimlibrary/stage-checkpoints/phase1/current, never in the tmpfs
build/. A save copies them into a staging directory, records every name, size and sha256 in
READY.json, and only then renames the directory into place. There is exactly one checkpoint: a
save discards the previous one before it writes (the disk never holds two), and a published build
keeps its checkpoint until the next save replaces it, so a later run with the same inputs (a
re-dispatched saga) can still adopt it.

The manual recovery trusts a reviewed record committed to the repository. Here the runner wrote
and hashed the bytes itself, so READY.json is the record; everything else stays fail-closed, but
towards the ordinary path instead of a stop. A key difference, a newer release, a replaced seed, a
byte that no longer hashes, a tmpfs without the Phase-2 reserve or any error is one explicit line,
build/ is left empty and Generate runs. A save never fails the build: no room above the 20 GiB
guest reserve or the 40 GiB reserve on the Windows volume behind the WSL disk is a warning.

The key is everything Phase1's bytes follow from, never the run or the workflow commit:
source_commit; every pinned input (Sefaria, Otzaria, ForDB, private books, fixed-page editions,
the runner); the acronymizer; db_version and the allocator seed tag, whose asset digest is checked
against the releases exactly as the manual recovery does; the text of every step from heap
bridling to the Dump (comment lines aside), with every .pipeline-control file those steps run except
the measurement wrapper (NOT_RECIPE_SCRIPTS); the JDK, zstd and ~/.gradle/gradle.properties.
-PreleaseName only names build/release_info.txt today, which nothing downstream reads; the build's
tag is adopted all the same, so restored bytes never ship under a tag they were not generated for.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
from contextlib import closing
from pathlib import Path
import re
import shutil
import signal
import sqlite3
import stat
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
import phase1_recovery as recovery  # noqa: E402
from phase1_recovery import FILES, GIB, Refused, need  # noqa: E402

FORMAT = "otzaria-phase1-checkpoint-v1"
# A restore copies ~12.4 GiB (run 50677581451: DB ~9.3, buildstate 1.46, snapshot 1.41 GiB),
# a save the same; both take minutes. Past this the ordinary path is the faster one.
DEADLINE = 15 * 60
STAGE = ".phase1-checkpoint-incomplete"
WORKFLOW = Path(".github/workflows/manual-generate-release.yml")
RECIPE_FIRST = "Bridle daemon heaps + generator forks for the 16 GB runner"
RECIPE_LAST = "Dump lines snapshot for the linker"
# Steps inside that range that cannot change Phase1's bytes; every other step there,
# including any added later, is part of the recipe by default.
NOT_RECIPE = {
    "Auto-discover prior releases",  # its db_version and seed tag are bound in the key
    "Restore the automatic Phase1 checkpoint",
    "Compute release tag (v<dbVersion>-<timestamp>)",  # the checkpoint's own tag is adopted
    "Restore verified Phase1 backup",  # the manual mode never saves
    "Restore exact acronymizer for Phase1 QA",
    "Prefetch patch-fan anchor DBs (background)",  # feeds the patch fan only
}
# Scripts those steps run that cannot change Phase1's bytes. step_metrics.py runs the command it
# is given unchanged and returns its exit status; it adds only a -Xlog:gc file under $RUNNER_TEMP
# (test_step_metrics.py pins that), and the step text still binds the command and the wrapping.
# input_cache.py is not here: on a hit it alone verifies the archive it hands out.
NOT_RECIPE_SCRIPTS = {".github/scripts/step_metrics.py"}
# Every dispatch input Generate or Dump can read. Left out on purpose: the saga ids and the
# correlation id (callback only), prerelease and the fixed-page regression allowance (publish
# only), relink_recovery_run_id (Phase-2 only) and phase1_recovery (its own mode).
INPUTS = ("runner_selection", "sefaria_tag", "sefaria_release_metadata_sha256", "sefaria_archive_sha256",
          "otzaria_tag", "otzaria_asset_sha256", "expected_links_commit", "otzaria_target_commit",
          "fordb_tag", "fordb_archive_sha256", "private_repo", "private_tag", "private_asset_sha256",
          "fixed_page_editions_repo", "fixed_page_editions_tag", "fixed_page_editions_sha")
FIELDS = {"format", "key", "release_tag", "db_version", "db_schema_version", "allocator_seed",
          "files", "total_bytes", "created_by"}


class Fatal(Exception):
    """build/ could not be returned to the empty state a refused restore must leave."""


def env(name):
    value = os.environ.get(name)
    need(value is not None, f"{name} is not set")
    return value


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def root():
    explicit = os.environ.get("PHASE1_CHECKPOINT_DIR")
    base = Path(explicit) if explicit else Path(os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache") \
        / "seforimlibrary" / "stage-checkpoints" / "phase1"
    base.mkdir(parents=True, exist_ok=True)
    return base


def lock(base):
    handle = open(base / ".lock", "a")
    fcntl.flock(handle, fcntl.LOCK_EX)
    return handle


def control():
    return recovery.WORKSPACE / ".pipeline-control"


def recipe(base=None):
    """One digest over the Phase1 steps as this workflow revision runs them, and their scripts."""
    base = base or control()
    text = (base / WORKFLOW).read_text(encoding="utf-8")
    starts = [match.start() for match in re.finditer(r"^      - ", text, re.M)]
    steps = []
    for begin, end in zip(starts, starts[1:] + [len(text)]):
        block = text[begin:end]
        name = re.match(r"      - name: (.+)\n", block)
        steps.append((name.group(1).strip() if name else "", block))
    names = [name for name, _ in steps]
    need(names.count(RECIPE_FIRST) == 1 and names.count(RECIPE_LAST) == 1
         and names.index(RECIPE_FIRST) < names.index(RECIPE_LAST), "Phase1 recipe steps not found in the workflow")
    digest = hashlib.sha256(b"otzaria-phase1-recipe-v1\0")
    scripts = set()
    for name, block in steps[names.index(RECIPE_FIRST):names.index(RECIPE_LAST) + 1]:
        if name in NOT_RECIPE:
            continue
        # Comment lines explain, they never run: an edited comment must not cost a rebuild.
        body = "\n".join(line for line in block.splitlines() if line.strip() and not line.lstrip().startswith("#"))
        digest.update(body.encode("utf-8") + b"\0")
        scripts.update(re.findall(r"\.pipeline-control/([A-Za-z0-9_./-]+)", body))
    for path in sorted(scripts):
        file = base / path
        need(".." not in Path(path).parts and file.is_file() and not file.is_symlink(),
             "Phase1 recipe file is missing: " + path)
        if path in NOT_RECIPE_SCRIPTS:
            continue
        digest.update(path.encode("utf-8") + b"\0" + hashlib.sha256(file.read_bytes()).digest())
    return digest.hexdigest()


def zstd_version():
    try:
        result = subprocess.run(["zstd", "-V"], capture_output=True, timeout=30, check=False)
    except (OSError, subprocess.TimeoutExpired):
        raise Refused("zstd -V did not answer") from None
    version = result.stdout.decode("utf-8", "replace").strip()
    need(result.returncode == 0 and version, "zstd -V failed")
    return version


def toolchain():
    jdk = Path(env("JAVA_HOME")) / "release"
    properties = Path.home() / ".gradle" / "gradle.properties"
    need(jdk.is_file(), "JAVA_HOME has no release file")
    need(properties.is_file(), "~/.gradle/gradle.properties is missing")
    return {"jdk_release_sha256": sha256(jdk.read_bytes()), "zstd": zstd_version(),
            "gradle_properties_sha256": sha256(properties.read_bytes())}


def key():
    """What this attempt's Phase1 bytes follow from, as this attempt sees it."""
    inputs = recovery.parse_json(env("DISPATCH_INPUTS_JSON"))
    need(isinstance(inputs, dict) and recovery.hex_value(inputs.get("source_commit"), 40), "invalid dispatch inputs")
    db_version = env("DISCOVER_DB_VERSION")
    need(re.fullmatch(r"[1-9][0-9]*", db_version) is not None, "invalid discovered db_version")
    return {
        "source_commit": inputs["source_commit"],
        "inputs": {name: inputs.get(name) for name in INPUTS},
        "acronymizer": {field: env("ACRONYMIZER_" + field.upper()) for field in ("tag", "asset", "sha256")},
        "db_version": int(db_version),
        "allocator_seed_tag": env("DISCOVER_SEED_TAG"),
        "recipe_sha256": recipe(),
        "toolchain": toolchain(),
    }


def differences(saved, current, prefix=""):
    if isinstance(saved, dict) and isinstance(current, dict):
        return [field for name in sorted(set(saved) | set(current))
                for field in differences(saved.get(name), current.get(name), prefix + name + ".")]
    return [] if saved == current and type(saved) is type(current) else [prefix.rstrip(".")]


def fingerprint(value):
    return sha256(json.dumps(value, sort_keys=True).encode("utf-8"))[:12]


def available_room(base, size):
    # The guest disk is a VHDX on C:; filling C: (77 GiB free on run 50677581451) stalls the
    # whole host, so the Windows volume keeps the manual recovery's reserve as well.
    need(os.path.ismount(recovery.HOST_MOUNT), "the Windows volume behind the WSL disk is not mounted")
    for path, reserve, what in ((base, recovery.GUEST_RESERVE, "guest disk"),
                                (recovery.HOST_MOUNT, recovery.HOST_RESERVE, "Windows C:")):
        free = recovery.available(path)
        need(free >= size + reserve, f"{what} has {free / GIB:.1f} GiB free, "
                                     f"{(size + reserve) / GIB:.1f} GiB needed ({reserve // GIB} GiB reserve)")


def discard(base):
    current = base / "current"
    if current.is_dir():
        shutil.rmtree(current)
        print("Phase1 checkpoint: discarded the previous one; there is only ever one")
    for stale in base.glob(".incomplete-*"):
        shutil.rmtree(stale, ignore_errors=True)


def db_schema(path, db_version):
    uri = path.as_uri() + "?mode=ro&immutable=1"
    with closing(sqlite3.connect(uri, uri=True)) as connection:
        rows = dict(connection.execute(
            "SELECT key, value FROM schema_meta WHERE key IN ('db_version', 'db_schema_version')"))
    need(rows.get("db_version") == str(db_version), "build/seforim.db does not carry the discovered db_version")
    need(re.fullmatch(r"[1-9][0-9]*", rows.get("db_schema_version") or "") is not None, "build/seforim.db has no schema version")
    return int(rows["db_schema_version"])


def copy_out(source, stage, name, deadline):
    handle = os.open(source, recovery.READ_FLAGS)
    try:
        before = os.fstat(handle)
        need(stat.S_ISREG(before.st_mode) and before.st_size > 0, f"build/{name} is missing or not a regular file")
        target = os.open(stage / name, recovery.CREATE_FLAGS, 0o400)
        digest, copied = hashlib.sha256(), 0
        try:
            while True:
                recovery.check_deadline(deadline)
                block = os.read(handle, recovery.CHUNK)
                if not block:
                    break
                copied += len(block)
                recovery.write_all(target, block, deadline)
                digest.update(block)
            os.fsync(target)
            # The Linker runs next on this host: do not leave ~12 GiB of written pages cached.
            if hasattr(os, "posix_fadvise"):
                os.posix_fadvise(target, 0, 0, os.POSIX_FADV_DONTNEED)
        finally:
            os.close(target)
        need(copied == before.st_size and recovery.identity(os.fstat(handle)) == recovery.identity(before),
             f"build/{name} changed while it was saved")
    finally:
        os.close(handle)
    return {"name": name, "size": copied, "sha256": digest.hexdigest()}


def fsync_directory(path):
    handle = os.open(path, recovery.DIR_FLAGS)
    try:
        os.fsync(handle)
    finally:
        os.close(handle)


def save():
    bound = key()
    recovery.check_checkouts({"source_commit": bound["source_commit"]})
    seed = {field: env("ALLOCATOR_SEED_" + field.upper()) for field in ("tag", "asset", "sha256")}
    recovery.asset_pin(seed, seed=True)
    need(seed["tag"] == bound["allocator_seed_tag"], "the allocator seed is not the discovered seed release")
    tag = env("RELEASE_TAG")
    need(re.fullmatch(rf"v{bound['db_version']}-[0-9]{{14}}", tag) is not None, "the release tag does not carry db_version")
    build = recovery.WORKSPACE / "build"
    schema = db_schema(build / "seforim.db", bound["db_version"])
    deadline = time.monotonic() + DEADLINE
    base = root()
    with lock(base):
        # Whatever is there was built from other inputs (or refused): this save supersedes it.
        discard(base)
        sizes = {}
        for name in FILES:
            info = os.lstat(build / name)
            need(stat.S_ISREG(info.st_mode) and info.st_size > 0, f"build/{name} is missing or not a regular file")
            sizes[name] = info.st_size
        total = sum(sizes.values())
        available_room(base, total)
        stage = base / f".incomplete-{env('GITHUB_RUN_ID')}-{env('GITHUB_RUN_ATTEMPT')}"
        stage.mkdir(mode=0o700)
        try:
            files = [copy_out(build / name, stage, name, deadline) for name in FILES]
            snapshot = next(item["sha256"] for item in files if item["name"] == "lines_snapshot.db.zst")
            need(snapshot == env("SNAPSHOT_ZST_SHA256"), "build/lines_snapshot.db.zst is not the snapshot the Dump recorded")
            available_room(base, 0)
            manifest = {
                "format": FORMAT, "key": bound, "release_tag": tag, "db_version": bound["db_version"],
                "db_schema_version": schema, "allocator_seed": seed, "files": files,
                "total_bytes": sum(item["size"] for item in files),
                "created_by": {"run_id": int(env("GITHUB_RUN_ID")), "run_attempt": int(env("GITHUB_RUN_ATTEMPT")),
                               "control_commit": env("GITHUB_SHA")},
            }
            handle = os.open(stage / "READY.json", recovery.CREATE_FLAGS, 0o400)
            try:
                recovery.write_all(handle, (json.dumps(manifest, sort_keys=True, indent=1) + "\n").encode(), deadline)
                os.fsync(handle)
            finally:
                os.close(handle)
            fsync_directory(stage)
            os.rename(stage, base / "current")
            fsync_directory(base)
        except BaseException:
            shutil.rmtree(stage, ignore_errors=True)
            raise
    print(f"Phase1 checkpoint saved: {tag} (db_version {bound['db_version']}), {len(files)} files, "
          f"{manifest['total_bytes'] / GIB:.1f} GiB, key {fingerprint(bound)}")


def load(current):
    directory = os.open(current, recovery.DIR_FLAGS)
    try:
        raw, _ = recovery.read_small(directory, "READY.json")
        listing = set(os.listdir(directory))
    finally:
        os.close(directory)
    value = recovery.parse_json(raw)
    need(isinstance(value, dict) and set(value) == FIELDS and value["format"] == FORMAT,
         "READY.json is not a sealed Phase1 checkpoint")
    need(recovery.positive(value["db_version"]) and recovery.positive(value["db_schema_version"]), "invalid DB version")
    need(isinstance(value["release_tag"], str)
         and re.fullmatch(rf"v{value['db_version']}-[0-9]{{14}}", value["release_tag"]) is not None, "invalid release tag")
    recovery.asset_pin(value["allocator_seed"], seed=True)
    bound, made = value["key"], value["created_by"]
    need(isinstance(bound, dict) and bound.get("db_version") == value["db_version"]
         and bound.get("allocator_seed_tag") == value["allocator_seed"]["tag"], "key, version and seed disagree")
    need(isinstance(made, dict) and set(made) == {"run_id", "run_attempt", "control_commit"}
         and recovery.positive(made["run_id"]) and recovery.positive(made["run_attempt"])
         and recovery.hex_value(made["control_commit"], 40), "invalid checkpoint provenance")
    files = value["files"]
    need(isinstance(files, list) and all(isinstance(item, dict) and set(item) == {"name", "size", "sha256"}
                                         and recovery.positive(item["size"]) and recovery.hex_value(item["sha256"], 64)
                                         for item in files)
         and [item["name"] for item in files] == list(FILES), "checkpoint file set differs from FILES")
    need(type(value["total_bytes"]) is int and value["total_bytes"] == sum(item["size"] for item in files),
         "invalid checkpoint byte count")
    need(listing == set(FILES) | {"READY.json"}, "checkpoint has partial or unexpected files")
    for item in files:
        info = os.lstat(current / item["name"])
        need(stat.S_ISREG(info.st_mode) and info.st_size == item["size"],
             "checkpoint file missing, symlinked or wrong-sized: " + item["name"])
    return value


def empty(build, published):
    """Leave build/ as the restore found it: empty. Anything else stops the job."""
    try:
        for name in published:
            (build / name).unlink(missing_ok=True)
        shutil.rmtree(build / STAGE, ignore_errors=True)
        left = os.listdir(build)
    except (OSError, Refused) as error:
        raise Fatal(f"cannot clean build/ after a refused restore ({type(error).__name__})") from None
    if left:
        raise Fatal("build/ still holds a refused restore: " + ", ".join(sorted(left)))


def require_empty_build(build):
    """A cache miss may run Generate only on a verified empty target."""
    try:
        target = recovery.open_directory(build)
        try:
            left = os.listdir(target)
        finally:
            os.close(target)
    except (OSError, Refused) as error:
        raise Fatal(f"cannot verify an empty build/ ({type(error).__name__})") from None
    if left:
        raise Fatal("build/ is not empty; refusing to restore or run Generate: " + ", ".join(sorted(left)))


def adopt(current, manifest, build):
    deadline = time.monotonic() + DEADLINE
    items = {item["name"]: item for item in manifest["files"]}
    target = recovery.open_directory(build)
    try:
        if os.listdir(target):
            raise Fatal("build/ is not empty; refusing to restore or run Generate")
        published = []
        try:
            os.mkdir(STAGE, mode=0o700, dir_fd=target)
            stage = os.open(STAGE, recovery.DIR_FLAGS, dir_fd=target)
            try:
                for name in FILES:
                    source = os.open(current / name, recovery.READ_FLAGS)
                    try:
                        info = os.fstat(source)
                        need(stat.S_ISREG(info.st_mode) and info.st_size == items[name]["size"],
                             "checkpoint file changed: " + name)
                        # Streams the source hash and re-reads the copy: both must equal READY.json.
                        recovery.copy_one(source, stage, items[name], recovery.identity(info), deadline, build)
                    finally:
                        os.close(source)
                recovery.check_restored_metadata(build / STAGE, manifest)
                recovery.check_deadline(deadline)
                for name in FILES:
                    os.link(name, name, src_dir_fd=stage, dst_dir_fd=target, follow_symlinks=False)
                    published.append(name)
                for name in FILES:
                    os.unlink(name, dir_fd=stage)
            finally:
                os.close(stage)
            os.rmdir(STAGE, dir_fd=target)
            os.fsync(target)
        except BaseException:
            empty(build, published)
            raise
    finally:
        os.close(target)
    seed = manifest["allocator_seed"]
    return {"SNAPSHOT_ZST_SHA256": items["lines_snapshot.db.zst"]["sha256"],
            "ALLOCATOR_SEED_TAG": seed["tag"], "ALLOCATOR_SEED_ASSET": seed["asset"],
            "ALLOCATOR_SEED_SHA256": seed["sha256"]}


def restore():
    build = recovery.WORKSPACE / "build"
    # Check even on a miss or a mismatched key: those paths continue into Seed
    # and Generate, which must not consume files left by another attempt.
    require_empty_build(build)
    base = root()
    current = base / "current"
    with lock(base):
        need(current.is_dir(), "no Phase1 checkpoint on this runner")
        manifest = load(current)
        made = manifest["created_by"]
        changed = differences(manifest["key"], key())
        need(not changed, f"key differs from run {made['run_id']} attempt {made['run_attempt']}'s: " + ", ".join(changed))
        recovery.check_checkouts({"source_commit": manifest["key"]["source_commit"]})
        # The manual recovery's own check: this db_version is still the unique next
        # release, and its seed is still the newest release with the recorded digest.
        recovery.check_releases(manifest)
        recovery.check_copy_budget(manifest, build)
        values = adopt(current, manifest, build)
    print(f"Phase1 checkpoint adopted: {manifest['release_tag']} (db_version {manifest['db_version']}) from run "
          f"{made['run_id']} attempt {made['run_attempt']}; Generate, Dump and reseeding are skipped, "
          f"every byte re-verified")
    return manifest, values


def reason(error):
    return str(error) if isinstance(error, Refused) else f"{type(error).__name__}: {error}"[:300]


def main(argv):
    action = argv[0] if len(argv) == 1 else ""
    if action not in {"save", "restore"}:
        raise SystemExit(__doc__)

    def interrupted(_signum, _frame):
        raise Refused("Phase1 checkpoint interrupted or past its deadline")
    for sig in (signal.SIGTERM, signal.SIGALRM):
        signal.signal(sig, interrupted)
    signal.setitimer(signal.ITIMER_REAL, DEADLINE + 60)
    try:
        if action == "save":
            try:
                save()
            except Exception as error:
                print(f"::warning::Phase1 checkpoint not saved: {reason(error)}")
            return 0
        try:
            manifest, values = restore()
        except Fatal as error:
            print(f"::error::Phase1 checkpoint: {error}")
            return 1
        except Exception as error:
            print(f"Phase1 checkpoint not used — ordinary path: {reason(error)}")
            recovery.append_values(env("GITHUB_OUTPUT"), {"restored": "false"})
            return 0
        recovery.append_values(env("GITHUB_ENV"), values)
        recovery.append_values(env("GITHUB_OUTPUT"), {"restored": "true", "release_tag": manifest["release_tag"]})
        return 0
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
