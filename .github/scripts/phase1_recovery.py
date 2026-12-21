#!/usr/bin/env python3
"""Explicit, reviewed recovery of a closed post-Generate/pre-Linker backup.

This is not the final-assets checkpoint. Only a committed recovery record may
select a backup; its raw READY.json hash binds the six original file hashes.
Any mismatch fails the requested recovery instead of starting Generate again.
"""
from __future__ import annotations

from contextlib import ExitStack, closing
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import sqlite3
import stat
import subprocess
import sys
import time

CONTRACTS = Path(__file__).resolve().parents[1] / "contracts" / "phase1-recovery"
BACKUP_MOUNT = Path("/mnt/d")
HOST_MOUNT = Path("/mnt/c")
WORKSPACE = Path("/opt/actions-runner/_work/SeforimLibrary/SeforimLibrary")
REPOSITORY = "Otzaria/SeforimLibrary"
FILES = ("seforim.db", "seforim.db.buildstate", "linker_sidecar.tsv",
         "lines_snapshot.db.zst", "seforim.db.link-import-metrics.json", "image-embed-report.json")
INPUT_KEYS = ("runner_selection", "prerelease", "source_commit", "sefaria_tag",
              "sefaria_release_metadata_sha256", "sefaria_archive_sha256", "otzaria_tag",
              "otzaria_asset_sha256", "fordb_archive_sha256", "fordb_tag", "saga_run_id",
              "saga_run_attempt", "expected_links_commit", "otzaria_target_commit", "correlation_id")
EXTRA_INPUTS = {"private_repo", "private_tag", "private_asset_sha256",
                "relink_recovery_run_id", "phase1_recovery"}
GIB = 1024 ** 3
# Physically free on the Windows volume behind the WSL disk, and in the guest
# workspace; phase1_checkpoint.py keeps the same two reserves when it writes.
HOST_RESERVE = 40 * GIB
GUEST_RESERVE = 20 * GIB
CHUNK = 8 * 1024 * 1024
METADATA_LIMIT = 64 * 1024
COPY_DEADLINE = 30 * 60
DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
# A FIFO must be rejected by fstat, not block waiting for a writer at open().
READ_FLAGS = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
CREATE_FLAGS = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW


class Refused(Exception):
    pass


def need(condition, message):
    if not condition:
        raise Refused(message)


def object_pairs(pairs):
    value = {}
    for key, item in pairs:
        need(key not in value, "duplicate JSON key")
        value[key] = item
    return value


def parse_json(raw):
    return json.loads(raw, object_pairs_hook=object_pairs,
                      parse_constant=lambda _: (_ for _ in ()).throw(Refused("non-finite JSON number")))


def positive(value):
    return type(value) is int and value > 0


def hex_value(value, size):
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{%d}" % size, value) is not None


def asset_pin(value, seed=False):
    need(isinstance(value, dict) and set(value) == {"tag", "asset", "sha256"}, "invalid asset pin")
    need(isinstance(value["tag"], str) and re.fullmatch(r"[A-Za-z0-9._-]{1,100}", value["tag"]), "invalid pinned tag")
    allowed = {"seforim.db.buildstate", "seforim.db.buildstate.zst"} if seed else {"acronymizer.db"}
    need(value["asset"] in allowed and hex_value(value["sha256"], 64), "invalid pinned asset identity")


def open_directory(path):
    need(path.is_absolute(), "path must be absolute")
    handle = os.open("/", DIR_FLAGS)
    try:
        for part in path.parts[1:]:
            child = os.open(part, DIR_FLAGS, dir_fd=handle)
            os.close(handle)
            handle = child
        return handle
    except BaseException:
        os.close(handle)
        raise


def identity(info):
    return tuple(getattr(info, "st_" + key) for key in ("dev", "ino", "size", "mtime_ns", "ctime_ns"))


def read_small(directory, name):
    handle = os.open(name, READ_FLAGS, dir_fd=directory)
    try:
        before = os.fstat(handle)
        need(stat.S_ISREG(before.st_mode) and 0 < before.st_size <= METADATA_LIMIT, "invalid metadata file")
        raw = os.read(handle, METADATA_LIMIT + 1)
        need(len(raw) == before.st_size and identity(os.fstat(handle)) == identity(before), "metadata changed while reading")
        return raw, identity(before)
    finally:
        os.close(handle)


def load_contract(selection, inputs):
    match = re.fullmatch(r"([1-9][0-9]{0,19}):([1-9][0-9]{0,5})", selection)
    need(match is not None, "phase1_recovery must be a reviewed run_id:attempt")
    run_id, attempt = map(int, match.groups())
    directory = open_directory(CONTRACTS)
    try:
        raw, _ = read_small(directory, f"run-{run_id}-attempt-{attempt}.json")
    finally:
        os.close(directory)
    record = parse_json(raw)
    need(isinstance(record, dict) and set(record) == {
        "format", "run_id", "run_attempt", "source_commit", "control_commit", "manifest_sha256",
        "source_workspace", "inputs", "acronymizer", "allocator_seed", "db_version", "db_schema_version"
    }, "invalid recovery record fields")
    need(record["format"] == "otzaria-phase1-recovery-v1", "unsupported recovery record")
    need(positive(record["run_id"]) and positive(record["run_attempt"])
         and (record["run_id"], record["run_attempt"]) == (run_id, attempt), "recovery record run differs")
    need(hex_value(record["source_commit"], 40) and hex_value(record["control_commit"], 40)
         and hex_value(record["manifest_sha256"], 64), "invalid recovery commit or manifest pin")
    need(record["source_workspace"] == str(WORKSPACE), "unreviewed source workspace")
    need(positive(record["db_version"]) and positive(record["db_schema_version"]), "invalid DB version")
    asset_pin(record["acronymizer"])
    asset_pin(record["allocator_seed"], seed=True)
    need(re.fullmatch(r"v([1-9][0-9]*)-[0-9]{14}", record["allocator_seed"]["tag"]), "invalid allocator seed tag")
    need(int(record["allocator_seed"]["tag"].split("-")[0][1:]) + 1 == record["db_version"], "allocator seed version differs")
    need(isinstance(inputs, dict) and set(inputs) <= set(INPUT_KEYS) | EXTRA_INPUTS, "unknown dispatch input")
    bound = record["inputs"]
    need(isinstance(bound, dict) and set(bound) == set(INPUT_KEYS), "incomplete bound dispatch inputs")
    for name in INPUT_KEYS:
        expected_type = bool if name == "prerelease" else str
        need(type(bound[name]) is expected_type and type(inputs.get(name)) is expected_type
             and inputs[name] == bound[name], "Phase1 input differs: " + name)
    need(bound["runner_selection"] == "local" and bound["source_commit"] == record["source_commit"], "Phase1 requires the original local payload")
    need(inputs.get("phase1_recovery") == selection, "dispatch recovery selector differs")
    need(not any(inputs.get(k, "") for k in ("private_repo", "private_tag", "private_asset_sha256")), "this public backup cannot recover a private build")
    recovery = inputs.get("relink_recovery_run_id", "")
    need(isinstance(recovery, str) and (not recovery or re.fullmatch(r"[1-9][0-9]*", recovery)), "invalid Linker recovery run")
    return record


def gh_json(endpoint, paginate=False):
    command = ["gh", "api"] + (["--paginate"] if paginate else []) + [endpoint]
    try:
        result = subprocess.run(command, capture_output=True, timeout=30, check=False)
    except subprocess.TimeoutExpired:
        raise Refused("GitHub identity read timed out") from None
    need(result.returncode == 0, "GitHub identity read failed")
    need(len(result.stdout) <= 8 * 1024 * 1024, "GitHub identity response exceeds its bound")
    if not paginate:
        return parse_json(result.stdout)
    decoder, pages, offset = json.JSONDecoder(object_pairs_hook=object_pairs), [], 0
    raw = result.stdout.decode("utf-8")
    while offset < len(raw):
        if raw[offset].isspace():
            offset += 1
            continue
        page, offset = decoder.raw_decode(raw, offset)
        need(isinstance(page, list) and all(isinstance(r, dict) for r in page), "invalid release page")
        pages.extend(page)
    return pages


def check_origin(record):
    prefix = f"repos/{REPOSITORY}/actions/runs/{record['run_id']}"
    latest = gh_json(prefix)
    need(isinstance(latest, dict) and latest.get("id") == record["run_id"]
         and latest.get("head_sha") == record["control_commit"]
         and positive(latest.get("run_attempt")) and latest["run_attempt"] >= record["run_attempt"]
         and latest.get("status") == "completed", "original run has an active or changed attempt")
    # A later automatic rerun may have been cancelled after the host failed.
    # Bind the backup to its exact completed attempt, never to that newer one.
    run = gh_json(prefix + f"/attempts/{record['run_attempt']}")
    need(isinstance(run, dict) and run.get("id") == record["run_id"]
         and run.get("run_attempt") == record["run_attempt"]
         and run.get("head_sha") == record["control_commit"]
         and run.get("event") == "workflow_dispatch"
         and run.get("path") == ".github/workflows/manual-generate-release.yml"
         and run.get("status") == "completed"
         and run.get("conclusion") in {"failure", "cancelled", "timed_out"},
         "original run is active, changed, or not a failed DB build")
    jobs = gh_json(prefix + f"/attempts/{record['run_attempt']}/jobs?per_page=100")
    need(isinstance(jobs, dict) and type(jobs.get("total_count")) is int
         and isinstance(jobs.get("jobs"), list) and jobs["total_count"] == len(jobs["jobs"]), "incomplete original job list")
    successful = []
    for job in jobs["jobs"]:
        steps = job.get("steps", [])
        wanted = [step for step in steps if step.get("name") in {
            "Generate Seforim Database", "Dump lines snapshot for the linker"}]
        if len(wanted) == 2 and {s.get("name") for s in wanted} == {
                "Generate Seforim Database", "Dump lines snapshot for the linker"}:
            successful.append(all(s.get("conclusion") == "success" for s in wanted))
    need(successful == [True], "original Generate and Dump did not both succeed")


def check_releases(record):
    releases = gh_json(f"repos/{REPOSITORY}/releases?per_page=100", paginate=True)
    versions = {}
    for release in releases:
        match = re.fullmatch(r"v([1-9][0-9]*)-[0-9]{14}", release.get("tag_name", ""))
        if match and release.get("draft") is False:
            versions.setdefault(int(match.group(1)), []).append(release)
    latest = max(versions, default=0)
    need(latest + 1 == record["db_version"] and len(versions.get(latest, [])) == 1,
         "Phase1 DB version is no longer the unique next release")
    seed = record["allocator_seed"]
    release = versions[latest][0]
    need(release.get("tag_name") == seed["tag"], "allocator seed is no longer newest")
    assets = [a for a in release.get("assets", []) if a.get("name") == seed["asset"]]
    need(len(assets) == 1 and assets[0].get("digest") == "sha256:" + seed["sha256"]
         and positive(assets[0].get("size")), "allocator seed asset changed")


def backup_path(record):
    return BACKUP_MOUNT / f"OtzariaRecovery/run-{record['run_id']}/attempt-{record['run_attempt']}/post-generate"


def load_manifest(directory, record):
    raw, info = read_small(directory, "READY.json")
    need(hashlib.sha256(raw).hexdigest() == record["manifest_sha256"], "READY.json differs from the reviewed SHA256")
    value = parse_json(raw)
    need(isinstance(value, dict) and value.get("format") == "otzaria-phase1-backup-v1"
         and value.get("status") == "ready_for_manual_recovery"
         and value.get("phase") == "post-generate-pre-linker"
         and value.get("automatic_workflow_resume") is False, "backup is not a closed Phase1 backup")
    for field in ("run_id", "run_attempt", "source_commit", "control_commit", "source_workspace", "inputs"):
        need(value.get(field) == record[field] and type(value.get(field)) is type(record[field]), "backup provenance differs: " + field)
    need(all(type(value["inputs"][key]) is type(record["inputs"][key]) for key in INPUT_KEYS), "backup input types differ")
    assets = value.get("files")
    need(isinstance(assets, list) and len(assets) == len(FILES), "backup file set is incomplete")
    need(all(isinstance(a, dict) and set(a) == {"name", "size", "sha256"}
             and a["name"] in FILES and positive(a["size"]) and hex_value(a["sha256"], 64) for a in assets), "invalid backup descriptor")
    need({a["name"] for a in assets} == set(FILES), "duplicate or missing backup file")
    need(type(value.get("total_bytes")) is int and value["total_bytes"] == sum(a["size"] for a in assets)
         and value["total_bytes"] <= 30 * GIB, "invalid backup byte budget")
    return value, info


def source_stats(directory, manifest):
    need(set(os.listdir(directory)) == set(FILES) | {"READY.json"}, "backup has partial, sidecar, or unexpected files")
    wanted = {a["name"]: a for a in manifest["files"]}
    result = {}
    for name in FILES:
        info = os.stat(name, dir_fd=directory, follow_symlinks=False)
        need(stat.S_ISREG(info.st_mode) and info.st_size == wanted[name]["size"], "backup file missing, symlinked, or wrong-sized: " + name)
        result[name] = identity(info)
    return result


def available(path):
    info = os.statvfs(path)
    return info.f_bavail * info.f_frsize


def check_host():
    for mount in (BACKUP_MOUNT, HOST_MOUNT):
        handle = open_directory(mount)
        os.close(handle)
        need(os.path.ismount(mount), "required Windows volume is not mounted")
    # This catches another host-full event before extraction/copy. It is a
    # reserve, not a promise that an arbitrary future Linker job fits on C:.
    need(available(HOST_MOUNT) >= HOST_RESERVE, "Windows C: has less than the 40 GiB recovery reserve")
    need(available(WORKSPACE) >= GUEST_RESERVE, "guest workspace has less than the 20 GiB recovery reserve")


def check_checkouts(record):
    need(os.environ.get("GITHUB_WORKSPACE") == str(WORKSPACE), "recovery workspace differs")
    current_control = os.environ.get("GITHUB_SHA", "")
    need(hex_value(current_control, 40), "current control commit is missing")
    for path, expected in ((WORKSPACE / ".git", record["source_commit"]),
                           (WORKSPACE / ".pipeline-control/.git", current_control)):
        directory = open_directory(path)
        try:
            raw, _ = read_small(directory, "HEAD")
            need(raw.strip() == expected.encode("ascii"), "payload or control checkout differs")
        finally:
            os.close(directory)


def inspect_backup(record):
    check_releases(record)
    check_host()
    check_checkouts(record)
    directory = open_directory(backup_path(record))
    try:
        manifest, _ = load_manifest(directory, record)
        source_stats(directory, manifest)
    finally:
        os.close(directory)
    return manifest


def check_copy_budget(manifest, build):
    need(os.path.ismount(build), "recovery target is not a mounted build directory")
    mount_type = None
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        fields = line.split()
        if fields[4] == str(build):
            mount_type = fields[fields.index("-") + 1]
    need(mount_type == "tmpfs", "recovery target is not tmpfs")
    mem = dict(line.split(":", 1) for line in Path("/proc/meminfo").read_text().splitlines())
    need(int(mem["MemAvailable"].split()[0]) * 1024 >= 44 * GIB, "less than 44 GiB MemAvailable before recovery")
    sizes = {a["name"]: a["size"] for a in manifest["files"]}
    # Keep capacity for Phase2's DB/buildstate pair publication, not merely the copy.
    peak = manifest["total_bytes"] + sizes["seforim.db"] + sizes["seforim.db.buildstate"] + 2 * GIB
    need(available(build) >= peak, "tmpfs cannot hold Phase1 and the Phase2 pair-publication reserve")


def check_deadline(deadline):
    need(time.monotonic() < deadline, "Phase1 copy deadline reached")


def write_all(handle, data, deadline):
    view = memoryview(data)
    while view:
        check_deadline(deadline)
        count = os.write(handle, view)
        need(count > 0, "recovery write made no progress")
        view = view[count:]


def hash_file(directory, name, deadline):
    handle = os.open(name, READ_FLAGS, dir_fd=directory)
    try:
        before = identity(os.fstat(handle))
        digest = hashlib.sha256()
        while True:
            check_deadline(deadline)
            block = os.read(handle, CHUNK)
            if not block:
                break
            digest.update(block)
        need(identity(os.fstat(handle)) == before, "restored file changed during verification")
        return digest.hexdigest(), before
    finally:
        os.close(handle)


def copy_one(source, stage, item, before, deadline, build):
    name = item["name"]
    need(identity(os.fstat(source)) == before, "backup changed before copy: " + name)
    handle = os.open(name, CREATE_FLAGS, 0o600, dir_fd=stage)
    digest, copied = hashlib.sha256(), 0
    try:
        while True:
            check_deadline(deadline)
            block = os.read(source, CHUNK)
            if not block:
                break
            copied += len(block)
            need(copied <= item["size"], "backup grew during copy: " + name)
            need(available(build) >= len(block) + 2 * GIB, "tmpfs reserve exhausted during recovery")
            write_all(handle, block, deadline)
            digest.update(block)
        os.fsync(handle)
    finally:
        os.close(handle)
    need(copied == item["size"] and digest.hexdigest() == item["sha256"], "backup SHA256 differs: " + name)
    need(identity(os.fstat(source)) == before, "backup changed during copy: " + name)
    actual, target = hash_file(stage, name, deadline)
    need(actual == item["sha256"], "restored SHA256 differs: " + name)
    print(f"Phase1 verified {name}: bytes={copied} sha256={actual}", flush=True)
    return target


def check_restored_metadata(stage_path, record):
    uri = (stage_path / "seforim.db").as_uri() + "?mode=ro&immutable=1"
    with closing(sqlite3.connect(uri, uri=True)) as connection:
        rows = dict(connection.execute("SELECT key, value FROM schema_meta WHERE key IN ('db_version', 'db_schema_version')"))
    need(rows == {"db_version": str(record["db_version"]), "db_schema_version": str(record["db_schema_version"])}, "restored DB version/schema differs")
    directory = open_directory(stage_path)
    try:
        raw, _ = read_small(directory, "image-embed-report.json")
    finally:
        os.close(directory)
    report = parse_json(raw)
    failed = report.get("failed") if isinstance(report, dict) else None
    limit = os.environ.get("IMAGE_EMBED_MAX_FAILURES", "")
    need(re.fullmatch(r"[0-9]+", limit), "image failure limit is missing")
    need(type(failed) is int and 0 <= failed <= int(limit), "restored Phase1 exceeds the image failure gate")
    print(f"Phase1 image embedder: failed={failed}, limit={limit}", flush=True)


def restore(record):
    deadline = time.monotonic() + COPY_DEADLINE
    check_checkouts(record)
    check_host()
    check_origin(record)
    check_releases(record)
    need(os.environ.get("DISCOVER_DB_VERSION") == str(record["db_version"])
         and os.environ.get("DISCOVER_SEED_TAG") == record["allocator_seed"]["tag"], "discovered version/seed differs")
    for key, field in (("TAG", "tag"), ("ASSET", "asset"), ("SHA256", "sha256")):
        need(os.environ.get("ACRONYMIZER_" + key) == record["acronymizer"][field], "resolved acronymizer differs")
    build = WORKSPACE / "build"
    with ExitStack() as stack:
        source = open_directory(backup_path(record))
        stack.callback(os.close, source)
        source_directory_identity = identity(os.fstat(source))[:2]
        manifest, ready_before = load_manifest(source, record)
        before = source_stats(source, manifest)
        check_copy_budget(manifest, build)
        sources = {}
        for name in FILES:
            handle = os.open(name, READ_FLAGS, dir_fd=source)
            stack.callback(os.close, handle)
            need(identity(os.fstat(handle)) == before[name], "backup changed while opening")
            sources[name] = handle
        target = open_directory(build)
        stack.callback(os.close, target)
        target_directory_identity = identity(os.fstat(target))[:2]
        need(not os.listdir(target), "build directory is not empty; recovery never overwrites")
        stage_name = ".phase1-recovery-incomplete"
        os.mkdir(stage_name, mode=0o700, dir_fd=target)
        stage = os.open(stage_name, DIR_FLAGS, dir_fd=target)
        stack.callback(os.close, stage)
        items = {item["name"]: item for item in manifest["files"]}
        copied = {name: copy_one(sources[name], stage, items[name], before[name], deadline, build) for name in FILES}
        check_restored_metadata(build / stage_name, record)
        check_deadline(deadline)
        check_host()
        check_checkouts(record)
        reopened = open_directory(backup_path(record))
        try:
            need(identity(os.fstat(reopened))[:2] == source_directory_identity, "backup directory was replaced")
        finally:
            os.close(reopened)
        _, ready_after = load_manifest(source, record)
        need(ready_before == ready_after and source_stats(source, manifest) == before, "global backup identity changed")
        for name in FILES:
            need(identity(os.fstat(sources[name])) == before[name], "opened backup changed")
            need(identity(os.stat(name, dir_fd=stage, follow_symlinks=False)) == copied[name], "staged file changed")
        reopened = open_directory(build)
        try:
            need(identity(os.fstat(reopened))[:2] == target_directory_identity, "build mount was replaced")
        finally:
            os.close(reopened)
        need(os.listdir(target) == [stage_name], "build directory changed during recovery")
        # No-replace publication. A partial link failure fails the job and leaves
        # the explicitly incomplete staging directory; no downstream step runs.
        for name in FILES:
            os.link(name, name, src_dir_fd=stage, dst_dir_fd=target, follow_symlinks=False)
        receipt = {"format": "otzaria-phase1-restored-v1", "original_run_id": record["run_id"],
                   "original_run_attempt": record["run_attempt"], "manifest_sha256": record["manifest_sha256"],
                   "source_commit": record["source_commit"], "original_control_commit": record["control_commit"],
                   "db_version": record["db_version"], "files": manifest["files"]}
        handle = os.open("receipt.json", CREATE_FLAGS, 0o600, dir_fd=stage)
        try:
            write_all(handle, (json.dumps(receipt, sort_keys=True) + "\n").encode(), deadline)
            os.fsync(handle)
        finally:
            os.close(handle)
        os.link("receipt.json", "phase1-recovery.json", src_dir_fd=stage, dst_dir_fd=target, follow_symlinks=False)
        os.fsync(target)
        for name in (*FILES, "receipt.json"):
            os.unlink(name, dir_fd=stage)
        os.rmdir(stage_name, dir_fd=target)
        os.fsync(target)
    print(f"Phase1 restored from run {record['run_id']} attempt {record['run_attempt']}; Generate and Dump may be skipped", flush=True)
    seed = record["allocator_seed"]
    return {"SNAPSHOT_ZST_SHA256": items["lines_snapshot.db.zst"]["sha256"],
            "ALLOCATOR_SEED_TAG": seed["tag"], "ALLOCATOR_SEED_ASSET": seed["asset"],
            "ALLOCATOR_SEED_SHA256": seed["sha256"]}


def append_values(path, values):
    with open(path, "a", encoding="utf-8") as stream:
        for key, value in values.items():
            need("\n" not in str(value) and "\r" not in str(value), "invalid output value")
            stream.write(f"{key}={value}\n")


def main():
    need(len(sys.argv) == 2 and sys.argv[1] in {"preflight", "inspect", "restore"}, "expected preflight, inspect, or restore")
    need(os.environ.get("GITHUB_REPOSITORY") == REPOSITORY, "unexpected recovery repository")
    selection = os.environ.get("PHASE1_RECOVERY", "")
    record = load_contract(selection, parse_json(os.environ["DISPATCH_INPUTS_JSON"]))
    if sys.argv[1] == "preflight":
        check_origin(record)
        append_values(os.environ["GITHUB_OUTPUT"], {"acronymizer_" + key: value for key, value in record["acronymizer"].items()})
        print(f"Reviewed Phase1 recovery {selection}; db_version={record['db_version']}; manifest_sha256={record['manifest_sha256']}")
    elif sys.argv[1] == "inspect":
        inspect_backup(record)
        print("Reviewed Phase1 manifest and local volume preflight passed")
    else:
        def cancelled(_signum, _frame):
            raise Refused("Phase1 recovery interrupted")
        for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGALRM):
            signal.signal(sig, cancelled)
        signal.setitimer(signal.ITIMER_REAL, COPY_DEADLINE)
        try:
            values = restore(record)
            append_values(os.environ["GITHUB_ENV"], values)
            append_values(os.environ["GITHUB_OUTPUT"], {"restored": "true"})
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        # Never log subprocess output, environment, or arbitrary file content.
        detail = str(error) if isinstance(error, Refused) else type(error).__name__
        print("::error::Phase1 recovery refused: " + detail, file=sys.stderr, flush=True)
        sys.exit(1)
