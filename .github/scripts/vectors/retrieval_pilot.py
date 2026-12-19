#!/usr/bin/env python3
"""Bounded codec-retrieval qualification before the next embedding shard.

The worker calls ``run(config_path, committed_shard_path)`` after an atomic
commit and before starting another window. The original shard and production
warehouse are never changed. The pilot uses at most 1024 verified vectors and
one native first-window occurrence per key; aliases are deliberately disabled.
Its G6-only report is never eligible for publication. Full-library G3/G4/G6
remain mandatory, including the final rotation and alias decisions.

The caller holds the pipeline state lease. Configuration is JSON, never shell
code. Interrupted attempts stay under the dedicated output directory; only a
passing, content-bound receipt permits reuse.
"""
from __future__ import annotations

import argparse
import copy
from contextlib import closing
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import struct
import sqlite3
import tempfile
import subprocess
import uuid

import capacity
import model_package
import pipeline_state as state
import plan_reader
import shard_jobs
import vector_shard as vs

FORMAT = "otzaria-retrieval-pilot-v1"
MAX_KEYS = 1024
MAX_DIMENSION = 8192
MAX_METADATA_BYTES = 64 << 20
CODECS = {"f32", "i8-sym-vec", "i8-sym-dim", "rot192-i8i4"}
REQUIRED = {"version", "plan", "out", "index", "model_identity", "query_model",
            "sidecar", "validator", "context", "codec", "min_recall_10", "min_recall_50"}
OPTIONAL = {"seforim_db", "onnx_runtime", "rotation", "allow_sample_rotation", "threads",
            "sample_queries", "max_keys", "queries", "timeout_seconds"}


class PilotError(ValueError):
    pass


def require(value, message):
    if not value:
        raise PilotError(message)


def integer(value, name, minimum, maximum):
    require(type(value) is int and minimum <= value <= maximum,
            f"{name} must be an integer in {minimum}..{maximum}")
    return value


def digest_json(value):
    data = json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    require(len(data) <= MAX_METADATA_BYTES, "pilot receipt identity metadata exceeds 64 MiB")
    return hashlib.sha256(data).hexdigest()


def read_json(path, limit=MAX_METADATA_BYTES):
    path = Path(path)
    require(path.is_file() and not path.is_symlink(), f"not a regular pilot input: {path}")
    require(path.stat().st_size <= limit, f"pilot metadata exceeds its bounded size: {path}")
    return json.loads(path.read_text(encoding="utf-8"))


def checked_path(value, name, *, directory=False, missing=False):
    require(isinstance(value, str) and value and "\0" not in value, f"{name} needs a path")
    path = Path(value).absolute()
    require(".." not in path.parts, f"{name} must not contain parent traversal")
    require(not any(p.is_symlink() for p in (path, *path.parents)),
            f"{name} must not traverse a symbolic link")
    if not missing:
        require(path.is_dir() if directory else path.is_file(), f"{name} is unavailable: {path}")
    return path.resolve()


def configuration(path):
    config = read_json(path)
    require(isinstance(config, dict) and REQUIRED <= config.keys() and not config.keys() - REQUIRED - OPTIONAL,
            "retrieval pilot configuration has missing or unsupported fields")
    require(type(config["version"]) is int and config["version"] == 1, "unsupported pilot configuration version")
    require(config["codec"] in CODECS, "unsupported pilot codec")
    for field in ("min_recall_10", "min_recall_50"):
        value = config[field]
        require(type(value) in (int, float) and math.isfinite(value) and 0 < value <= 1,
                f"{field} must be a finite recall floor in (0,1]")
    config = dict(config)
    for field, default, maximum in (("max_keys", MAX_KEYS, MAX_KEYS), ("sample_queries", 32, 200),
                                     ("threads", 1, 256), ("timeout_seconds", 900, 3600)):
        config[field] = integer(config.get(field, default), field, 1, maximum)
    require(type(config.get("allow_sample_rotation", False)) is bool, "allow_sample_rotation must be boolean")
    config.setdefault("allow_sample_rotation", False)
    if config["codec"] == "rot192-i8i4":
        require(config.get("rotation") or config["allow_sample_rotation"],
                "rot192-i8i4 pilot needs the final rotation or explicit allow_sample_rotation=true")
    else:
        require(not config.get("rotation") and not config["allow_sample_rotation"],
                "rotation settings are only valid for rot192-i8i4")
    paths = {}
    for field in ("plan", "index", "out", "model_identity", "query_model", "sidecar", "validator", "context",
                  "seforim_db", "onnx_runtime", "rotation", "queries"):
        if config.get(field) is not None:
            paths[field] = checked_path(config[field], field, directory=field in ("plan", "index"), missing=field == "out")
            config[field] = str(paths[field])
    for field in ("sidecar", "validator"):
        require(os.access(paths[field], os.X_OK), f"{field} is not executable")
    if "queries" in paths:
        require(paths["queries"].stat().st_size <= 1 << 20, "pilot query file exceeds 1 MiB")
        queries = [line.strip() for line in paths["queries"].read_text(encoding="utf-8").splitlines() if line.strip()]
        require(1 <= len(queries) <= config["sample_queries"] and all(len(q.encode("utf-8")) <= 8192 for q in queries),
                "explicit pilot queries exceed the bounded query count/text size")
    return config, paths


def file_digest(path):
    value = state.fingerprint(Path(path))
    require(value.get("kind") == "file", f"expected a regular pilot file: {path}")
    return {"size": value["size"], "sha256": value["sha256"]}


def source_plan(plan):
    manifest = read_json(plan / "plan-manifest.json")
    require(isinstance(manifest, dict) and manifest.get("format") == "otzaria-vector-plan"
            and type(manifest.get("version")) is int and manifest["version"] == 1,
            "unsupported source plan format")
    require(isinstance(manifest.get("identity"), dict) and isinstance(manifest.get("counts"), dict),
            "source plan lacks identity/counts")
    require(isinstance(manifest.get("parity"), dict) and manifest["parity"].get("mismatches") == 0,
            "source plan parity did not pass")
    files = manifest.get("files")
    needed = {"records.bin", "books.json", "embed-manifest.json", "embed.jsonl"}
    require(isinstance(files, dict) and needed <= files.keys(), "source plan is missing digest-bound files")
    allowed = needed | {"tombstones.bin", "book-hashes.json"}
    require(not files.keys() - allowed, "source plan names an unsupported file")
    for name, expected in files.items():
        require(isinstance(expected, dict) and file_digest(plan / name) == expected,
                f"source plan file differs from its manifest: {name}")
    books = read_json(plan / "books.json")
    require(isinstance(books, list) and all(isinstance(b, str) and 1 <= len(b.encode("utf-8")) <= 65535 for b in books),
            "invalid source book list")
    require(all(a.encode("utf-8") < b.encode("utf-8") for a, b in zip(books, books[1:])),
            "source books must be in strict byte order")
    read_json(plan / "embed-manifest.json")  # Enforce the metadata cap before the common reader.
    embed = vs.read_embed_manifest(plan)
    require(embed["model"] == manifest["identity"].get("model"), "source model identity differs between plan manifests")
    integer(embed["model"].get("embedding_dim"), "embedding dimension", 1, MAX_DIMENSION)
    plan_reader.load_index(plan, embed)
    return manifest, books, embed


def source_records(source, manifest, books):
    """Stream and validate native occurrence records without changing their anchors."""
    path = source / "records.bin"
    with path.open("rb") as stream:
        header = stream.read(16)
        require(len(header) == 16 and header[:8] in (b"OXVREC1\n", b"OXVREC2\n"), "invalid source records header")
        width = 40 if header[:8] == b"OXVREC1\n" else 44
        count = struct.unpack_from("<Q", header, 8)[0]
        require(path.stat().st_size == 16 + count * width, "source record count differs from file size")
        require(manifest["counts"].get("records") == count, "source manifest record count differs")
        last = None
        for _ in range(count):
            row = stream.read(width)
            book, ordinal = struct.unpack_from("<II", row)
            window, flags = (row[8], row[9]) if width == 44 else (0, 0)
            sha = row[12:] if width == 44 else row[8:]
            position = (book, ordinal, window)
            require(book < len(books) and (last is None or position > last), "source record order/book is invalid")
            require(window < 255 and flags in (0, 1) and not (flags and window), "invalid source window flags")
            require(not window or (last is not None and last[:2] == position[:2]), "source window has no first-window anchor")
            if width == 44:
                require(row[10:12] == b"\0\0", "source record padding is not zero")
            last = position
            yield book, ordinal, window, flags, sha


def applicability(plan):
    """Find whether new keys have native first-window anchors, using bounded RAM.

    An auxiliary-only plan cannot exercise the existing retrieval pilot. This is
    an explicit non-applicable result, never a passing qualification. Production
    G3/G4/G6 still decide whether the complete assembled family can be published.
    """
    plan = checked_path(str(plan), "plan", directory=True)
    manifest, books, embed = source_plan(plan)
    with tempfile.TemporaryDirectory(prefix="pilot-applicability-", dir=plan.parent) as temporary:
        with closing(sqlite3.connect(str(Path(temporary) / "keys.sqlite"))) as database:
            database.execute("PRAGMA cache_size=-4096")
            database.execute("CREATE TABLE pending (digest BLOB PRIMARY KEY, "
                             "native INTEGER NOT NULL DEFAULT 0, seen INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID")
            for position, line in plan_reader.read_window(plan, embed, 0, embed["records"]):
                record = vs.check_record(position, json.loads(line))
                database.execute("INSERT INTO pending(digest) VALUES (?)", (record.digest,))
            batch, seen = [], []
            minimum = min(50, embed["records"])
            native = 0

            def mark():
                nonlocal native
                if batch:
                    placeholders = ",".join("?" for _ in batch)
                    native += database.execute(
                        f"UPDATE pending SET native=1 WHERE native=0 AND digest IN ({placeholders})", batch).rowcount
                    batch.clear()

            def mark_seen():
                if seen:
                    placeholders = ",".join("?" for _ in seen)
                    database.execute(f"UPDATE pending SET seen=1 WHERE seen=0 AND digest IN ({placeholders})", seen)
                    seen.clear()

            for _, _, window, _, digest in source_records(plan, manifest, books):
                seen.append(digest)
                if len(seen) == 500:
                    mark_seen()
                if window == 0:
                    batch.append(digest)
                    if len(batch) == 500:
                        mark()
                        if native >= minimum:
                            break
            mark()
            mark_seen()
            if native == 0:
                require(database.execute("SELECT count(*) FROM pending WHERE seen=0").fetchone()[0] == 0,
                        "a pending key is absent from the source plan records")
    require(native == 0 or native >= minimum,
            f"plan has only {native} native first-window keys; at least {minimum} are required before inference")
    return {"applicable": native > 0, "native_first_window_keys_at_least": native,
            "pending_keys": embed["records"], "requires_full_validation": True}


def subset_plan(source, destination, manifest, books, embed, digests):
    """Stream the source once, retaining one native window-0 occurrence per key.

    Repeated common keys cannot expand the pilot's occurrence count. Auxiliary
    windows cannot be detached from unavailable first-window anchors. They are
    excluded explicitly, with a minimum independently measured key count.
    """
    wanted = set(digests)
    selected = {}
    present = set()
    for book, ordinal, window, flags, sha in source_records(source, manifest, books):
        if sha in wanted:
            present.add(sha)
        if window == 0 and sha in wanted and sha not in selected:
            selected[sha] = (book, ordinal, flags, sha)
    require(present == wanted, "a sampled shard key is absent from the source plan records")
    minimum = min(50, len(wanted))
    require(len(selected) >= minimum,
            f"pilot has {len(selected)} native first-window keys; at least {minimum} are required; "
            "retain this shard and select a larger/appropriate bounded qualification sample")
    rows = sorted(selected.values(), key=lambda row: row[:2])
    original_books = sorted({row[0] for row in rows})
    remap = {old: new for new, old in enumerate(original_books)}
    destination.mkdir()
    with (source / "records.bin").open("rb") as stream:
        magic = stream.read(8)
    width = 40 if magic == b"OXVREC1\n" else 44
    payload = bytearray(magic + struct.pack("<Q", len(rows)))
    for book, ordinal, flags, sha in rows:
        payload += struct.pack("<II", remap[book], ordinal)
        if width == 44:
            payload += bytes((0, flags, 0, 0))
        payload += sha
    (destination / "records.bin").write_bytes(payload)
    state.atomic_json(destination / "books.json", [books[book] for book in original_books])
    (destination / "embed.jsonl").write_bytes(b"")
    limited_embed = {**embed, "records": 0, "plan_sha256": hashlib.sha256(b"").hexdigest()}
    state.atomic_json(destination / "embed-manifest.json", limited_embed)
    (destination / "tombstones.bin").write_bytes(b"OXVKEYS1" + struct.pack("<Q", 0))
    limited = copy.deepcopy(manifest)
    limited.update(previous=None, parity={"checked": 0, "mismatches": 0},
                   counts={"records": len(rows), "books": len(original_books), "unique": len(rows),
                           "reused": 0, "to_ship": len(rows), "to_embed": 0, "revived": len(rows),
                           "tombstones": 0, "foreign_pairs": 0},
                   files={name: file_digest(destination / name) for name in
                          ("records.bin", "books.json", "embed.jsonl", "embed-manifest.json", "tombstones.bin")})
    state.atomic_json(destination / "plan-manifest.json", limited)
    return {"keys": len(rows), "occurrences": len(rows), "books": len(original_books),
            "source_shard_keys": len(wanted), "excluded_auxiliary_window_keys": len(wanted) - len(rows)}


def bounded_shard(source, destination, manifest, maximum):
    """Copy an exact prefix, retaining its original verified worker/parity policy."""
    count = min(maximum, manifest["records"])
    require(count > 0, "a retrieval pilot cannot use an empty shard")
    destination.mkdir()
    limited = dict(manifest, records=count, take=count)
    for name, width, field in ((vs.KEYS_FILE, 32, "keys_sha256"),
                               (vs.VECTORS_FILE, manifest["dim"] * 4, "vectors_sha256")):
        with (source / name).open("rb") as stream:
            data = stream.read(count * width)
        require(len(data) == count * width, "committed pilot source became truncated")
        (destination / name).write_bytes(data)
        limited[field] = hashlib.sha256(data).hexdigest()
    if (source / vs.PARITY_DOCUMENT_FILE).exists():
        shutil.copyfile(source / vs.PARITY_DOCUMENT_FILE, destination / vs.PARITY_DOCUMENT_FILE)
    state.atomic_json(destination / vs.SHARD_MANIFEST_FILE, limited)
    keys = (destination / vs.KEYS_FILE).read_bytes()
    digests = [keys[i:i + 32] for i in range(0, len(keys), 32)]
    require(len(set(digests)) == count, "pilot shard repeats a key")
    require(len({key[:16] for key in digests}) == count, "pilot SHA keys collide by their 16-byte prefix")
    return digests


def command(arguments, log, timeout):
    with log.open("wb") as stream:
        try:
            result = subprocess.run([str(a) for a in arguments], stdin=subprocess.DEVNULL,
                                    stdout=stream, stderr=subprocess.STDOUT, timeout=timeout, check=False,
                                    env={**os.environ, "TMPDIR": str(log.parent)})
        except subprocess.TimeoutExpired as error:
            raise PilotError(f"retrieval pilot command exceeded {timeout}s; see {log}") from error
    require(result.returncode == 0, f"retrieval pilot command exited {result.returncode}; see {log}")


def sync_attempt(root):
    """Durably commit bounded sample/output files before the receipt rename."""
    paths = sorted(root.rglob("*"))
    for path in paths:
        require(not path.is_symlink(), "pilot output contains a symbolic link")
        if path.is_file():
            with path.open("rb") as stream:
                os.fsync(stream.fileno())
    if os.name == "posix":
        for directory in [*[p for p in reversed(paths) if p.is_dir()], root]:
            fd = os.open(directory, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
            try:
                os.fsync(fd)
            finally:
                os.close(fd)


def validate_report(report_path, release_path, config, counts):
    report = read_json(report_path)
    release = read_json(release_path / "release.json")
    require(report.get("tool") == "validate_semantic_vectors" and report.get("reportVersion") == 1
            and report.get("passed") is True and sorted(report.get("skipped", [])) == ["G3", "G4"],
            "pilot validator did not report the explicit G6-only scope")
    gates = report.get("gates")
    require(isinstance(gates, list) and len(gates) == 3 and {g.get("gate") for g in gates} == {"G3", "G4", "G6"},
            "pilot validator report has missing/duplicate gates")
    for gate in gates:
        require(gate.get("status") == ("passed" if gate["gate"] == "G6" else "skipped"),
                "pilot G6 did not pass or its source gates were not explicitly skipped")
    gate = next(g for g in gates if g["gate"] == "G6")
    metrics = gate.get("metrics", {})
    for k, floor in (("10", config["min_recall_10"]), ("50", config["min_recall_50"])):
        measured, declared = metrics.get("recallAt" + k), metrics.get("minRecallAt" + k)
        require(type(measured) in (float, int) and math.isfinite(measured) and floor <= measured <= 1
                and declared == floor, "pilot retrieval did not meet the requested floor")
    require(metrics.get("exactKeys") == counts["keys"] and metrics.get("queries", 0) > 0,
            "pilot exact reference cardinality differs or no queries were measured")
    require(type(metrics.get("queries")) is int and metrics["queries"] <= config["sample_queries"],
            "pilot query count exceeded its bound")
    query = Path(config["query_model"])
    require(metrics.get("queryPackage", {}).get("checksum") == model_package.package_checksum(query.parent, query.name),
            "pilot report names a different query package")
    for field in ("queryTextSha256", "queryVectorSha256"):
        require(vs._is_hex(metrics.get(field), 64), f"pilot omitted {field}")
    info = report.get("set", {})
    require(info.get("identityDigest") == release.get("identityDigest") and info.get("slotsLive") == counts["keys"]
            and info.get("segments") == 1 and info.get("slotsDead") == 0,
            "pilot report does not describe its isolated release")
    require(report.get("releases") == [str(release_path)] and release.get("kind") == "base",
            "pilot report names another release")
    require(release.get("identity", {}).get("store", {}).get("vector_precision") == config["codec"],
            "pilot release used a different codec")
    return metrics


def run(config_path: Path, committed_shard_path: Path):
    config_path = checked_path(str(config_path), "configuration")
    config, paths = configuration(config_path)
    source = checked_path(str(committed_shard_path), "committed shard", directory=True)
    out = paths["out"]
    inputs = [config_path, source, *[p for key, p in paths.items() if key != "out"]]
    tokenizer = paths["query_model"].parent / model_package.TOKENIZER_FILE
    inputs.append(checked_path(str(tokenizer), "query tokenizer"))
    for path in inputs:
        require(out != path and out not in path.parents and path not in out.parents,
                "pilot output must be disjoint from every immutable input")
    require(not out.exists() or out.is_dir(), "pilot output is not a directory")
    owner = out / "pilot-owner.json"
    if out.exists():
        require(owner.is_file() and read_json(owner).get("format") == FORMAT,
                "refusing to adopt an unrelated pilot output directory")
    else:
        out.mkdir(parents=True)
        state.atomic_json(owner, {"format": FORMAT, "publication_eligible": False})
    manifest, books, embed = source_plan(paths["plan"])
    identity = read_json(paths["model_identity"])
    require(all(identity.get(key) == embed["model"].get(key) for key in (*vs.MODEL_FIELDS, "query_max_tokens")),
            "pilot model identity differs from the committed shard's plan")
    query_checksum = model_package.package_checksum(paths["query_model"].parent, paths["query_model"].name)
    require(any(p.get("checksum") == query_checksum for p in embed["model"]["query_packages"]),
            "pilot query package is not an authenticated family package")
    read_json(source / vs.SHARD_MANIFEST_FILE)
    if (source / vs.PARITY_DOCUMENT_FILE).exists():
        read_json(source / vs.PARITY_DOCUMENT_FILE)
    shard, shard_guard = shard_jobs.verify_shard(source, paths["plan"], embed)
    fingerprints = state.inventory([str(p) for p in inputs])
    body = {"config": config, "inputs": fingerprints, "passage_package": embed["passage_package"],
            "query_package_sha256": query_checksum, "helper_sha256": state.sha256(Path(__file__))}
    binding = digest_json(body)
    receipt_path = out / "receipt.json"
    if receipt_path.exists():
        receipt = read_json(receipt_path)
        if (receipt.get("binding") == binding and receipt.get("format") == FORMAT and receipt.get("passed") is True
                and receipt.get("publication_eligible") is False and receipt.get("requires_full_validation") is True
                and receipt.get("inputs") == body):
            attempt = checked_path(str(out / receipt.get("attempt", "")), "pilot attempt", directory=True)
            require(attempt.parent == out and attempt.name.startswith("attempt-"), "invalid pilot receipt attempt")
            require(state.fingerprint(attempt) == receipt.get("outputs"), "committed pilot output is corrupt")
            metrics = validate_report(attempt / "retrieval.json", attempt / "release", config, receipt["counts"])
            shard_guard.check()
            return {**receipt, "cache_hit": True, "retrieval": metrics}
        receipt_path.rename(out / ("obsolete-receipt-" + uuid.uuid4().hex + ".json"))
    reserve_gib = float(os.environ.get("VECTORS_CAPACITY_RESERVE_GIB", "2"))
    require(math.isfinite(reserve_gib) and reserve_gib >= 0, "pilot capacity reserve must be finite and nonnegative")
    required = capacity.pilot_storage_bound(embed["model"]["embedding_dim"],
        min(config["max_keys"], shard["records"]), config["codec"] == "rot192-i8i4")
    host = capacity.host_volume(os.environ.get("VECTORS_WORK_HOST_FREE_PATH") or os.environ.get("VECTORS_HOST_FREE_PATH"))
    checks = capacity.check(out, required, int(reserve_gib * capacity.GIB), host)
    admitted = all(check["passed"] for check in checks)
    state.atomic_json(out / "capacity.json", {"format": "otzaria-vector-capacity-v1", "stage": "retrieval-pilot",
        "additional_bytes": required, "checks": checks, "passed": admitted})
    require(admitted, "insufficient disk headroom for the isolated retrieval pilot; committed shards are retained")
    attempt = out / ("attempt-" + uuid.uuid4().hex)
    attempt.mkdir()
    state.atomic_json(attempt / "scope.json", {"format": FORMAT, "publication_eligible": False,
        "scope": "bounded-first-window-codec-retrieval", "alias_policy": "disabled-in-pilot",
        "requires_full_validation": ["G3", "G4", "G6"], "binding": binding})
    sampled = attempt / "sample-shard"
    digests = bounded_shard(source, sampled, shard, config["max_keys"])
    shard_jobs.verify_shard(sampled, paths["plan"], embed)
    limited_plan = attempt / "plan"
    counts = subset_plan(paths["plan"], limited_plan, manifest, books, embed, digests)
    warehouse, release = attempt / "warehouse", attempt / "release"
    cli, timeout = paths["sidecar"], config["timeout_seconds"]
    # An import, without --plan: given a plan, warehouse-add refuses shards that do not cover all of
    # its embed.jsonl, and the sample covers its first max_keys records only. Each sampled key was
    # checked against its plan position above, by verify_shard.
    command([cli, "warehouse-add", "--create", "--warehouse", warehouse, "--model", paths["model_identity"],
             "--passage-quantization", embed["passage_package"]["quantization"],
             "--shards", sampled], attempt / "warehouse.log", timeout)
    rotation = paths.get("rotation")
    if config["codec"] == "rot192-i8i4" and rotation is None:
        rotation = attempt / "sample-rotation.bin"
        command([cli, "fit-rotation", "--warehouse", warehouse, "--sample", len(digests), "--out", rotation],
                attempt / "rotation.log", timeout)
    assemble = [cli, "assemble", "--kind", "base", "--verify", "--plan", limited_plan,
                "--warehouse", warehouse, "--codec", config["codec"], "--out", release,
                "--created-at", manifest["created_at"], "--built-by",
                json.dumps({"scope": FORMAT, "publicationEligible": False}, separators=(",", ":"))]
    if rotation:
        assemble += ["--rotation", rotation]
    command(assemble, attempt / "assembly.log", timeout)
    validate = [paths["validator"], "--index", paths["index"], "--release", release,
                "--warehouse", warehouse, "--model", paths["query_model"], "--model-identity", paths["model_identity"],
                "--skip", "G3", "--skip", "G4", "--sample-queries", config["sample_queries"],
                "--min-recall-10", config["min_recall_10"], "--min-recall-50", config["min_recall_50"],
                "--threads", config["threads"], "--query-batch", min(8, config["sample_queries"]),
                "--report", attempt / "retrieval.json"]
    for field, flag in (("seforim_db", "--seforim-db"), ("onnx_runtime", "--onnx-runtime"), ("queries", "--queries")):
        if field in paths:
            validate += [flag, paths[field]]
    command(validate, attempt / "retrieval.log", timeout)
    metrics = validate_report(attempt / "retrieval.json", release, config, counts)
    shard_guard.check()
    require(state.inventory([str(p) for p in inputs]) == fingerprints, "immutable pilot input changed during qualification")
    sync_attempt(attempt)
    receipt = {"format": FORMAT, "binding": binding, "inputs": body, "attempt": attempt.name,
               "counts": counts, "outputs": state.fingerprint(attempt), "passed": True,
               "publication_eligible": False, "requires_full_validation": True,
               "alias_policy": "disabled-in-pilot", "rotation_is_final": not bool(rotation and "rotation" not in paths),
               "rotation_sha256": state.sha256(rotation) if rotation else None,
               "retrieval": metrics}
    state.atomic_json(receipt_path, receipt)
    return {**receipt, "cache_hit": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check-plan", type=Path)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--shard", type=Path)
    args = parser.parse_args()
    if args.check_plan:
        if args.config or args.shard:
            parser.error("--check-plan cannot be combined with --config or --shard")
        print(json.dumps(applicability(args.check_plan), sort_keys=True))
        return
    if not args.config or not args.shard:
        parser.error("--config and --shard are required for a pilot run")
    result = run(args.config, args.shard)
    print(json.dumps({key: result[key] for key in ("format", "passed", "binding", "counts", "cache_hit", "retrieval")}, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (PilotError, vs.ContractError, model_package.PackageError, OSError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
        raise SystemExit(f"retrieval pilot failed: {error}")
