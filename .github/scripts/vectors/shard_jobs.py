#!/usr/bin/env python3
"""Verify retained shards and queue missing immutable plan intervals.

The caller must hold the driver's state lock. Committed manifests are never
overwritten or silently adopted after corruption. Incomplete directories move
intact only after every completed shard has passed verification.
"""
import argparse
import datetime
import json
import math
import os
from pathlib import Path
import re
import uuid

import plan_reader
import vector_shard as vs
from worker_session import ImmutableInputs
from embed_worker import COMPACT_GRAPH_SHA, GOLDEN_TEXTS


def require(condition, message):
    if not condition:
        raise vs.ContractError(message)


def regular(path):
    require(path.is_file() and not path.is_symlink(), f"not a regular retained file: {path}")
    return path


def read(path):
    value = json.loads(regular(path).read_text(encoding="utf-8"))
    require(isinstance(value, dict), f"expected an object in retained evidence: {path}")
    return value


def number(value, name, minimum=0):
    require(type(value) is int and value >= minimum, f"{name} must be an integer >= {minimum}")
    return value


def cosine(value):
    return type(value) in (int, float) and math.isfinite(value) and vs.PARITY_MIN_COSINE <= value <= 1 + 1e-9


def check_gpu_evidence(shard, manifest, plan_dir, plan):
    certificate = manifest.get("parity")
    require(isinstance(certificate, dict), f"{shard.name}: missing GPU parity")
    number(certificate.get("samples"), "parity samples", vs.PARITY_MIN_SAMPLES)
    require(cosine(certificate.get("min_cosine")) and cosine(certificate.get("mean_cosine")) and
            certificate["min_cosine"] <= certificate["mean_cosine"] + 1e-12,
            f"{shard.name}: invalid parity statistics")
    document_path = regular(shard / vs.PARITY_DOCUMENT_FILE)
    require(vs.sha256_file(document_path) == certificate.get("document_sha256"),
            f"{shard.name}: parity document digest differs")
    document = read(document_path)
    require(document.get("format") == "seforim-gpu-worker-parity" and document.get("version") == 1 and
            document.get("plan_sha256") == plan["plan_sha256"] and document.get("passage_package") == plan["passage_package"] and
            document.get("worker") == manifest["worker"], f"{shard.name}: parity identity differs")
    golden = read(GOLDEN_TEXTS)["cases"]
    golden_info = document.get("golden_texts")
    require(isinstance(golden_info, dict), f"{shard.name}: missing golden sample evidence")
    reported_golden = golden_info.get("cases")
    require(isinstance(reported_golden, list) and len(reported_golden) == len(golden),
            f"{shard.name}: golden sample coverage differs")
    for expected, actual in zip(golden, reported_golden):
        require(isinstance(actual, dict) and actual.get("name") == expected["name"] and
                actual.get("input_utf8_sha256") == expected["input_utf8_sha256"],
                f"{shard.name}: golden input changed")
    wanted = vs.sample_positions(plan["plan_sha256"], plan["records"], certificate["samples"] - len(golden))
    samples = document.get("plan_samples")
    require(isinstance(samples, list) and len(samples) == len(wanted) and
            len(golden) + len(samples) == certificate["samples"], f"{shard.name}: sample count differs")
    actual_rows = vs.read_positions(plan_dir, wanted)
    for expected, actual in zip(actual_rows, samples):
        require(isinstance(actual, dict) and actual.get("position") == expected.position and
                actual.get("embedding_text_sha256") == expected.digest.hex(),
                f"{shard.name}: sampled plan input differs")
    values = [row.get("cosine") for row in reported_golden + samples]
    require(all(cosine(value) for value in values), f"{shard.name}: invalid individual sample cosine")
    minimum, mean = min(values), math.fsum(values) / len(values)
    for key, actual in (("min_cosine", minimum), ("mean_cosine", mean)):
        require(type(document.get(key)) in (int, float) and math.isfinite(document[key]) and
                abs(document[key] - actual) <= 1e-12 and abs(certificate[key] - actual) <= 1e-12,
                f"{shard.name}: parity aggregates do not match samples")
    qualification = manifest["worker"].get("gpu_qualification")
    if qualification is not None:
        import gpu_autotune
        require(isinstance(qualification, dict) and isinstance(qualification.get("report"), str),
                f"{shard.name}: malformed GPU qualification")
        report_name = Path(qualification.get("report", "")).name
        require(re.fullmatch(r"[0-9a-f]{64}\.json", report_name) is not None,
                f"{shard.name}: invalid qualification report name")
        report = read(plan_dir.parent / ".gpu-autotune" / report_name)
        body = report.get("body")
        require(isinstance(body, dict) and isinstance(body.get("fingerprint"), dict) and
                isinstance(body.get("reports"), list) and report.get("seal") == gpu_autotune.seal(body) and
                qualification.get("qualification_sha256") == report["seal"] and
                body.get("fingerprint", {}).get("package") == plan["passage_package"],
                f"{shard.name}: qualification evidence differs")
        qualified = []
        for row in body.get("reports", []):
            require(isinstance(row, dict), f"{shard.name}: malformed qualification candidate")
            candidate = dict(row)
            if isinstance(candidate.get("config"), list) and len(candidate["config"]) == 3:
                candidate["config"] = [*candidate["config"], "eager"]
            if gpu_autotune.qualified(candidate):
                qualified.append(candidate["config"])
        selected_info = qualification.get("selected", {})
        require(isinstance(selected_info, dict), f"{shard.name}: malformed selected configuration")
        selected = selected_info.get("config") or qualification.get("config")
        require(isinstance(selected, (list, tuple)), f"{shard.name}: missing selected configuration")
        selected = list(selected or [])
        if len(selected) == 3:
            selected.append("eager")
        used = manifest["worker"].get("gpu_configurations_used", [selected])
        require(selected in qualified and isinstance(used, list) and all(c in qualified for c in used),
                f"{shard.name}: an unqualified GPU configuration was used")
        require(minimum >= gpu_autotune.MIN_COSINE and
                type(document.get("max_abs")) in (int, float) and
                math.isfinite(document["max_abs"]) and 0 <= document["max_abs"] <= gpu_autotune.MAX_ABS and
                certificate.get("max_abs") == document["max_abs"],
                f"{shard.name}: strict qualified parity failed")


def verify_shard(shard, plan_dir, plan):
    manifest = read(shard / vs.SHARD_MANIFEST_FILE)
    require(manifest.get("format") == vs.SHARD_FORMAT and manifest.get("version") == 2,
            f"{shard.name}: unsupported shard format")
    skip = number(manifest.get("skip"), "skip")
    take = number(manifest.get("take"), "take", 1)
    count = number(manifest.get("records"), "records", 1)
    require(skip < plan["records"] and count == vs.owed(plan, skip, take),
            f"{shard.name}: shard interval is outside the plan or incomplete")
    require(manifest.get("plan_sha256") == plan["plan_sha256"] and
            manifest.get("model") == plan["model"] and manifest.get("passage_package") == plan["passage_package"] and
            manifest.get("dim") == plan["model"]["embedding_dim"],
            f"{shard.name}: plan/model/package/dimension differs")
    files = [shard / vs.SHARD_MANIFEST_FILE, regular(shard / vs.VECTORS_FILE), regular(shard / vs.KEYS_FILE)]
    frozen = ImmutableInputs(files)
    for filename, field, size in ((vs.VECTORS_FILE, "vectors_sha256", count * manifest["dim"] * 4),
                                  (vs.KEYS_FILE, "keys_sha256", count * 32)):
        path = shard / filename
        require(path.stat().st_size == size and vs.sha256_file(path) == manifest.get(field),
                f"{shard.name}/{filename}: size or digest differs")
    worker = manifest.get("worker", {})
    require(isinstance(worker, dict), f"{shard.name}: missing worker provenance")
    reference = worker.get("ep") == "cpu" and worker.get("mode") == "onnxruntime"
    if reference:
        require(worker.get("name") in ("otzaria-semantic-search", "seforim-onnx-cpu-worker") and
                all(isinstance(worker.get(k), str) and worker[k] for k in ("version", "device")),
                f"{shard.name}: untrusted exact CPU worker policy")
        if worker["name"] == "seforim-onnx-cpu-worker":
            require(worker.get("one_text_per_call") is True, f"{shard.name}: exact CPU graph call policy differs")
            if plan["model"]["family_id"] == "otzaria/Pardes-QA491-int8-384":
                require(worker.get("graph_sha256") == COMPACT_GRAPH_SHA,
                        f"{shard.name}: compact graph policy differs")
    else:
        frozen.add([shard / vs.PARITY_DOCUMENT_FILE])
        check_gpu_evidence(shard, manifest, plan_dir, plan)
    with (shard / vs.KEYS_FILE).open("rb") as keys:
        seen = 0
        for row in vs.read_window(plan_dir, skip, take):
            require(keys.read(32) == row.digest, f"{shard.name}: key does not match its plan position")
            seen += 1
        require(seen == count and keys.read(1) == b"", f"{shard.name}: key count differs")
    frozen.check()
    return manifest, frozen


def build_jobs(plan_dir, shards, window, output, checks=(), pilot_records=0):
    require(window > 0, "window must be positive")
    number(pilot_records, "pilot_records")
    plan_dir, shards, output = Path(plan_dir), Path(shards), Path(output)
    require(not shards.is_symlink(), "shards must not be a symlink")
    require(shards.resolve() != output.resolve() and shards.resolve() not in output.resolve().parents,
            "jobs output must be outside the shards tree")
    plan = vs.read_embed_manifest(plan_dir)
    frozen = ImmutableInputs([plan_dir / vs.EMBED_PLAN_FILE, plan_dir / vs.EMBED_MANIFEST_FILE])
    plan_reader.load_index(plan_dir, plan)  # SHA/count verification once; reusable immutable sparse index
    shards.mkdir(parents=True, exist_ok=True)
    complete, incomplete, occupied = [], [], set()

    def inspect(directory):
        """Sidecar multi-process output has committed cpu/shard-NNN children."""
        entries = sorted(directory.iterdir())
        require(all(not p.is_symlink() and (p.is_file() or p.is_dir()) for p in entries),
                f"unexpected entry or symlink in retained shard: {directory}")
        if (directory / vs.SHARD_MANIFEST_FILE).exists():
            # Match the importer's leaf rule; nested data under a committed
            # shard is not a second shard, but symlinks remain forbidden.
            require(not any(p.is_symlink() for p in directory.rglob("*")), f"symlink in retained shard: {directory}")
            manifest, guard = verify_shard(directory, plan_dir, plan)
            complete.append((manifest["skip"], manifest["skip"] + manifest["records"], directory, guard))
            return True, []
        has_committed, partial_children = False, []
        for child in (p for p in entries if p.is_dir()):
            committed, partials = inspect(child)
            has_committed |= committed
            partial_children.extend(partials)
        if has_committed:
            require(all(p.is_dir() for p in entries), f"unexpected files beside retained child shards: {directory}")
            return True, partial_children
        return False, [directory]  # preserve the entire uncommitted subtree intact

    for shard in sorted(shards.iterdir()):
        require(shard.is_dir() and not shard.is_symlink(), f"unexpected entry in shards: {shard}")
        occupied.add(shard.name)
        _, partials = inspect(shard)
        incomplete.extend(partials)
    complete.sort(key=lambda row: row[0])
    cursor, completed, missing = 0, 0, []
    for start, end, shard, guard in complete:
        require(start >= cursor, f"overlapping retained shard: {shard}")
        if start > cursor:
            missing.append((cursor, start))
        cursor = end
        completed += end - start
    if cursor < plan["records"]:
        missing.append((cursor, plan["records"]))
    jobs = []
    ordinal = 0
    for start, end in missing:
        while start < end:
            while f"s{ordinal:03d}" in occupied:
                ordinal += 1
            name = f"s{ordinal:03d}"
            occupied.add(name)
            # A final nominal take may exceed the remaining whole plan, like
            # existing workers; never cross a retained interval in the middle.
            selected = min(pilot_records, window) if pilot_records and completed == 0 and not jobs else window
            take = min(selected, end - start) if end != plan["records"] else selected
            jobs.append({"out": str((shards / name).absolute()), "skip": start, "take": take})
            start += min(take, end - start)
            ordinal += 1
    frozen.check()
    for _, _, _, guard in complete:
        guard.check()
    archived = []
    if incomplete:
        destination = shards.parent / "recovery-partials" / (
            datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:12])
        destination.mkdir(parents=True)
        for shard in incomplete:
            require(not (shard / vs.SHARD_MANIFEST_FILE).exists(), "shard committed during recovery; caller must hold state lock")
            target = destination / shard.relative_to(shards)
            target.parent.mkdir(parents=True, exist_ok=True)
            shard.rename(target)
            archived.append(str(target))
    result = {"format": "otzaria-embed-jobs", "version": 1, "plan_sha256": plan["plan_sha256"],
              "completed_records": completed, "jobs": jobs, "space_checks": list(checks),
              "retained_pilot_shard": str(complete[0][2].absolute()) if complete else None,
              "verified_shards": len(complete), "preserved_partial_directories": archived,
              "pilot_records": min(pilot_records, window, plan["records"]) if completed == 0 else 0}
    output.parent.mkdir(parents=True, exist_ok=True)
    vs.write_json_atomic(output, result)
    return result


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    for name in ("plan", "shards", "out"):
        ap.add_argument("--" + name, type=Path, required=True)
    ap.add_argument("--window", type=int, required=True)
    ap.add_argument("--pilot-records", type=int, default=0,
                    help="first atomic diagnostic window when no records are committed; zero preserves regular windows")
    ap.add_argument("--space-path", type=Path, action="append", default=[])
    ap.add_argument("--min-free-gb", type=int, default=40)
    ap.add_argument("--host-path", type=Path, action="append", default=[])
    ap.add_argument("--host-min-free-gb", type=int, default=15)
    a = ap.parse_args()
    if min(a.min_free_gb, a.host_min_free_gb) < 0:
        ap.error("space reserves cannot be negative")
    checks = [{"path": str(path), "min_free_gb": reserve} for paths, reserve in
              ((a.space_path, a.min_free_gb), (a.host_path, a.host_min_free_gb)) for path in paths]
    old = os.environ.get("OTZARIA_INDEXED_PLAN_READS")
    os.environ["OTZARIA_INDEXED_PLAN_READS"] = "1"
    try:
        result = build_jobs(a.plan, a.shards, a.window, a.out, checks, a.pilot_records)
        print(json.dumps({"completed_records": result["completed_records"], "verified_shards": result["verified_shards"],
                          "missing_windows": len(result["jobs"]), "jobs": str(a.out)}))
    finally:
        if old is None:
            os.environ.pop("OTZARIA_INDEXED_PLAN_READS", None)
        else:
            os.environ["OTZARIA_INDEXED_PLAN_READS"] = old


if __name__ == "__main__":
    try:
        main()
    except (vs.ContractError, OSError, ValueError, KeyError, TypeError) as error:
        print(f"shard recovery refused (committed work preserved): {error}", file=__import__("sys").stderr)
        raise SystemExit(2)

