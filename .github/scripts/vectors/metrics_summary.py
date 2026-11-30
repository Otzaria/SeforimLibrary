"""Collect bounded, text-free vector diagnostics on success, failure or cancellation."""
import argparse
import datetime
import fnmatch
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import tempfile
import time
from pipeline_state import atomic_json

MAX_METRICS_BYTES = 16 * 1024 ** 2
MAX_ARTIFACT_BYTES = 32 * 1024 ** 2
MAX_METADATA_BYTES = 2 * 1024 ** 2
VECTORS_JOB_NAMES = {"vectors", "Embed, assemble, verify, validate and publish the vectors"}


def timestamp(value):
    if (not isinstance(value, str) or len(value) > 40 or re.fullmatch(
            r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,6})?(?:Z|[+-]\d\d:\d\d)", value) is None):
        return None
    try:
        return datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def github_job_timing():
    """One optional GET; no workflow-start surrogate for job queue duration."""
    result = {"format": "otzaria-actions-job-timing-v1", "available": False,
              "reason": "not_github_actions", "job": None, "queue_seconds": None}
    if os.environ.get("GITHUB_ACTIONS") != "true":
        return result
    repo = os.environ.get("GITHUB_REPOSITORY", "")
    run, attempt = os.environ.get("GITHUB_RUN_ID", ""), os.environ.get("GITHUB_RUN_ATTEMPT", "")
    if (re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]{0,38}/[A-Za-z0-9_.-]{1,100}", repo) is None
            or repo.rsplit("/", 1)[-1] in (".", "..")
            or any(re.fullmatch(r"[1-9][0-9]{0,19}", value) is None for value in (run, attempt))
            or os.environ.get("GITHUB_JOB", "vectors") != "vectors"):
        return {**result, "reason": "invalid_job_context"}
    endpoint = f"repos/{repo}/actions/runs/{run}/attempts/{attempt}/jobs?per_page=100"
    projection = "{total_count, jobs: [.jobs[] | {id,name,runner_name,created_at,started_at,completed_at}]}"
    try:
        # Project away steps/log links inside gh; cap local parse/storage and
        # never persist stderr, auth environment, names or runner identifiers.
        with tempfile.TemporaryFile() as output:
            completed = subprocess.run(["gh", "api", "--method", "GET", endpoint, "--jq", projection],
                stdin=subprocess.DEVNULL, stdout=output, stderr=subprocess.DEVNULL, timeout=8,
                env={**os.environ, "GH_PROMPT_DISABLED": "1", "GH_HOST": "github.com"}, check=False)
            if completed.returncode:
                return {**result, "reason": "api_failed"}
            if output.tell() > MAX_METADATA_BYTES:
                return {**result, "reason": "response_exceeded_bound"}
            output.seek(0)
            document = json.loads(output.read(MAX_METADATA_BYTES))
    except subprocess.TimeoutExpired:
        return {**result, "reason": "api_timeout"}
    except (OSError, ValueError, TypeError):
        return {**result, "reason": "api_unavailable_or_invalid"}
    if (not isinstance(document, dict) or not isinstance(document.get("jobs"), list)
            or len(document["jobs"]) > 100 or type(document.get("total_count")) is not int
            or not 0 <= document["total_count"] <= 100):
        return {**result, "reason": "job_list_invalid_or_truncated"}
    runner = os.environ.get("RUNNER_NAME")
    candidates = [row for row in document["jobs"] if isinstance(row, dict)
                  and isinstance(row.get("name"), str) and row["name"] in VECTORS_JOB_NAMES
                  and (not runner or not row.get("runner_name") or row["runner_name"] == runner)]
    if len(candidates) != 1:
        return {**result, "reason": "vectors_job_not_unique"}
    row = candidates[0]
    if type(row.get("id")) is not int or not 0 < row["id"] < 10**20:
        return {**result, "reason": "invalid_job_id"}
    times = {key: timestamp(row.get(key)) for key in ("created_at", "started_at", "completed_at")}
    result["job"] = {"id": row["id"], **{key: row.get(key) if value is not None else None for key, value in times.items()}}
    invalid = any(row.get(key) is not None and value is None for key, value in times.items())
    if invalid:
        return {**result, "reason": "malformed_job_timestamp"}
    if times["created_at"] is None:
        return {**result, "reason": "created_at_missing_from_job_api"}
    if times["started_at"] is None:
        return {**result, "reason": "started_at_missing_from_job_api"}
    seconds = (times["started_at"] - times["created_at"]).total_seconds()
    if seconds < 0 or (times["completed_at"] is not None and times["completed_at"] < times["started_at"]):
        return {**result, "reason": "job_timestamps_out_of_order"}
    return {**result, "available": True, "reason": "job_created_to_started", "queue_seconds": seconds}


def bounded_json(path):
    if not path.is_file() or path.is_symlink() or path.stat().st_size > MAX_METADATA_BYTES:
        raise ValueError("metadata unavailable or exceeds bound")
    with path.open("rb") as stream:
        return json.loads(stream.read(MAX_METADATA_BYTES))


def stripped_context(path):
    document = bounded_json(path)
    if not isinstance(document, dict) or document.get("format") != "otzaria-vector-context-v1":
        raise ValueError("unsupported context")
    files, pending = [], list(document.get("files", {}).items())[:1024]
    while pending and len(files) < 512:
        name, value = pending.pop()
        if not isinstance(name, str) or not isinstance(value, dict):
            continue
        if (value.get("kind") == "file" and re.fullmatch(r"[0-9a-f]{64}", str(value.get("sha256", "")))
                and type(value.get("size")) is int and value["size"] >= 0):
            files.append({"name": Path(name).name[:255], "sha256": value["sha256"], "size": value.get("size")})
        elif value.get("kind") == "directory" and isinstance(value.get("files"), dict):
            pending.extend(list(value["files"].items())[:max(0, 1024 - len(pending))])
    values = {key: value for key, value in document.get("values", {}).items()
              if key in ("sidecar", "plugin", "passage", "query", "rotation")
              and isinstance(value, str) and re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", value)}
    with path.open("rb") as stream:
        raw = stream.read(MAX_METADATA_BYTES + 1)
    if len(raw) > MAX_METADATA_BYTES:
        raise ValueError("context exceeded metadata bound")
    return {"format": "otzaria-stripped-context-v1", "context_sha256": hashlib.sha256(raw).hexdigest(),
            "pin_digests": values, "files": sorted(files, key=lambda row: (row["name"], row["sha256"])),
            "truncated": bool(pending)}


def stripped_pilot_receipt(path):
    document = bounded_json(path)
    if not isinstance(document, dict) or document.get("format") != "otzaria-retrieval-pilot-v1":
        raise ValueError("unsupported pilot receipt")
    result = {"format": document["format"]}
    for key in ("binding", "rotation_sha256"):
        if isinstance(document.get(key), str) and re.fullmatch(r"[0-9a-f]{64}", document[key]):
            result[key] = document[key]
    for key in ("passed", "publication_eligible", "requires_full_validation", "rotation_is_final"):
        if type(document.get(key)) is bool:
            result[key] = document[key]
    if isinstance(document.get("attempt"), str) and re.fullmatch(r"attempt-[0-9a-f]{32}", document["attempt"]):
        result["attempt"] = document["attempt"]
    if document.get("alias_policy") == "disabled-in-pilot":
        result["alias_policy"] = document["alias_policy"]
    if isinstance(document.get("counts"), dict):
        result["counts"] = {key: value for key, value in document["counts"].items()
                            if key in ("keys", "occurrences", "books", "source_shard_keys", "excluded_auxiliary_window_keys")
                            and type(value) is int and value >= 0}
    return result


def children(path, limit=256):
    try:
        with os.scandir(path) as entries:
            result = []
            for number, entry in enumerate(entries):
                if number >= limit:
                    break
                if not entry.is_symlink():
                    result.append(Path(entry.path))
            return result
    except OSError:
        return []


def selected_reports(work):
    """Fixed report names/depths; latest and successful pilot attempts only."""
    candidates = [(work / "checkpoints/run-context.json", "context")]
    patterns = ("*-metrics.json", "capacity-*.json", "estimate.json", "backend-policy.json", "backup-result.json",
                "publisher-status.json", "validation-all.json", "completed.json", "publication-policy.json")
    families = [p for p in children(work) if p.is_dir() and not p.name.startswith(("retained.", "."))][:64]
    for family in families:
        recovery = sorted((p for p in children(family) if p.is_dir() and p.name.startswith("recovery-i8.")),
                          key=lambda p: p.stat().st_mtime_ns, reverse=True)[:1]
        for base in [family, *recovery]:
            for release in ("release", "delta"):
                for filename in ("gates.json", "validation.json", "validation-chain.json"):
                    candidates.append((base / release / filename, None))
            pilot = base / "retrieval-pilot"
            candidates.extend(((pilot / "capacity.json", None), (pilot / "receipt.json", "pilot")))
            attempts = [p for p in children(pilot) if p.is_dir() and re.fullmatch(r"attempt-[0-9a-f]{32}", p.name)]
            selected = sorted(attempts, key=lambda p: p.stat().st_mtime_ns, reverse=True)[:1]
            try:
                receipt = bounded_json(pilot / "receipt.json")
                name = receipt.get("attempt")
                if receipt.get("passed") is True and isinstance(name, str) and re.fullmatch(r"attempt-[0-9a-f]{32}", name):
                    successful = pilot / name
                    if successful not in selected:
                        selected.append(successful)
            except (OSError, ValueError, TypeError, AttributeError):
                pass
            for attempt in selected[:2]:
                for filename in ("scope.json", "retrieval.json", "release/gates.json"):
                    candidates.append((attempt / filename, None))
            for path in children(base, 1024):
                if any(fnmatch.fnmatchcase(path.name, pattern) for pattern in patterns):
                    candidates.append((path, "worker" if path.name == "worker-metrics.json" else None))
            candidates.extend((base / name, "context") for name in ("context.json", "profile-context.json"))
    return candidates[:2048]


def copy_reports(work, destination, budget):
    copied, omitted, seen = [], 0, set()
    for source, transform in selected_reports(work):
        try:
            relative = source.relative_to(work)
            if (source in seen or not source.is_file() or source.is_symlink()
                    or any(parent.is_symlink() for parent in source.parents if parent != work.parent)):
                continue
            seen.add(source)
            size = source.stat().st_size
            if size > budget:
                omitted += 1
                continue
            if transform == "context":
                payload = json.dumps(stripped_context(source), sort_keys=True).encode()
                relative = relative.with_name(relative.stem + "-digests.json")
            elif transform == "pilot":
                payload = json.dumps(stripped_pilot_receipt(source), sort_keys=True).encode()
                relative = relative.with_name("receipt-summary.json")
            elif transform == "worker":
                value = bounded_json(source)
                if not isinstance(value, dict):
                    raise ValueError("worker report must be an object")
                value.pop("configuration", None)  # no reconstructed argv/config paths
                payload = json.dumps(value, sort_keys=True).encode()
            else:
                with source.open("rb") as stream:
                    payload = stream.read(min(size, budget) + 1)
            if len(payload) > budget:
                omitted += 1
                continue
            target = destination / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(payload)
            budget -= len(payload)
            copied.append(relative.as_posix())
        except (OSError, ValueError, TypeError, AttributeError):
            omitted += 1  # partial/unavailable diagnostics cannot abort the collector
    return {"files": copied, "omitted_reports": omitted, "remaining_bytes": budget}


def nonnegative_number(value):
    return type(value) in (int, float) and 0 <= value <= 1e30 and math.isfinite(value)


def sampled_resources(value):
    """Optional diagnostics cannot invalidate the command's primary status."""
    if not isinstance(value, dict) or value.get("format") != "otzaria-sampled-resources-v1":
        return None
    required = ("process_samples", "peak_tree_rss_bytes", "peak_processes", "started_unix_s")
    if any(not nonnegative_number(value.get(key)) for key in required):
        return None
    filesystems = value.get("filesystems", [])
    if not isinstance(filesystems, list) or len(filesystems) > 16:
        return None
    for row in filesystems:
        if (not isinstance(row, dict) or not isinstance(row.get("device"), str)
                or re.fullmatch(r"[0-9]{1,20}:[0-9]{1,20}", row["device"]) is None
                or not isinstance(row.get("labels"), list) or len(row["labels"]) > 16
                or any(not isinstance(label, str) or re.fullmatch(r"[A-Za-z0-9_.-]{1,48}", label) is None
                       for label in row["labels"])
                or any(not nonnegative_number(row.get(key)) for key in
                       ("samples", "initial_used_bytes", "peak_used_bytes", "min_available_bytes", "capacity_bytes"))):
            return None
    fields = ("device", "labels", "samples", "initial_used_bytes", "peak_used_bytes",
              "min_available_bytes", "capacity_bytes")
    return {**{key: value[key] for key in required},
            "filesystems": [{key: row[key] for key in fields} for row in filesystems]}


def read_tail(path, limit):
    with path.open("rb") as stream:
        omitted = max(0, path.stat().st_size - limit)
        stream.seek(omitted)
        if omitted:
            stream.readline()  # never start with a truncated JSON object
        return stream.read(limit), omitted


def summarize(metrics):
    rows, invalid, omitted = [], 0, 0
    if metrics.is_file():
        raw, omitted = read_tail(metrics, MAX_METRICS_BYTES)
        for line in raw.decode("utf-8", errors="replace").splitlines():
            try:
                value = json.loads(line)
                if (not isinstance(value, dict) or not isinstance(value.get("phase", "unknown"), str)
                        or len(value.get("phase", "unknown")) > 200):
                    raise ValueError()
                for key in ("wall_s", "cpu_user_s", "cpu_system_s", "bytes", "max_rss_kib"):
                    number = value.get(key, 0)
                    if not nonnegative_number(number):
                        raise ValueError()
                rows.append(value)
            except ValueError:
                invalid += 1  # an interrupted final append is visible, not fatal
    phases, filesystems, invalid_resources = {}, {}, 0
    for row in rows:
        name = row.get("phase", "unknown")
        if name not in phases and len(phases) >= 1000:
            name = "other-phases"
        phase = phases.setdefault(name, {"wall_s": 0, "cpu_s": 0, "calls": 0, "failures": 0,
                                          "cache_hits": 0, "bytes": 0, "max_child_rss_kib": 0,
                                          "sampled_process_observations": 0,
                                          "max_sampled_tree_rss_bytes": 0, "sampled_peak_processes": 0})
        if row.get("kind") == "cache_hit" or row.get("cache_hit") is True:
            phase["cache_hits"] += 1
        phase["wall_s"] += row.get("wall_s", 0)
        phase["cpu_s"] += row.get("cpu_user_s", 0) + row.get("cpu_system_s", 0)
        phase["bytes"] += row.get("bytes", 0)
        phase["max_child_rss_kib"] = max(phase["max_child_rss_kib"], row.get("max_rss_kib", 0))
        if row.get("kind") == "command":
            phase["calls"] += 1
            phase["failures"] += int(row.get("exit_code", 0) != 0)
        sampled = sampled_resources(row.get("sampled_resources"))
        if sampled is None:
            invalid_resources += int("sampled_resources" in row)
            continue
        phase["sampled_process_observations"] += sampled["process_samples"]
        phase["max_sampled_tree_rss_bytes"] = max(phase["max_sampled_tree_rss_bytes"], sampled["peak_tree_rss_bytes"])
        phase["sampled_peak_processes"] = max(phase["sampled_peak_processes"], sampled["peak_processes"])
        for volume in sampled["filesystems"]:
            device = volume["device"]
            if device not in filesystems:
                if len(filesystems) >= 128:
                    continue
                filesystems[device] = {**volume, "labels": list(volume["labels"]),
                                       "first_sampled_unix_s": sampled["started_unix_s"]}
            else:
                combined = filesystems[device]
                combined["samples"] += volume["samples"]
                combined["labels"] = sorted(set(combined["labels"] + volume["labels"]))[:16]
                combined["min_available_bytes"] = min(combined["min_available_bytes"], volume["min_available_bytes"])
                combined["peak_used_bytes"] = max(combined["peak_used_bytes"], volume["peak_used_bytes"])
                if sampled["started_unix_s"] < combined["first_sampled_unix_s"]:
                    combined["first_sampled_unix_s"] = sampled["started_unix_s"]
                    combined["initial_used_bytes"] = volume["initial_used_bytes"]
            filesystems[device]["max_used_growth_bytes"] = max(
                0, filesystems[device]["peak_used_bytes"] - filesystems[device]["initial_used_bytes"])
    return {"format": "otzaria-vector-run-metrics-v1", "phases": phases,
            "events": len(rows), "truncated_or_invalid_lines": invalid, "omitted_prefix_bytes": omitted,
            "sampled_filesystems": list(filesystems.values()), "invalid_sampled_resource_events": invalid_resources,
            "runtime": {"python": platform.python_version(), "system": platform.platform(),
                        "commit": os.environ.get("GITHUB_SHA"), "run": os.environ.get("GITHUB_RUN_ID"),
                        "attempt": os.environ.get("GITHUB_RUN_ATTEMPT")},
            "notes": ["Concurrent phases overlap; do not sum phase walls as end-to-end time.",
                      "Legacy child RSS is the largest reported child, not aggregate concurrent process RSS.",
                      "Sampled tree RSS sums resident pages and may double-count pages shared by processes; short peaks can be missed.",
                      "Filesystem minima and high-water include unrelated writers, grouped by device; growth uses the first retained sample.",
                      "GPU VRAM remains a separate worker measurement.",
                      "Resource I/O counters report OS block operations, not logical bytes read."]}


def write_diagnostics(args):
    args.out.mkdir(parents=True, exist_ok=True)
    report = summarize(args.metrics)
    report["github_job_timing"] = github_job_timing()
    atomic_json(args.out / "run-metrics.json", report)
    if args.metrics.is_file():
        raw, _ = read_tail(args.metrics, MAX_METRICS_BYTES)
        (args.out / "events.jsonl").write_bytes(raw)
    # No plans, texts, tokens, source snapshots, credentials, argv or model files.
    # Reserve bounded space for the <=1001-row Markdown summary added below.
    budget = MAX_ARTIFACT_BYTES - 1024 ** 2 - sum(p.stat().st_size for p in args.out.iterdir() if p.is_file())
    selection = copy_reports(args.work, args.out, budget)
    lines = ["\n### Vector build measurements\n",
             "Phase walls overlap. Sampled tree RSS includes descendants, can count shared pages twice, and can miss short peaks. Legacy child RSS is separate; GPU VRAM remains in worker reports.\n",
             "| Phase | Wall (s) | CPU (s) | Peak child MiB | Sampled tree MiB | Cache hits | Failures |",
             "|---|---:|---:|---:|---:|---:|---:|"]
    for name, phase in sorted(report["phases"].items()):
        name = name.replace("|", "\\|").replace("\n", " ").replace("\r", " ").replace("`", "'")
        tree = f"{phase['max_sampled_tree_rss_bytes']/1024**2:.1f}" if phase["sampled_process_observations"] else "unavailable"
        lines.append(f"| `{name}` | {phase['wall_s']:.2f} | {phase['cpu_s']:.2f} | {phase['max_child_rss_kib']/1024:.1f} | {tree} | {phase['cache_hits']} | {phase['failures']} |")
    if not report["phases"]:
        lines.append("| No phase started | 0 | 0 | 0 | unavailable | 0 | 0 |")
    if report["sampled_filesystems"]:
        lines.extend(["\nFilesystem pressure includes all writers on each device; growth is relative to its first retained sample.\n",
                      "| Device / labels | Min available GiB | Peak used GiB | Observed growth MiB |",
                      "|---|---:|---:|---:|"])
        for volume in report["sampled_filesystems"]:
            label = volume["device"] + " / " + ", ".join(volume["labels"])
            lines.append(f"| {label} | {volume['min_available_bytes']/1024**3:.2f} | {volume['peak_used_bytes']/1024**3:.2f} | {volume['max_used_growth_bytes']/1024**2:.1f} |")
    lines.append(f"\nIncomplete JSONL lines: {report['truncated_or_invalid_lines']}.\n")
    timing = report["github_job_timing"]
    if timing["available"]:
        lines.append(f"Job queue: {timing['queue_seconds']:.2f} seconds between this job's API created_at and started_at.\n")
    else:
        lines.append("Job queue time unavailable (" + timing["reason"] + "). No workflow-start estimate is substituted.\n")
    lines.append(f"Selected diagnostic reports: {len(selection['files'])}; omitted/unavailable: {selection['omitted_reports']}.\n")
    if report['omitted_prefix_bytes']:
        lines.append(f"Only the bounded tail was summarized; {report['omitted_prefix_bytes']} earlier bytes omitted.\n")
    (args.out / "summary.md").write_text("\n".join(lines))
    if args.summary:
        with args.summary.open("a") as stream:
            stream.write("\n".join(lines))
    print(json.dumps({"events": report["events"], "phases": len(report["phases"])}))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--metrics", type=Path, required=True)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--summary", type=Path)
    args = parser.parse_args(argv)
    destination = args.out.absolute()
    # This directory is a generated artifact. Rebuild it as one bounded set so
    # retries cannot retain old reports beyond the 32 MiB limit. Source work and
    # event files must never be inside the replaced diagnostics directory.
    if (destination.is_symlink() or (destination.exists() and not destination.is_dir())
            or destination.resolve() == args.work.resolve() or destination.resolve() in args.work.resolve().parents
            or destination.resolve() == args.metrics.resolve() or destination.resolve() in args.metrics.resolve().parents):
        parser.error("diagnostics output must be a separate generated directory")
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="vector-diagnostics-", dir=destination.parent) as temporary:
        staging, previous = Path(temporary) / "next", Path(temporary) / "previous"
        args.out = staging
        write_diagnostics(args)
        if destination.exists():
            destination.rename(previous)
        try:
            staging.rename(destination)
        except OSError:
            if previous.exists():
                previous.rename(destination)
            raise


if __name__ == "__main__":
    main()
