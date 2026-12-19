#!/usr/bin/env python3
"""Choose a backend only from a matching, measured benchmark receipt.

No profile is shipped as a universal CPU/GPU crossover. Missing, stale or
out-of-range measurements fall back to the driver's existing 50k policy.
"""
import argparse
import hashlib
import importlib.metadata
import json
from pathlib import Path
import platform
import statistics

from worker_metrics import available_cpus
import vector_shard as vs

HERE = Path(__file__).resolve().parent
SOURCES = ("embed_worker.py", "reference.py", "onnx_cpu_worker.py", "torch_bert.py", "torch_daas.py",
           "vector_shard.py", "plan_reader.py", "model_package.py", "worker_metrics.py",
           "gpu_autotune.py", "worker_session.py", "worker_policy.py", "benchmark_worker.py")


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def valid_configuration(backend, config):
    common = {"chunk", "prefetch_chunks", "cpu_memory_mib", "tokenizer_threads"}
    allowed = common | ({"cpu_procs", "cpu_threads", "cpu_ipc_batch"} if backend == "cpu" else
                        {"mode", "token_budget", "max_batch", "parity_procs"})
    if not isinstance(config, dict) or not set(config) <= allowed:
        return False
    for key, value in config.items():
        if key == "mode":
            if value not in ("fp32", "mixed"):
                return False
        elif type(value) is not int or value < (0 if key in ("prefetch_chunks", "tokenizer_threads", "parity_procs") else 1):
            return False
        elif key == "prefetch_chunks" and value > 2:
            return False
    return True


def identity(plan, model_kind, probe_gpu=True):
    runtime = {}
    for package in ("numpy", "onnxruntime", "torch", "tokenizers"):
        try:
            runtime[package] = importlib.metadata.version(package)
        except importlib.metadata.PackageNotFoundError:
            runtime[package] = None
    cpu = platform.processor()
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip()
                break
    except OSError:
        pass
    gpu = None
    if probe_gpu and runtime["torch"]:
        import torch
        if torch.cuda.is_available():
            props = torch.cuda.get_device_properties(0)
            gpu = {"name": props.name, "memory": props.total_memory, "hip": str(torch.version.hip)}
    return {"model_kind": model_kind, "model_sha256": digest(plan["model"]),
            "passage_package": plan["passage_package"], "runtime": runtime,
            "hardware": {"arch": platform.machine(), "cpu": cpu,
                         "available_cpus": available_cpus(), "gpu": gpu},
            "sources": {name: vs.sha256_file(HERE / name) for name in SOURCES}}


def summarize(rows):
    """Only successful, quality-checked runs contribute to a policy point."""
    grouped = {}
    if not isinstance(rows, list):
        return []
    for row in rows:
        if (not isinstance(row, dict) or row.get("status") != "complete" or row.get("quality_passed") is not True
                or row.get("backend") not in ("cpu", "gpu")
                or type(row.get("records")) is not int or row["records"] < 1
                or not valid_configuration(row["backend"], row.get("configuration"))
                or "wall_s" not in row):
            continue
        key = (row["backend"], row["records"], digest(row["configuration"]))
        grouped.setdefault(key, []).append(row)
    result = []
    for (backend, count, _), group in grouped.items():
        if len(group) < 3:
            continue
        seconds = [r["wall_s"] for r in group]
        if any(type(x) not in (int, float) or not 0 < x < float("inf") for x in seconds):
            continue
        result.append({"backend": backend, "records": count, "configuration": group[0]["configuration"],
                       "repeats": len(group), "median_s": statistics.median(seconds),
                       "min_s": min(seconds), "max_s": max(seconds)})
    return result


def choose(report, expected_identity, records, cpu_limit=50000, model_kind="meivin"):
    fallback = "cpu" if model_kind == "pardesqa491" or records < max(959, cpu_limit) else "gpu"
    result = {"backend": fallback, "reason": "no matching measured profile", "measured": False}
    if not isinstance(report, dict):
        return result
    body = report.get("body")
    if (not isinstance(body, dict) or report.get("seal") != digest(body)
            or body.get("format") != "otzaria-worker-benchmark" or type(body.get("version")) is not int or body.get("version") != 1
            or body.get("identity") != expected_identity):
        return result
    points = summarize(body.get("runs", []))
    candidates = []
    for backend in ("cpu", "gpu"):
        if backend == "gpu" and (model_kind == "pardesqa491" or records < 959):
            continue
        configurations = {digest(p["configuration"]): p["configuration"] for p in points if p["backend"] == backend}
        for config in configurations.values():
            measured = sorted((p for p in points if p["backend"] == backend and p["configuration"] == config),
                              key=lambda p: p["records"])
            lower = [p for p in measured if p["records"] <= records]
            upper = [p for p in measured if p["records"] >= records]
            if not lower or not upper:
                continue  # no extrapolation beyond measured sizes
            lo, hi = lower[-1], upper[0]
            fraction = 0 if lo["records"] == hi["records"] else (records - lo["records"]) / (hi["records"] - lo["records"])
            estimate = lo["median_s"] + fraction * (hi["median_s"] - lo["median_s"])
            candidates.append((estimate, backend, config))
    # Compare both backends before changing the existing choice. Pardes can
    # select a measured CPU configuration without ever enabling GPU execution.
    if candidates and (model_kind == "pardesqa491" or {c[1] for c in candidates} == {"cpu", "gpu"}):
        estimate, backend, config = min(candidates, key=lambda c: c[0])
        return {"backend": backend, "configuration": config, "estimated_s": estimate,
                "reason": "interpolation within same-model hardware-qualified measurements",
                "measured": True, "benchmark_seal": report["seal"]}
    return result


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--plan", type=Path, required=True)
    ap.add_argument("--profile", type=Path)
    ap.add_argument("--model-kind", choices=("meivin", "pardesqa491", "daasp256"), default="meivin")
    ap.add_argument("--cpu-limit", type=int, default=50000)
    ap.add_argument("--backend-only", action="store_true")
    a = ap.parse_args()
    plan = vs.read_embed_manifest(a.plan)
    report = None
    if a.profile and a.profile.exists():
        try:
            report = json.loads(a.profile.read_text())
        except (OSError, ValueError):
            pass
    expected = identity(plan, a.model_kind) if report else None
    result = choose(report, expected, plan["records"], a.cpu_limit, a.model_kind)
    print(result["backend"] if a.backend_only else json.dumps(result))


if __name__ == "__main__":
    main()
