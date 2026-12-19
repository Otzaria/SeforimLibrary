#!/usr/bin/env python3
"""Opt-in same-input CPU/GPU benchmark; writes a sealed worker_policy receipt.

Runs real model inference only when explicitly invoked. Samples span the whole
immutable plan. Each measurement starts a fresh worker and includes package /
model load, tokenization, inference, GPU parity, vector validation and writes.
OS caches may be warm; this is not a claim to benchmark a cold machine.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

import vector_shard as vs
import worker_policy as policy

HERE = Path(__file__).resolve().parent


def cpu_configuration(value):
    try:
        procs, threads = map(int, value.lower().split("x"))
        if min(procs, threads) < 1:
            raise ValueError()
        return {"cpu_procs": procs, "cpu_threads": threads}
    except ValueError:
        raise argparse.ArgumentTypeError("CPU configuration must be positive PROCESSESxTHREADS") from None


def gpu_configuration(value):
    try:
        mode, tokens, batch = value.split(":")
        if mode not in ("mixed", "fp32") or min(int(tokens), int(batch)) < 1:
            raise ValueError()
        return {"mode": mode, "token_budget": int(tokens), "max_batch": int(batch)}
    except ValueError:
        raise argparse.ArgumentTypeError("GPU configuration must be fp32|mixed:TOKENS:MAX_BATCH") from None


def worker_command(a, backend, config, plan, output, receipt):
    command = [sys.executable, str(HERE / "embed_worker.py"), "--plan", str(plan), "--out", str(output),
               "--model-dir", str(a.model_dir), "--graph", a.graph, "--model-kind", a.model_kind,
               "--device", "cpu" if backend == "cpu" else "cuda", "--timings-json", str(receipt),
               "--chunk", str(a.chunk), "--prefetch-chunks", str(a.prefetch_chunks)]
    if backend == "cpu" and a.model_kind != "pardesqa491":
        command.append("--exact-cpu")
    for key, value in config.items():
        command.extend(["--" + key.replace("_", "-"), str(value)])
    if a.cpu_memory_mib:
        command.extend(["--cpu-memory-mib", str(a.cpu_memory_mib)])
    return command


def _main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--plan", type=Path, required=True)
    ap.add_argument("--model-dir", type=Path, required=True)
    ap.add_argument("--graph", required=True)
    ap.add_argument("--model-kind", choices=("meivin", "pardesqa491", "daasp256"), default="meivin")
    ap.add_argument("--output", type=Path, required=True)
    ap.add_argument("--work-dir", type=Path, help="scratch filesystem to benchmark (temporary vectors are removed)")
    ap.add_argument("--backends", choices=("cpu", "gpu", "both"), default="both")
    ap.add_argument("--counts", default="1000,5000,15000,50000,150000")
    ap.add_argument("--max-sample-records", type=int, default=150000)
    ap.add_argument("--cpu-config", type=cpu_configuration, action="append")
    ap.add_argument("--gpu-config", type=gpu_configuration, action="append")
    ap.add_argument("--cpu-memory-mib", type=int)
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--chunk", type=int, default=4096)
    ap.add_argument("--prefetch-chunks", type=int, choices=(0, 1, 2), default=0)
    ap.add_argument("--run-timeout", type=float, default=3600)
    a = ap.parse_args(argv)
    try:
        counts = sorted(set(map(int, a.counts.split(","))))
        if not counts or min(counts) < 1 or max(counts) > a.max_sample_records or a.repeats < 3 or a.chunk < 1 or a.run_timeout <= 0:
            raise ValueError()
    except ValueError:
        ap.error("positive counts/chunk/timeout and at least three repeats required")
    if a.cpu_memory_mib is not None and a.cpu_memory_mib < 1:
        ap.error("--cpu-memory-mib must be positive")
    if a.model_kind == "pardesqa491" and a.backends != "cpu":
        ap.error("Pardes benchmarking requires --backends cpu; unqualified GPU/INT8 batching is not supported")
    plan = vs.read_embed_manifest(a.plan)
    a.model_dir = a.model_dir.resolve()
    configs = []
    if a.backends in ("cpu", "both"):
        configs.extend(("cpu", c) for c in (a.cpu_config or [cpu_configuration("8x2")]))
    if a.backends in ("gpu", "both"):
        configs.extend(("gpu", c) for c in (a.gpu_config or [gpu_configuration("mixed:32768:1024")]))
    configs = [(backend, {**config, "chunk": a.chunk, "prefetch_chunks": a.prefetch_chunks,
                           **({"cpu_memory_mib": a.cpu_memory_mib} if a.cpu_memory_mib else {})})
               for backend, config in configs]
    body = {"format": "otzaria-worker-benchmark", "version": 1,
            "identity": policy.identity(plan, a.model_kind), "source_plan_sha256": plan["plan_sha256"],
            "measurement_scope": "fresh worker process; OS/filesystem/model file caches may be warm",
            "buffer_configuration": {"chunk": a.chunk, "prefetch_chunks": a.prefetch_chunks,
                                     "cpu_memory_mib": a.cpu_memory_mib}, "runs": []}
    a.output.parent.mkdir(parents=True, exist_ok=True)
    if a.work_dir:
        a.work_dir.mkdir(parents=True, exist_ok=True)

    def save():
        body["points"] = policy.summarize(body["runs"])
        vs.write_json_atomic(a.output, {"body": body, "seal": policy.digest(body)})

    os.environ["OTZARIA_INDEXED_PLAN_READS"] = "1"
    for count in counts:
        if count > plan["records"]:
            continue
        positions = vs.sample_positions(plan["plan_sha256"], plan["records"], count)
        texts = [row.text for row in vs.read_positions(a.plan, positions)]
        with tempfile.TemporaryDirectory(prefix="vector-benchmark-", dir=a.work_dir) as folder:
            root = Path(folder)
            fixture = root / "plan"
            sample = vs.write_embed_plan(fixture, texts, plan["model"], plan["passage_package"])
            for repeat in range(a.repeats):
                # Alternate order to reduce a systematic CPU/GPU warm-cache advantage.
                ordered = configs if repeat % 2 == 0 else list(reversed(configs))
                for backend, config in ordered:
                    if backend == "gpu" and count < 959:
                        continue
                    with tempfile.TemporaryDirectory(prefix="measure-", dir=root) as run_dir:
                        run = Path(run_dir)
                        receipt, shard = run / "metrics.json", run / "shard"
                        row = {"backend": backend, "records": count, "configuration": config,
                               "repeat": repeat, "sample_sha256": sample["plan_sha256"],
                               "sample_utf8_bytes": sum(len(t.encode("utf-8")) for t in texts),
                               "status": "failed", "quality_passed": False}
                        started = time.monotonic()
                        try:
                            result = subprocess.run(worker_command(a, backend, config, fixture, shard, receipt),
                                                    stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                                    text=True, timeout=a.run_timeout, check=False)
                            row["wall_s"] = time.monotonic() - started
                            row["returncode"] = result.returncode
                            if receipt.exists():
                                row["session"] = json.loads(receipt.read_text())
                            if result.returncode == 0:
                                manifest = json.loads((shard / vs.SHARD_MANIFEST_FILE).read_text())
                                if backend == "gpu":
                                    vs.check_parity(manifest["parity"])
                                if manifest["records"] != count or manifest["plan_sha256"] != sample["plan_sha256"]:
                                    raise ValueError("benchmark output did not cover the sample")
                                row.update(status="complete", quality_passed=True,
                                           vector_sha256=manifest["vectors_sha256"],
                                           actual_worker=manifest["worker"])
                            else:
                                row["error"] = result.stderr[-2000:]
                        except (subprocess.TimeoutExpired, OSError, ValueError, KeyError, vs.ContractError) as error:
                            row["wall_s"] = time.monotonic() - started
                            row["error"] = f"{type(error).__name__}: {error}"
                        body["runs"].append(row)
                        save()
                        print(json.dumps({k: row[k] for k in ("backend", "records", "configuration", "repeat", "status", "wall_s")}), flush=True)
    save()
    if not body["points"]:
        return 2
    print(json.dumps({"report": str(a.output), "qualified_measurement_points": len(body["points"])}))
    return 0


def main(argv=None):
    previous = os.environ.get("OTZARIA_INDEXED_PLAN_READS")
    try:
        return _main(argv)
    finally:
        if previous is None:
            os.environ.pop("OTZARIA_INDEXED_PLAN_READS", None)
        else:
            os.environ["OTZARIA_INDEXED_PLAN_READS"] = previous


if __name__ == "__main__":
    sys.exit(main())
