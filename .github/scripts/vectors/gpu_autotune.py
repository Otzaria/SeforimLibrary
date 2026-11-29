"""Bounded, CPU-qualified tuning inside the single existing GPU worker.

No extra GPU process is launched. Cache keys include the actual model, inputs,
GPU/runtime and encoder sources. Every output shard still repeats CPU parity.
"""
import hashlib
import json
import math
from pathlib import Path
import statistics
import time

MIN_COSINE = 0.999999
MAX_ABS = 0.0005
MIN_SPEEDUP = 1.10
CONFIGS = [("fp32", 8192, 64), ("fp32", 16384, 128), ("fp32", 32768, 256),
           ("mixed", 8192, 64), ("mixed", 16384, 128), ("mixed", 32768, 256)]


def seal(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def qualified(row):
    if not isinstance(row, dict):
        return False
    values = [row.get(k, float("nan")) for k in ("seconds", "min_cosine", "max_abs", "peak_bytes")]
    return (tuple(row.get("config", ())) in CONFIGS and row.get("samples") == 1000
            and all(isinstance(x, (int, float)) and math.isfinite(x) for x in values)
            and values[0] > 0 and values[1] >= MIN_COSINE and 0 <= values[2] <= MAX_ABS
            and values[3] >= 0 and row.get("memory_safe") is True)


def select_report(reports):
    baseline = next((r for r in reports if isinstance(r, dict) and tuple(r.get("config", ())) == CONFIGS[0]
                     and qualified(r)), None)
    if baseline is None:
        raise ValueError("original FP32 baseline did not pass CPU qualification")
    fastest = min((r for r in reports if qualified(r)), key=lambda r: r["seconds"])
    return fastest if baseline["seconds"] / fastest["seconds"] >= MIN_SPEEDUP else baseline


def read_cache(path, fingerprint):
    try:
        doc = json.loads(path.read_text())
        body = doc["body"]
        if doc["seal"] != seal(body) or body["fingerprint"] != fingerprint:
            return None
        selected = select_report(body["reports"])
        if selected != body["selected"]:
            return None
        return body
    except (OSError, ValueError, KeyError, TypeError):
        return None


def tune(model, ids, graph, package, cache_dir, log):
    import numpy as np
    import torch
    import reference
    import torch_bert
    import vector_shard

    if len(ids) != 1000:
        raise ValueError("GPU tuning requires exactly the existing 1000 CPU parity inputs")
    here = Path(__file__).resolve().parent
    props = torch.cuda.get_device_properties(model.dev)
    fingerprint = {"package": package, "ids_sha256": seal(ids), "gpu": props.name,
                   "vram_bytes": int(props.total_memory), "torch": str(torch.__version__),
                   "hip": str(torch.version.hip), "ort": reference.version(),
                   "source_sha256": {n: vector_shard.sha256_file(here / n) for n in
                                     ("gpu_autotune.py", "torch_bert.py", "torch_berel.py")}}
    cache_dir = Path(cache_dir)
    cache_dir.mkdir(exist_ok=True)
    path = cache_dir / (seal(fingerprint) + ".json")
    body = read_cache(path, fingerprint)
    if body is None:
        log("GPU tuning: original FP32 versus larger batches/mixed matmuls; CPU reference on all 1000 texts")
        # Sixteen simultaneous 735-MB ORT initializations can exhaust physical
        # memory and expand WSL swap on C. Identical single-thread CPU runs in
        # four processes retain the reference while bounding peak memory.
        ref = reference.embed_reference(graph, ids, procs=4)
        if not np.isfinite(ref).all():
            raise ValueError("nonfinite CPU qualification reference")
        reports = []
        # Fill an actual maximum-length batch as well: a short probe must not
        # qualify a batch which later exhausts memory on 512-token passages.
        longest = list(max(ids, key=len))
        worst = (longest * ((512 + len(longest) - 1) // len(longest)))[:512]
        for mode, budget, batch in CONFIGS:
            config = [mode, budget, batch]
            model.mode = mode
            try:
                torch.cuda.empty_cache()
                torch.cuda.reset_peak_memory_stats(model.dev)
                torch_bert.embed_id_lists(model, [worst] * min(batch, budget // 512), budget, batch)
                torch.cuda.synchronize(model.dev)
                peak = int(torch.cuda.max_memory_allocated(model.dev))
                safe = peak < int(props.total_memory * 0.70)
                if not safe:
                    reports.append({"config": config, "rejected": "maximum-length memory reserve", "peak_bytes": peak})
                    continue
                elapsed = []
                for _ in range(2):
                    torch.cuda.synchronize(model.dev)
                    start = time.perf_counter()
                    mine = torch_bert.embed_id_lists(model, ids, budget, batch)
                    torch.cuda.synchronize(model.dev)
                    elapsed.append(time.perf_counter() - start)
                cos = reference.cosines(mine, ref)
                if not np.isfinite(mine).all() or not np.isfinite(cos).all():
                    reports.append({"config": config, "rejected": "nonfinite probe outputs/cosines"})
                    continue
                peak = int(torch.cuda.max_memory_allocated(model.dev))
                report = {"config": config, "samples": len(ids), "seconds": statistics.median(elapsed),
                          "min_cosine": float(cos.min()), "max_abs": float(np.max(np.abs(mine - ref))),
                          "peak_bytes": peak, "memory_safe": peak < int(props.total_memory * 0.70)}
                reports.append(report)
                log("GPU tuning: " + json.dumps(report))
            except (RuntimeError, TypeError) as exc:
                message = str(exc)
                if not any(s in message.lower() for s in ("out of memory", "outofmemory", "not implemented", "not supported", "out_dtype")):
                    raise
                reports.append({"config": config, "rejected": message[:500]})
                torch.cuda.empty_cache()
        chosen = select_report(reports)
        body = {"fingerprint": fingerprint, "reports": reports, "selected": chosen}
        vector_shard.write_json_atomic(path, {"body": body, "seal": seal(body)})
    chosen = body["selected"]
    mode, budget, batch = chosen["config"]
    model.mode = mode
    # Retain headroom if another desktop task began after the cache was made.
    try:
        free, _ = torch.cuda.mem_get_info(model.dev)
        additional = max(0, chosen["peak_bytes"] - torch.cuda.memory_allocated(model.dev))
        if free < additional * 1.25:
            chosen = next(r for r in body["reports"] if tuple(r.get("config", ())) == CONFIGS[0])
            mode, budget, batch = chosen["config"]
            model.mode = mode
    except (RuntimeError, NotImplementedError):
        pass
    torch.cuda.empty_cache()
    summary = {"config": [mode, budget, batch], "samples": chosen["samples"],
               "min_cosine": chosen["min_cosine"], "max_abs": chosen["max_abs"],
               "probe_seconds": chosen["seconds"], "qualification_sha256": seal(body),
               "report": str(path), "min_required_cosine": MIN_COSINE, "max_allowed_abs": MAX_ABS}
    log("GPU tuning selected: " + json.dumps(summary))
    return mode, budget, batch, summary
