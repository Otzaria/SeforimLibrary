"""Bounded, CPU-qualified tuning inside the single existing GPU worker.

No extra GPU process is launched. Cache keys include the actual model, inputs,
GPU/runtime and encoder/reference sources. Every output shard still compares
fresh GPU output with the exact CPU reference; a persistent worker may keep that
immutable reference in memory instead of recomputing it for every shard.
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
    config = row.get("config")
    if not isinstance(config, (list, tuple)):
        return False
    values = [row.get(k, float("nan")) for k in ("seconds", "min_cosine", "max_abs", "peak_bytes")]
    return (tuple(config) in CONFIGS and type(row.get("samples")) is int and row["samples"] == 1000
            and all(type(x) in (int, float) and math.isfinite(x) for x in values)
            and values[0] > 0 and MIN_COSINE <= values[1] <= 1.0 + 1e-9 and 0 <= values[2] <= MAX_ABS
            and values[3] >= 0 and row.get("memory_safe") is True)


def select_report(reports):
    baseline = next((r for r in reports if qualified(r) and tuple(r["config"]) == CONFIGS[0]), None)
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


def tune(model, ids, graph, package, cache_dir, log, reference_fn=None):
    """Qualify candidate settings, optionally sharing an immutable CPU reference.

    ``reference_fn`` takes no arguments and must return the exact ONNX CPU
    vectors for these ``ids`` and this graph. It is evaluated only on a cache
    miss, so a persistent caller can lazily compute that reference once and
    use it again for each shard's independent GPU parity comparison.
    """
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
                                     ("gpu_autotune.py", "torch_bert.py", "torch_berel.py", "torch_daas.py", "reference.py")}}
    cache_dir = Path(cache_dir)
    cache_dir.mkdir(exist_ok=True)
    path = cache_dir / (seal(fingerprint) + ".json")
    body = read_cache(path, fingerprint)
    if body is None:
        log("GPU tuning: original FP32 versus larger batches/mixed matmuls; CPU reference on all 1000 texts")
        # Keep standalone qualification bounded to four independent graph
        # sessions too. A persistent caller supplies its shared CPU reference.
        ref = np.asarray(reference_fn() if reference_fn is not None
                         else reference.embed_reference(graph, ids, procs=4))
        if ref.shape != (len(ids), model.dim) or not np.isfinite(ref).all():
            raise ValueError("invalid shape or nonfinite CPU qualification reference")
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
                # The long-batch probe warms only one shape. Three full passes
                # keep the median from being dominated by a candidate's first
                # use of the shorter shapes in the actual input distribution.
                for _ in range(3):
                    torch.cuda.synchronize(model.dev)
                    start = time.perf_counter()
                    mine = torch_bert.embed_id_lists(model, ids, budget, batch)
                    torch.cuda.synchronize(model.dev)
                    elapsed.append(time.perf_counter() - start)
                if mine.shape != ref.shape or not np.isfinite(mine).all():
                    reports.append({"config": config, "rejected": "invalid shape or nonfinite probe outputs"})
                    continue
                cos = reference.cosines(mine, ref)
                if not np.isfinite(cos).all():
                    reports.append({"config": config, "rejected": "nonfinite probe cosines"})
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
