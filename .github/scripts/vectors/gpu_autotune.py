"""Opt-in, bounded GPU experiments qualified against the exact CPU graph.

Qualification never changes a model/package or lowers its existing shard gates.
The cache is bound to actual input IDs, implementation, runtime and hardware.
"""
import hashlib
import json
import math
from pathlib import Path
import statistics
import time

MIN_COSINE = 0.999999
MAX_ABS = 0.0005
MEMORY_FRACTION = 0.70


def seal(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def qualified(row):
    if not isinstance(row, dict) or not isinstance(row.get("config"), list) or len(row["config"]) != 4:
        return False
    mode, budget, batch, kernel = row["config"]
    if mode not in ("fp32", "mixed") or kernel not in ("eager", "sdpa"):
        return False
    if type(budget) is not int or type(batch) is not int or min(budget, batch) < 1:
        return False
    values = [row.get(k) for k in ("seconds", "min_cosine", "max_abs", "peak_bytes")]
    return (row.get("samples") == 1000 and row.get("memory_safe") is True
            and all(type(v) in (int, float) and math.isfinite(v) for v in values)
            and values[0] > 0 and MIN_COSINE <= values[1] <= 1 + 1e-9
            and 0 <= values[2] <= MAX_ABS and values[3] >= 0)


def select_report(reports):
    if not reports or not qualified(reports[0]):
        raise ValueError("original configuration did not pass strict CPU qualification")
    best = min((row for row in reports if qualified(row)), key=lambda row: row["seconds"])
    return best if reports[0]["seconds"] / best["seconds"] >= 1.10 else reports[0]


def read_cache(path, fingerprint):
    try:
        document = json.loads(path.read_text())
        body = document["body"]
        if document["seal"] == seal(body) and body["fingerprint"] == fingerprint:
            if select_report(body["reports"]) == body["selected"]:
                return body
    except (OSError, ValueError, TypeError, KeyError, IndexError):
        pass
    return None


def tune(model, ids, graph, package, cache_dir, log, reference_fn,
         baseline=("mixed", 32768, 1024, "eager"), max_tokens=256, try_sdpa=False):
    import numpy as np
    import torch
    import reference
    import torch_bert
    import vector_shard
    if len(ids) != 1000:
        raise ValueError("qualification requires the complete 1000-input sample")
    props = torch.cuda.get_device_properties(model.dev)
    root = Path(__file__).resolve().parent
    fingerprint = {"version": 1, "package": package, "ids_sha256": seal(ids),
                   "dimension": model.dim, "max_tokens": max_tokens, "baseline": list(baseline),
                   "try_sdpa": try_sdpa, "gpu": props.name, "vram_bytes": int(props.total_memory),
                   "torch": str(torch.__version__), "hip": str(torch.version.hip),
                   "ort": reference.version(), "source_sha256": {name: vector_shard.sha256_file(root / name)
                       for name in ("gpu_autotune.py", "torch_bert.py", "torch_daas.py", "reference.py", "embed_worker.py")}}
    cache_dir = Path(cache_dir)
    cache_dir.mkdir(parents=True, exist_ok=True)
    path = cache_dir / (seal(fingerprint) + ".json")
    body = read_cache(path, fingerprint)
    if body is None:
        ref = np.asarray(reference_fn(), dtype=np.float32)
        if ref.shape != (len(ids), model.dim) or not np.isfinite(ref).all():
            raise ValueError("invalid CPU qualification reference")
        configs = [tuple(baseline)]
        for kernel in (("eager", "sdpa") if try_sdpa else ("eager",)):
            for mode in ("fp32", "mixed"):
                for budget, batch in ((8192, 64), (16384, 128), (32768, 256)):
                    config = (mode, budget, batch, kernel)
                    if config not in configs:
                        configs.append(config)
        longest = list(max(ids, key=len))
        worst = (longest * ((max_tokens + len(longest) - 1) // len(longest)))[:max_tokens]
        reports = []
        for mode, budget, batch, kernel in configs:
            model.mode, model.attention_kernel = mode, kernel
            row = {"config": [mode, budget, batch, kernel]}
            try:
                torch.cuda.empty_cache()
                torch.cuda.reset_peak_memory_stats(model.dev)
                torch_bert.embed_id_lists(model, [worst] * min(batch, max(1, budget // max_tokens)), budget, batch)
                torch.cuda.synchronize(model.dev)
                elapsed = []
                for _ in range(3):
                    started = time.perf_counter()
                    mine = torch_bert.embed_id_lists(model, ids, budget, batch)
                    torch.cuda.synchronize(model.dev)
                    elapsed.append(time.perf_counter() - started)
                if mine.shape != ref.shape or not np.isfinite(mine).all():
                    raise ValueError("invalid GPU qualification output")
                cos = reference.cosines(mine, ref)
                peak = int(torch.cuda.max_memory_allocated(model.dev))
                row.update(samples=len(ids), seconds=statistics.median(elapsed),
                           min_cosine=float(cos.min()), max_abs=float(np.max(np.abs(mine-ref))),
                           peak_bytes=peak, memory_safe=peak < props.total_memory * MEMORY_FRACTION)
            except (RuntimeError, TypeError) as error:
                if not any(word in str(error).lower() for word in ("out of memory", "outofmemory", "not supported", "not implemented", "out_dtype")):
                    raise
                row["rejected"] = str(error)[:300]
                torch.cuda.empty_cache()
            reports.append(row)
            log("GPU qualification: " + json.dumps(row))
        chosen = select_report(reports)
        body = {"fingerprint": fingerprint, "reports": reports, "selected": chosen}
        vector_shard.write_json_atomic(path, {"body": body, "seal": seal(body)})
    chosen = body["selected"]
    free, _ = torch.cuda.mem_get_info(model.dev)
    live = torch.cuda.memory_allocated(model.dev)
    if free < max(0, chosen["peak_bytes"] - live) * 1.25:
        safe = [r for r in body["reports"] if qualified(r) and free >= max(0, r["peak_bytes"] - live) * 1.25]
        if not safe:
            raise ValueError("no qualified configuration fits current free GPU memory")
        chosen = min(safe, key=lambda row: row["seconds"])
    model.mode, budget, batch, model.attention_kernel = chosen["config"]
    log("GPU tuning selected: " + json.dumps(chosen))
    return {"selected": chosen, "qualification_sha256": seal(body), "report": str(path),
            "min_required_cosine": MIN_COSINE, "max_allowed_abs": MAX_ABS,
            "qualified_configs": [r for r in body["reports"] if qualified(r)]}


def smaller_qualified(tuning, current):
    """An OOM retry may shrink a batch, never invent a new precision/kernel."""
    mode, budget, batch, kernel = current
    rows = [r for r in tuning["qualified_configs"] if qualified(r)
            and r["config"][0] == mode and r["config"][3] == kernel
            and r["config"][1] <= budget and r["config"][2] <= batch
            and tuple(r["config"]) != tuple(current)]
    return min(rows, key=lambda r: r["seconds"])["config"] if rows else None
