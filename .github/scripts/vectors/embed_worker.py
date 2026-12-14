#!/usr/bin/env python3
"""Embed immutable plans into independently committed v2 shards.

--out selects one window. --shard-jobs accepts the driver's verified missing
windows and reuses one model/tokenizer/CPU pool across them. Every GPU shard
still compares freshly computed GPU outputs against the exact CPU reference.
Pardes executes the original INT8 graph on CPU, ONE text per graph call.
"""
from __future__ import annotations

import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import sys
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import model_package
import vector_shard
import worker_session
from worker_metrics import Metrics, process_budget, host_thread_environment

WORKER_NAME = "seforim-gpu-worker"
WORKER_VERSION = "1.2"
MAX_TOKENS = 256
POOLING = "in-graph"
GOLDEN_TEXTS = HERE / "parity_golden_texts.json"
COMPACT_GRAPH_SHA = "c0a9ca9d764ae40ebba313150305702fd82832312ae9e11a7eb449e5a388f090"


def log(message):
    print(f"[{time.strftime('%H:%M:%S')}] {message}", file=sys.stderr, flush=True)


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--plan", required=True, type=Path)
    destination = ap.add_mutually_exclusive_group(required=True)
    destination.add_argument("--out", type=Path)
    destination.add_argument("--shard-jobs", type=Path)
    ap.add_argument("--skip", type=int, default=0)
    ap.add_argument("--take", type=int)
    src = ap.add_mutually_exclusive_group()
    src.add_argument("--model-dir", type=Path)
    src.add_argument("--cache", type=Path)
    ap.add_argument("--repo", default=model_package.DEFAULT_REPO)
    ap.add_argument("--revision", default=model_package.DEFAULT_REVISION)
    ap.add_argument("--token-env", default=model_package.DEFAULT_TOKEN_ENV)
    ap.add_argument("--graph", default=model_package.DEFAULT_GRAPH)
    ap.add_argument("--remote-graph")
    ap.add_argument("--cache-only", action="store_true")
    ap.add_argument("--mode", default="mixed", choices=("mixed", "fp32"))
    ap.add_argument("--device", default="cuda")
    ap.add_argument("--token-budget", type=int, default=32768)
    ap.add_argument("--max-batch", type=int, default=1024)
    ap.add_argument("--chunk", type=int, default=65536)
    ap.add_argument("--max-chunk-mib", type=int, default=64)
    ap.add_argument("--prefetch-chunks", type=int, choices=(0, 1, 2), default=0)
    ap.add_argument("--tokenizer-threads", type=int, default=0,
                    help="0: at most four serial/two overlapped tokenizer threads within the total CPU budget")
    ap.add_argument("--parity-samples", type=int, default=1000)
    ap.add_argument("--parity-procs", type=int, default=0,
                    help="0: at most four CPU sessions, bounded by effective CPU affinity")
    ap.add_argument("--cpu-procs", type=int, default=8)
    ap.add_argument("--cpu-threads", type=int, default=2)
    ap.add_argument("--cpu-memory-mib", type=int,
                    help="explicit total CPU model-session budget; does not include parent/token buffers")
    ap.add_argument("--cpu-ipc-batch", type=int, default=8,
                    help="independent one-text graph calls transported together; NOT inference batching")
    ap.add_argument("--exact-cpu", action="store_true",
                    help="Run the exact ONNX CPU graph instead of the Torch backend")
    ap.add_argument("--model-kind", default="meivin", choices=("meivin", "pardesqa491", "daasp256"))
    ap.add_argument("--audit-tokens", action="store_true")
    ap.add_argument("--sequential-plan-read", action="store_true",
                    help="diagnostic fallback; production defaults to the SHA-verified sparse reader")
    ap.add_argument("--autotune", action="store_true",
                    help="opt-in CPU-qualified GPU mode/batch experiments; results are hardware-specific")
    ap.add_argument("--try-sdpa", action="store_true",
                    help="with --autotune only: include separately qualified fused-attention candidates")
    ap.add_argument("--timings-json", type=Path, help="atomic session receipt, including failures")
    ap.add_argument("--retrieval-pilot-config", type=Path,
                    help="qualify a verified committed shard before further inference; failed pilot preserves paid work")
    a = ap.parse_args(argv)
    if a.remote_graph is None and (a.repo, a.revision, a.graph) == (
            model_package.DEFAULT_REPO, model_package.DEFAULT_REVISION, model_package.DEFAULT_GRAPH):
        a.remote_graph = model_package.DEFAULT_REMOTE_GRAPH
    if a.skip < 0 or (a.take is not None and a.take < 0):
        ap.error("--skip and --take are counts")
    if a.shard_jobs and (a.skip or a.take is not None):
        ap.error("--shard-jobs supplies its own immutable skip/take ranges")
    if a.parity_samples < vector_shard.PARITY_MIN_SAMPLES:
        ap.error(f"--parity-samples must be at least {vector_shard.PARITY_MIN_SAMPLES}")
    for name in ("cpu_procs", "cpu_threads", "cpu_ipc_batch", "chunk", "max_chunk_mib", "token_budget", "max_batch"):
        if getattr(a, name) < 1:
            ap.error("--" + name.replace("_", "-") + " must be positive")
    if a.parity_procs < 0 or a.tokenizer_threads < 0 or (a.cpu_memory_mib is not None and a.cpu_memory_mib < 1):
        ap.error("invalid CPU reference/memory budget")
    if a.try_sdpa and not a.autotune:
        ap.error("--try-sdpa requires --autotune qualification")
    if a.exact_cpu and a.device != "cpu":
        ap.error("--exact-cpu requires --device cpu")
    if a.autotune and (a.model_kind == "pardesqa491" or not a.device.startswith("cuda")):
        ap.error("autotuning is supported only by Meivin and Daas GPU workers")
    return a


def resolve_package(a, plan):
    if a.model_dir is not None:
        return a.model_dir
    cache = a.cache or Path(os.environ.get("OTZARIA_VECTOR_MODEL_CACHE") or "/opt/otzaria-cache/vector-models")
    return model_package.fetch_package(cache, plan["passage_package"]["checksum"], a.graph,
                                      repo=a.repo, revision=a.revision, token_env=a.token_env, log=log,
                                      remote_graph=a.remote_graph, cache_only=a.cache_only)


def _compact_contract(a, plan):
    if a.device != "cpu":
        raise vector_shard.ContractError("Compact Pardes uses the qualified exact ONNX CPU path; GPU emulation is not qualified")
    if plan["model"]["family_id"] != "otzaria/Pardes-QA491-int8-384" or plan["passage_package"]["quantization"] != "int8":
        raise vector_shard.ContractError("Compact Pardes requires its isolated INT8 family and package")


def compact_onnx_cpu(a, plan, take, started):
    """Compatibility entry point; the session implementation handles all windows."""
    _compact_contract(a, plan)
    return _run(a, Metrics())


def _run(a, metrics):
    started = time.monotonic()
    plan = vector_shard.read_embed_manifest(a.plan)
    package = plan["passage_package"]
    if a.shard_jobs:
        jobs, completed, checks = worker_session.read_jobs(a.shard_jobs, plan)
        total = plan["records"]
    else:
        take = max(0, plan["records"] - a.skip if a.take is None else a.take)
        jobs = [worker_session.ShardJob(a.out, a.skip, take)]
        completed, checks, total = 0, [], vector_shard.owed(plan, a.skip, take)
    worker_session.refuse_finished_jobs(jobs)
    progress = worker_session.Progress(total, completed, started=started)
    pilot, pilot_inputs, pilot_done = None, None, False
    if a.retrieval_pilot_config is not None:
        import retrieval_pilot
        pilot = retrieval_pilot
        pilot_inputs = worker_session.ImmutableInputs(
            [a.retrieval_pilot_config, Path(pilot.__file__), HERE / "shard_jobs.py"]
            + ([a.shard_jobs] if a.shard_jobs else []))

    def qualify_pilot(shard, retained=False):
        nonlocal pilot_done
        if pilot is None or pilot_done:
            return
        import shard_jobs
        pilot_inputs.check()
        if not shard.is_dir() or shard.is_symlink():
            raise vector_shard.ContractError("retrieval pilot requires a regular committed shard directory")
        with metrics.phase("retrieval_pilot"):
            manifest, retained_inputs = shard_jobs.verify_shard(shard, a.plan, plan)
            if retained:
                if manifest["records"] > completed:
                    raise vector_shard.ContractError("retained pilot does not fit completed shard accounting")
                lo, hi = manifest["skip"], manifest["skip"] + manifest["records"]
                if any(lo < job.skip + vector_shard.owed(plan, job.skip, job.take) and job.skip < hi for job in jobs):
                    raise vector_shard.ContractError("retained pilot overlaps a missing inference window")
            pilot.run(a.retrieval_pilot_config, shard)
            retained_inputs.check()
            pilot_inputs.check()
        pilot_done = True
        metrics.add("retrieval_pilots_passed", 1)
        log(f"retrieval pilot passed using {manifest['records']:,} committed records before further inference")

    if pilot is not None and completed:
        retained = json.loads(a.shard_jobs.read_text()).get("retained_pilot_shard")
        if not isinstance(retained, str) or not retained:
            raise vector_shard.ContractError("retrieval pilot resume requires a retained_pilot_shard; regenerate verified shard jobs")
        selected = Path(retained)
        # Reverify paid work before loading a model or allowing any remaining
        # window. The jobs generator supplied this earliest committed range.
        qualify_pilot(selected, retained=True)
    if not jobs:
        log(progress.message())
        return 0
    worker_session.check_space(checks)
    compact = a.model_kind == "pardesqa491"
    daas = a.model_kind == "daasp256"
    cap = 512 if daas or compact else MAX_TOKENS
    if daas:
        expected = json.loads((HERE / "models/daas-p256-e4l8-v2/model.json").read_text())
        if (any(plan["model"].get(k) != v for k, v in expected.items() if k != "query_packages")
                or package not in expected["query_packages"] or package["quantization"] != "fp32"):
            raise vector_shard.ContractError("Daas P256 requires its pinned FP32 passage package and model")
    exact_cpu = compact or a.exact_cpu
    golden_doc = json.loads(GOLDEN_TEXTS.read_text(encoding="utf-8"))
    golden_cases = golden_doc["cases"]
    if compact:
        _compact_contract(a, plan)
    elif not exact_cpu:
        if package["quantization"] != "fp32":
            raise vector_shard.ContractError("GPU worker re-implements only the family's fp32 package")
        reachable = len(golden_cases) + min(a.parity_samples - len(golden_cases), plan["records"])
        if reachable < vector_shard.PARITY_MIN_SAMPLES:
            raise vector_shard.ContractError(
                f"the plan holds {plan['records']} text(s), so its certificate cannot reach "
                f"{vector_shard.PARITY_MIN_SAMPLES}; use the CPU embed-shard reference")
    sources = ("embed_worker.py", "vector_shard.py", "plan_reader.py", "worker_session.py",
               "worker_metrics.py", "reference.py", "onnx_cpu_worker.py", "torch_bert.py",
               "gpu_autotune.py", "model_package.py")
    if daas:
        sources += ("torch_daas.py", "models/daas-p256-e4l8-v2/model.json")
    inputs = worker_session.ImmutableInputs([a.plan / vector_shard.EMBED_PLAN_FILE,
                                            a.plan / vector_shard.EMBED_MANIFEST_FILE,
                                            GOLDEN_TEXTS, *[HERE / name for name in sources]])
    if pilot_inputs is not None:
        inputs.add(pilot_inputs.files)
    source_hashes = {name: vector_shard.sha256_file(HERE / name) for name in sources}
    with metrics.phase("package_verify"):
        root = resolve_package(a, plan)
    graph = root / a.graph
    inputs.add([graph, root / model_package.TOKENIZER_FILE])
    import numpy as np
    import reference
    worker = {"name": WORKER_NAME, "version": WORKER_VERSION,
              "model_kind": a.model_kind, "source_sha256": source_hashes,
              "plan_reader": "sequential" if a.sequential_plan_read else "sha256-verified-sparse-jsonl-v1"}
    tuning, cpu_reference, model = None, None, None
    parity_seconds = 0.0
    with ExitStack() as stack:
        if exact_cpu:
            from onnx_cpu_worker import ExactOnnxPool
            with metrics.phase("package_contract"):
                graph_sha = model_package.file_entry(root, a.graph)[2]
                if compact and graph_sha != COMPACT_GRAPH_SHA:
                    raise vector_shard.ContractError("Wrong compact Pardes graph")
                dim = 384 if compact else plan["model"]["embedding_dim"]
                if not compact and package["quantization"] != "fp32":
                    raise vector_shard.ContractError("Exact CPU requires its fp32 passage package")
                model_package.check_family(root, a.graph, plan["model"], package, dim, POOLING, cap)
            with metrics.phase("tokenizer_load"):
                tok = reference.load_tokenizer(str(root / model_package.TOKENIZER_FILE), cap)
            procs, threads, budget = process_budget(a.cpu_procs, a.cpu_threads, graph.stat().st_size, a.cpu_memory_mib,
                                                   a.tokenizer_threads if a.prefetch_chunks else 0)
            with metrics.phase("cpu_pool_session_startup"):
                pool = stack.enter_context(ExactOnnxPool(str(graph), procs, threads, ipc_batch=a.cpu_ipc_batch,
                                                       dim=dim, disable_kleidiai=compact))
            metrics.add("pool_starts", 1)
            metrics.add("model_sessions", procs)
            worker.update(name="seforim-onnx-cpu-worker", device="cpu", ep="cpu", mode="onnxruntime",
                          runtime=reference.version(), processes=procs, threads_per_process=threads,
                          one_text_per_call=True, graph_sha256=graph_sha, resource_budget=budget,
                          cpu_ipc_batch=a.cpu_ipc_batch)
            log(f"exact ONNX CPU: {procs} processes x {threads} threads; one text per call")
        else:
            import torch
            import torch_bert
            torch.backends.cuda.matmul.allow_tf32 = False
            if hasattr(torch, "set_num_threads"):
                torch.set_num_threads(1)
            with metrics.phase("tokenizer_load"):
                tok = reference.load_tokenizer(str(root / model_package.TOKENIZER_FILE), cap)
            with metrics.phase("gpu_model_load"):
                if daas:
                    import torch_daas
                    model = torch_daas.create(str(graph), mode=a.mode, device=a.device)
                else:
                    model = torch_bert.MeivinTorch(torch_bert.load_weights(str(graph)), mode=a.mode, device=a.device)
            metrics.add("model_loads", 1)
            with metrics.phase("package_contract"):
                model_package.check_family(root, a.graph, plan["model"], package, model.dim, POOLING, cap)
            procs, _, budget = process_budget(a.parity_procs or 4, 1, graph.stat().st_size, a.cpu_memory_mib)
            with metrics.phase("parity_sample_read_tokenize"):
                positions = vector_shard.sample_positions(plan["plan_sha256"], plan["records"],
                                                          a.parity_samples - len(golden_cases))
                sampled = vector_shard.read_positions(a.plan, positions)
                texts = [case["input"] for case in golden_cases] + [row.text for row in sampled]
                sample_ids = [entry.ids for entry in tok.encode_batch(texts, add_special_tokens=True)]

            def load_reference():
                with metrics.phase("cpu_parity_reference"):
                    return reference.embed_reference(str(graph), sample_ids, procs)
            cpu_reference = worker_session.CpuReference(load_reference, len(sample_ids), model.dim, inputs)
            if a.autotune:
                import gpu_autotune
                # Qualification keeps its fixed 1000-input contract; larger shard
                # certificates remain independently supported.
                if len(sample_ids) == 1000:
                    tune_ids, tune_reference = sample_ids, cpu_reference.get
                else:
                    tune_positions = vector_shard.sample_positions(plan["plan_sha256"], plan["records"], 1000 - len(golden_cases))
                    tune_rows = vector_shard.read_positions(a.plan, tune_positions)
                    tune_texts = [c["input"] for c in golden_cases] + [r.text for r in tune_rows]
                    tune_ids = [entry.ids for entry in tok.encode_batch(tune_texts, add_special_tokens=True)]
                    tune_ref = worker_session.CpuReference(
                        lambda: reference.embed_reference(str(graph), tune_ids, procs), 1000, model.dim, inputs)
                    tune_reference = tune_ref.get
                with metrics.phase("gpu_qualification"):
                    tuning = gpu_autotune.tune(model, tune_ids, str(graph), package, a.plan.parent / ".gpu-autotune",
                                              log, tune_reference,
                                              baseline=(a.mode, a.token_budget, a.max_batch, "eager"),
                                              max_tokens=cap, try_sdpa=a.try_sdpa)
                a.mode, a.token_budget, a.max_batch, _ = tuning["selected"]["config"]
            if hasattr(model, "release_unused_weights"):
                metrics.add("unused_weight_bytes_released", model.release_unused_weights())
            model.metrics = metrics
            on_gpu = a.device.startswith("cuda")
            worker.update(device=torch.cuda.get_device_name(0) if on_gpu else "cpu",
                          ep=("rocm" if getattr(torch.version, "hip", None) else "cuda") if on_gpu else "cpu",
                          mode=f"torch-{a.mode}", resource_budget=budget,
                          parity_reference_policy="immutable-process-cpu-reference-v1",
                          token_budget=a.token_budget, max_batch=a.max_batch,
                          attention_kernel=getattr(model, "attention_kernel", "eager"))
            if tuning:
                worker["gpu_qualification"] = tuning
                worker["gpu_configurations_used"] = [tuning["selected"]["config"]]
            # Pay the reference cost once, BEFORE a potentially large first
            # shard. This catches incompatible arithmetic without losing that
            # inference work; each committed shard still gets fresh GPU proof.
            with metrics.phase("initial_gpu_parity"):
                initial = torch_bert.embed_id_lists(model, sample_ids, a.token_budget, a.max_batch)
                inputs.check()
                expected = cpu_reference.get()
                if initial.shape != expected.shape or not np.isfinite(initial).all():
                    raise vector_shard.ContractError("invalid initial GPU parity output")
                initial_cos = reference.cosines(initial, expected)
                if not np.isfinite(initial_cos).all():
                    raise vector_shard.ContractError("nonfinite initial GPU parity comparison")
                vector_shard.check_parity({"samples": len(sample_ids), "min_cosine": float(initial_cos.min())})
                if tuning and (float(initial_cos.min()) < gpu_autotune.MIN_COSINE or
                               float(np.max(np.abs(initial - expected))) > gpu_autotune.MAX_ABS):
                    raise vector_shard.ContractError("initial GPU qualification failed")
                log(f"initial CPU/GPU parity passed on {len(sample_ids)} inputs before embedding")
        inputs.check()
        loaded = time.monotonic()
        log(f"session: one backend for {len(jobs)} atomic shard(s); {completed:,} retained records")
        for number, job in enumerate(jobs):
            inputs.check()
            worker_session.check_space(checks)
            vector_shard.ensure_output_dir(job.out)
            audit = None
            if a.audit_tokens:
                from token_audit import PassageAudit
                audit = PassageAudit(root / model_package.TOKENIZER_FILE, tok, plan, job.out, job.skip)

            def prepare(texts):
                return audit.encode(texts) if audit else [e.ids for e in tok.encode_batch(texts, add_special_tokens=True)]

            def embed(ids):
                if exact_cpu:
                    metrics.add("actual_tokens", sum(map(len, ids)))
                    return pool.embed(ids)
                while True:
                    try:
                        return torch_bert.embed_id_lists(model, ids, a.token_budget, a.max_batch)
                    except RuntimeError as error:
                        if tuning is None or not any(s in str(error).lower() for s in ("out of memory", "outofmemory")):
                            raise
                        current = [model.mode, a.token_budget, a.max_batch, model.attention_kernel]
                        smaller = gpu_autotune.smaller_qualified(tuning, current)
                        if smaller is None:
                            raise
                        torch.cuda.empty_cache()
                        _, a.token_budget, a.max_batch, _ = smaller
                        worker["token_budget"], worker["max_batch"] = a.token_budget, a.max_batch
                        worker["gpu_configurations_used"].append(smaller)
                        metrics.add("qualified_oom_retries", 1)
                        log(f"OOM: retry current uncommitted chunk with qualified configuration {smaller}")

            def parity(plan_):
                nonlocal parity_seconds
                began = time.monotonic()
                inputs.check()
                if plan_ != plan:
                    raise vector_shard.ContractError("embedding manifest changed during session")
                with metrics.phase("fresh_gpu_parity"):
                    mine = torch_bert.embed_id_lists(model, sample_ids, a.token_budget, a.max_batch)
                ref = cpu_reference.get()
                if mine.shape != ref.shape or not np.isfinite(mine).all():
                    raise vector_shard.ContractError("invalid GPU parity output")
                cos = reference.cosines(mine, ref)
                if not np.isfinite(cos).all():
                    raise vector_shard.ContractError("nonfinite GPU parity comparison")
                maximum = float(np.max(np.abs(mine - ref)))
                if tuning and (float(cos.min()) < gpu_autotune.MIN_COSINE or maximum > gpu_autotune.MAX_ABS):
                    raise vector_shard.ContractError("qualified GPU shard failed strict CPU parity")
                cert = {"reference": f"onnxruntime {reference.version()} cpu {package['quantization']}",
                        "samples": len(sample_ids), "min_cosine": float(cos.min()), "mean_cosine": float(cos.mean())}
                if tuning:
                    cert["max_abs"] = maximum
                document = {"format": "seforim-gpu-worker-parity", "version": 1, "plan_sha256": plan["plan_sha256"],
                            "passage_package": package, "worker": worker, "reference": cert["reference"],
                            "cpu_reference_sha256": cpu_reference.sha256,
                            "golden_texts": {"source": golden_doc["source"], "cases": [
                                {"name": c["name"], "input_utf8_sha256": c["input_utf8_sha256"], "cosine": float(x)}
                                for c, x in zip(golden_cases, cos[:len(golden_cases)])]},
                            "plan_samples": [{"position": r.position, "embedding_text_sha256": r.digest.hex(), "cosine": float(x)}
                                             for r, x in zip(sampled, cos[len(golden_cases):])],
                            "min_cosine": cert["min_cosine"], "mean_cosine": cert["mean_cosine"],
                            "quantiles": {str(q): float(np.quantile(cos, q)) for q in (0.001, 0.01, 0.5)}}
                if tuning:
                    document["max_abs"] = maximum
                inputs.check()
                parity_seconds = time.monotonic() - began
                return cert, document

            shard_started = time.monotonic()
            parity_seconds = 0.0
            manifest = vector_shard.write_shard(
                a.plan, job.out, job.skip, job.take, embed, worker,
                parity_fn=None if exact_cpu else parity, chunk=a.chunk,
                prepare_batch=prepare, prefetch_chunks=a.prefetch_chunks,
                max_chunk_bytes=a.max_chunk_mib << 20, metrics=metrics,
                before_commit=inputs.check, progress_fn=lambda count: log(progress.message(count)))
            if audit:
                audit.finish(manifest["records"])
            elapsed = time.monotonic() - shard_started
            progress.commit(manifest["records"])
            log(progress.message())
            summary = {"out": str(job.out), "skip": job.skip, "take": job.take, "records": manifest["records"],
                       "vectors_sha256": manifest["vectors_sha256"], "keys_sha256": manifest["keys_sha256"],
                       "parity": manifest.get("parity"), "worker": worker,
                       "load_s": round(loaded-started, 3) if number == 0 else 0,
                       "parity_s": round(parity_seconds, 3), "embed_s": round(elapsed-parity_seconds, 3),
                       "vec_per_s": round(manifest["records"] / max(elapsed-parity_seconds, 1e-9), 2),
                       "cpu_reference_computations": cpu_reference.loads if cpu_reference else 0,
                       "metrics": metrics.report(), "progress": progress.snapshot()}
            if not exact_cpu and a.device.startswith("cuda"):
                summary["peak_gpu_allocated_bytes"] = int(torch.cuda.max_memory_allocated(model.dev))
            print(json.dumps(summary), flush=True)
            qualify_pilot(job.out)
    return 0


def main(argv=None):
    a = parse_args(argv)
    metrics = Metrics()
    a.prefetch_chunks, a.tokenizer_threads, host_environment = host_thread_environment(a.prefetch_chunks, a.tokenizer_threads)
    old_environment = {key: os.environ.get(key) for key in host_environment}
    os.environ.update(host_environment)
    old_reader = os.environ.get("OTZARIA_INDEXED_PLAN_READS")
    os.environ["OTZARIA_INDEXED_PLAN_READS"] = "0" if a.sequential_plan_read else "1"
    receipt = {"format": "otzaria-embedding-session-metrics", "version": 1, "status": "failed"}
    try:
        result = _run(a, metrics)
        receipt["status"] = "complete"
        return result
    except BaseException as error:
        receipt["error"] = f"{type(error).__name__}: {error}"
        raise
    finally:
        for key, value in old_environment.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        if old_reader is None:
            os.environ.pop("OTZARIA_INDEXED_PLAN_READS", None)
        else:
            os.environ["OTZARIA_INDEXED_PLAN_READS"] = old_reader
        if a.timings_json:
            receipt["metrics"] = metrics.report()
            receipt["host_thread_environment"] = host_environment
            receipt["configuration"] = {key: str(value) if isinstance(value, Path) else value
                                        for key, value in vars(a).items() if key != "token_env"}
            a.timings_json.parent.mkdir(parents=True, exist_ok=True)
            vector_shard.write_json_atomic(a.timings_json, receipt)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (vector_shard.ContractError, model_package.PackageError, ValueError) as error:
        print(f"seforim-worker: {error}", file=sys.stderr)
        sys.exit(2)
