#!/usr/bin/env python3
"""Embed a window of a vector plan into an atomic v2 shard, using a qualified backend.

    embed_worker.py --plan <dir> --out <dir> [--skip N] [--take N]
                    [--model-dir <package dir> | --cache <dir> [--repo R] [--revision REV]]
    embed_worker.py --plan <dir> --shard-jobs <driver jobs.json> [same model options]

The plan is the sidecar's external embedding interface v2 (embed.jsonl + embed-manifest.json),
the output a v2 shard (vectors.f32, keys.bin, shard-manifest.json; see vector_shard.py).
Compact Pardes QA491 uses the exact INT8 ONNX graph on CPU, one text per call,
with persistent sessions. It reports CPU/onnxruntime and requires no approximation certificate.
Meivin uses the family's fp32 package and a GPU re-implementation of the fp32 graph
(torch_bert.py, mode "mixed"), so every Meivin GPU shard carries a
parity certificate against ONNX Runtime on a CPU — the 41 golden texts plus plan texts sampled
across the whole plan, at least 1,000 in all, lowest cosine at least 0.999. A plan of fewer than
959 texts cannot reach 1,000 and is refused at once: it is embedded on the CPU with the sidecar's
embed-shard, the reference itself, which needs no certificate.

BEREL keeps one model and immutable CPU reference for all queued atomic shards.
Each shard still compares fresh GPU sample outputs against that reference; tuned
BEREL requires minimum cosine 0.999999 and maximum absolute error 0.0005.

The package is either a directory given with --model-dir or fetched into --cache (default
$OTZARIA_VECTOR_MODEL_CACHE, else /opt/otzaria-cache/vector-models) and verified against the
plan's package checksum. The fetch reads --repo at --revision, by default the mirror at the
commit pins.env pins. The fetch authenticates with the token in $OTZARIA_HF_TOKEN (see
--token-env) when it is set; the token is never printed.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import model_package  # noqa: E402
import vector_shard  # noqa: E402
import worker_session  # noqa: E402

WORKER_NAME = "seforim-gpu-worker"
WORKER_VERSION = "1.2"
MAX_TOKENS = 256          # the cap the worker truncates to, held to the family's
POOLING = "in-graph"      # the graph pools; so does the re-implementation
GOLDEN_TEXTS = HERE / "parity_golden_texts.json"


def log(message: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {message}", file=sys.stderr, flush=True)


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--plan", required=True, type=Path)
    destination = ap.add_mutually_exclusive_group(required=True)
    destination.add_argument("--out", type=Path)
    destination.add_argument("--shard-jobs", type=Path,
                             help="driver's missing-window list; reuse one model and CPU reference")
    ap.add_argument("--skip", type=int, default=0)
    ap.add_argument("--take", type=int, default=None, help="default: all that remain")
    src = ap.add_mutually_exclusive_group()
    src.add_argument("--model-dir", type=Path, help="a package directory: the graph and tokenizer.json")
    src.add_argument("--cache", type=Path, default=None,
                     help="fetch the plan's package into this cache (default $OTZARIA_VECTOR_MODEL_CACHE "
                          "or /opt/otzaria-cache/vector-models)")
    ap.add_argument("--repo", default=model_package.DEFAULT_REPO)
    ap.add_argument("--revision", default=model_package.DEFAULT_REVISION)
    ap.add_argument("--token-env", default=model_package.DEFAULT_TOKEN_ENV)
    ap.add_argument("--graph", default=model_package.DEFAULT_GRAPH)
    ap.add_argument("--remote-graph", help="graph path on the hub, when its local package filename differs")
    ap.add_argument("--cache-only", action="store_true", help="require a verified package already in the cache")
    ap.add_argument("--mode", default="mixed", choices=("mixed", "fp32"))
    ap.add_argument("--device", default="cuda")
    ap.add_argument("--token-budget", type=int, default=32768)
    ap.add_argument("--max-batch", type=int, default=1024)
    ap.add_argument("--chunk", type=int, default=65536, help="records read, embedded and written at a time")
    ap.add_argument("--parity-samples", type=int, default=1000,
                    help=f"texts in the parity certificate, golden texts included (at least {vector_shard.PARITY_MIN_SAMPLES})")
    ap.add_argument("--parity-procs", type=int, default=0,
                    help="ONNX Runtime reference processes (0: automatic; BEREL at most 4, other models at most 16)")
    ap.add_argument("--model-kind", default="meivin", choices=("meivin", "pardesqa491", "berelqa387", "daasp256"))
    ap.add_argument("--cpu-procs", type=int, default=8, help="persistent exact ONNX CPU processes for compact Pardes")
    ap.add_argument("--cpu-threads", type=int, default=2, help="intra-op threads per exact ONNX CPU process")
    ap.add_argument("--audit-tokens", action="store_true",
                    help="record uncapped passage lengths without changing inference token IDs")
    a = ap.parse_args(argv)
    # A pinned remote path belongs to that exact package, not to an explicit source override.
    if a.remote_graph is None and (a.repo, a.revision, a.graph) == (
            model_package.DEFAULT_REPO, model_package.DEFAULT_REVISION, model_package.DEFAULT_GRAPH):
        a.remote_graph = model_package.DEFAULT_REMOTE_GRAPH
    if a.skip < 0 or (a.take is not None and a.take < 0):
        ap.error("--skip and --take are counts")
    if a.parity_samples < vector_shard.PARITY_MIN_SAMPLES:
        ap.error(f"--parity-samples must be at least {vector_shard.PARITY_MIN_SAMPLES}")
    if a.cpu_procs < 1 or a.cpu_threads < 1:
        ap.error("--cpu-procs and --cpu-threads must be positive")
    if a.chunk < 1 or a.token_budget < 1 or a.max_batch < 1 or a.parity_procs < 0:
        ap.error("--chunk, --token-budget and --max-batch must be positive; --parity-procs cannot be negative")
    if a.shard_jobs is not None and (a.skip != 0 or a.take is not None or a.model_kind == "pardesqa491"):
        ap.error("--shard-jobs supplies its own windows and is supported by the GPU worker only")
    if a.model_kind in ("berelqa387", "daasp256") and a.parity_procs == 0:
        # Each ORT process loads the large graph independently: BEREL's word
        # table alone is 375 MiB. This reference is now computed only once per
        # session, so bound peak memory instead of creating up to 16 copies.
        try:
            available = len(os.sched_getaffinity(0))
        except (AttributeError, NotImplementedError, OSError):
            available = os.cpu_count() or 1
        a.parity_procs = max(1, min(4, available))
    return a


def compact_onnx_cpu(a, plan, take, started):
    """The shipped INT8 graph itself; no GPU/native approximation or certificate claim.

    CPUExecutionProvider's fused integer kernels are the production reference.
    Dequantizing weights or emulating the decomposed graph changes its function.
    Each run remains [1,tokens], preserving per-text activation quantization.
    """
    if a.device != "cpu":
        raise vector_shard.ContractError("Compact Pardes uses the qualified exact ONNX CPU path; GPU emulation is not qualified")
    if plan["model"]["family_id"] != "otzaria/Pardes-QA491-int8-384" or plan["passage_package"]["quantization"] != "int8":
        raise vector_shard.ContractError("Compact Pardes requires its isolated INT8 family and package")
    import hashlib
    import reference
    from onnx_cpu_worker import ExactOnnxPool
    root = resolve_package(a, plan)
    graph = root / a.graph
    with graph.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != "c0a9ca9d764ae40ebba313150305702fd82832312ae9e11a7eb449e5a388f090":
            raise vector_shard.ContractError("Wrong compact Pardes graph")
    model_package.check_family(root, a.graph, plan["model"], plan["passage_package"], 384, POOLING, 512)
    tok = reference.load_tokenizer(str(root / model_package.TOKENIZER_FILE), 512)
    worker = {"name": "seforim-onnx-cpu-worker", "version": WORKER_VERSION,
              "device": "cpu", "ep": "cpu", "mode": "onnxruntime", "model_kind": a.model_kind,
              "runtime": reference.version(), "processes": a.cpu_procs, "threads_per_process": a.cpu_threads,
              "one_text_per_call": True, "graph_sha256": "c0a9ca9d764ae40ebba313150305702fd82832312ae9e11a7eb449e5a388f090"}
    log(f"exact ONNX CPU: {a.cpu_procs} processes x {a.cpu_threads} threads; INT8 graph,384D, cap512; no GPU")
    loaded = time.monotonic()
    with ExactOnnxPool(str(graph), a.cpu_procs, a.cpu_threads) as pool:
        def embed(texts):
            ids = [entry.ids for entry in tok.encode_batch(texts, add_special_tokens=True)]
            return pool.embed(ids)
        manifest = vector_shard.write_shard(a.plan, a.out, a.skip, take, embed, worker,
                                            chunk=a.chunk, log=log)
    finished = time.monotonic()
    print(json.dumps({"out": str(a.out), "skip": a.skip, "take": take, "records": manifest["records"],
                      "vectors_sha256": manifest["vectors_sha256"], "keys_sha256": manifest["keys_sha256"],
                      "parity": manifest.get("parity"), "worker": worker, "load_s": round(loaded-started,1),
                      "embed_s": round(finished-loaded,1),
                      "vec_per_s": round(manifest["records"] / max(finished-loaded,1e-9),1)}), flush=True)
    return 0


def resolve_package(a, plan) -> Path:
    if a.model_dir is not None:
        return a.model_dir
    cache = a.cache or Path(os.environ.get("OTZARIA_VECTOR_MODEL_CACHE") or "/opt/otzaria-cache/vector-models")
    return model_package.fetch_package(cache, plan["passage_package"]["checksum"], a.graph, repo=a.repo,
                                       revision=a.revision, token_env=a.token_env, log=log,
                                       remote_graph=a.remote_graph, cache_only=a.cache_only)


def main(argv=None) -> int:
    a = parse_args(argv)
    t0 = time.monotonic()
    sources = ("plan_reader.py", "vector_shard.py", "embed_worker.py", "gpu_autotune.py",
               "worker_session.py", "reference.py", "torch_bert.py", "torch_berel.py", "torch_daas.py", "model_package.py")
    # Snapshot before importing/loading the backend or running qualification:
    # an overlay during that work must not mislabel old code with new hashes.
    inputs = worker_session.ImmutableInputs([a.plan / vector_shard.EMBED_PLAN_FILE,
                                             a.plan / vector_shard.EMBED_MANIFEST_FILE, GOLDEN_TEXTS,
                                             *[HERE / name for name in sources]])
    source_sha256 = {name: vector_shard.sha256_file(HERE / name) for name in sources}
    inputs.check()
    plan = vector_shard.read_embed_manifest(a.plan)
    package = plan["passage_package"]
    if a.model_kind == "pardesqa491":
        take = plan["records"] - a.skip if a.take is None else a.take
        vector_shard.ensure_output_dir(a.out)
        return compact_onnx_cpu(a, plan, max(0,take), t0)
    if package["quantization"] != "fp32":
        raise vector_shard.ContractError(f"the plan's passage package is {package['quantization']}; this worker "
                                         f"re-implements the fp32 graph only")
    # The certificate samples the golden texts and at most one text per plan record: a plan too
    # small to reach PARITY_MIN_SAMPLES is refused however exact the GPU is, so before any work.
    golden_document = json.loads(GOLDEN_TEXTS.read_text(encoding="utf-8"))
    golden_cases = golden_document["cases"]
    golden = len(golden_cases)
    reachable = golden + min(a.parity_samples - golden, plan["records"])
    if reachable < vector_shard.PARITY_MIN_SAMPLES:
        raise vector_shard.ContractError(
            f"the plan holds {plan['records']} text(s), so a parity certificate can sample at most {reachable} "
            f"({golden} golden texts and one per plan text) of the {vector_shard.PARITY_MIN_SAMPLES} it needs. "
            f"Embed a plan this small on the CPU with the sidecar's embed-shard: ONNX Runtime on a CPU is the "
            f"reference and needs no certificate")
    if a.shard_jobs is not None:
        jobs, completed, space_checks = worker_session.read_jobs(a.shard_jobs, plan)
        progress_total = plan["records"]
    else:
        take = max(0, plan["records"] - a.skip if a.take is None else a.take)
        jobs = [worker_session.ShardJob(a.out, a.skip, take)]
        completed, space_checks = 0, []
        progress_total = vector_shard.owed(plan, a.skip, take)
    worker_session.refuse_finished_jobs(jobs)
    progress = worker_session.Progress(progress_total, completed, started=t0)
    if not jobs:
        log(progress.message())
        return 0
    worker_session.check_space(space_checks)
    root = resolve_package(a, plan)
    graph = str(root / a.graph)
    inputs.add([Path(graph), root / model_package.TOKENIZER_FILE])

    import numpy as np
    import torch
    import reference
    import torch_bert
    torch.backends.cuda.matmul.allow_tf32 = False
    cap = 512 if a.model_kind in ("berelqa387", "daasp256") else MAX_TOKENS
    if a.model_kind in ("berelqa387", "daasp256"):
        # This large immutable plan is verified once while building the seek
        # index. Keep all per-record checks and the same 1,000 parity samples.
        os.environ["OTZARIA_INDEXED_PLAN_READS"] = "1"
    tok = reference.load_tokenizer(str(root / model_package.TOKENIZER_FILE), cap)
    if a.model_kind in ("berelqa387", "daasp256"):
        if a.model_kind == "daasp256":
            if plan["model"]["family_id"] != "otzaria/Daas-P256-v1":
                raise vector_shard.ContractError("Daas requires its isolated P256 family")
            import torch_daas
            model=torch_daas.create(graph,mode=a.mode,device=a.device)
        else:
            if plan["model"]["family_id"] != "otzaria/BEREL-QA387-native768":
                raise vector_shard.ContractError("BEREL requires its isolated native768 family")
            import torch_berel
            model = torch_berel.create(graph, mode=a.mode, device=a.device)
    else:
        model = torch_bert.MeivinTorch(torch_bert.load_weights(graph), mode=a.mode, device=a.device)
    model_package.check_family(root, a.graph, plan["model"], package, model.dim, POOLING, cap)

    # The sample is fixed for the entire plan. Keep its exact CPU results only
    # in this process, never a reusable certificate or an unverified disk cache.
    positions = vector_shard.sample_positions(plan["plan_sha256"], plan["records"],
                                              a.parity_samples - golden)
    sampled = vector_shard.read_positions(a.plan, positions)
    sample_texts = [case["input"] for case in golden_cases] + [record.text for record in sampled]
    sample_ids = [entry.ids for entry in tok.encode_batch(sample_texts, add_special_tokens=True)]
    inputs.check()
    effective_reference_procs = a.parity_procs or min(16, os.cpu_count() or 1)
    log(f"CPU parity reference: {effective_reference_procs} process(es), one ONNX thread each")

    def load_reference():
        log(f"parity reference: {len(sample_ids)} texts through ONNX Runtime {reference.version()} "
            "on the CPU, computed once for this immutable session")
        return reference.embed_reference(graph, sample_ids, a.parity_procs)

    cpu_reference = worker_session.CpuReference(load_reference, len(sample_ids), model.dim, inputs)
    tuning = None
    if a.model_kind in ("berelqa387", "daasp256") and a.device.startswith("cuda"):
        import gpu_autotune
        tune_ids, tune_reference = sample_ids, cpu_reference
        if len(sample_ids) != 1000:
            # Qualification has a fixed 1,000-input contract. A caller may
            # independently request a larger per-shard parity certificate.
            tune_positions = vector_shard.sample_positions(plan["plan_sha256"], plan["records"], 1000 - golden)
            tune_sample = vector_shard.read_positions(a.plan, tune_positions)
            tune_texts = [case["input"] for case in golden_cases] + [record.text for record in tune_sample]
            tune_ids = [entry.ids for entry in tok.encode_batch(tune_texts, add_special_tokens=True)]
            tune_reference = worker_session.CpuReference(
                lambda: reference.embed_reference(graph, tune_ids, a.parity_procs),
                len(tune_ids), model.dim, inputs)
        a.mode, a.token_budget, a.max_batch, tuning = gpu_autotune.tune(
            model, tune_ids, graph, package, a.plan.parent / ".gpu-autotune", log,
            reference_fn=tune_reference.get)
    inputs.check()
    log(f"package {package['checksum'][:12]} ({package['quantization']}) holds the family's tokenizer, "
        f"width {model.dim}, pooling {POOLING}, cap {cap}")
    on_gpu = a.device.startswith("cuda")
    worker = {"name": WORKER_NAME, "version": WORKER_VERSION,
              "device": (torch.cuda.get_device_name(0) if on_gpu else "cpu"),
              "ep": ("rocm" if getattr(torch.version, "hip", None) else "cuda") if on_gpu else "cpu",
              "mode": f"torch-{a.mode}", "model_kind": a.model_kind}
    if a.model_kind in ("berelqa387", "daasp256"):
        worker.update(version="1.4", plan_reader="sha256-verified-sparse-jsonl-v1",
                      plan_reader_sha256=source_sha256["plan_reader.py"],
                      reader_source_sha256=source_sha256)
        if tuning is not None:
            worker["gpu_qualification"] = tuning
    worker["parity_reference_policy"] = "immutable-process-cpu-reference-v1"
    timing = {}

    def parity(plan_):
        tp = time.monotonic()
        inputs.check()
        if plan_ != plan:
            raise vector_shard.ContractError("embedding manifest changed during this session")
        mine = torch_bert.embed_id_lists(model, sample_ids, a.token_budget, a.max_batch)
        ref = cpu_reference.get()
        if mine.shape != ref.shape or not np.isfinite(mine).all():
            raise vector_shard.ContractError("GPU parity output has an invalid shape or nonfinite values")
        cos = reference.cosines(mine, ref)
        if not np.isfinite(cos).all():
            raise vector_shard.ContractError("GPU parity comparison is nonfinite")
        if tuning is not None:
            max_abs = float(np.max(np.abs(mine - ref)))
            if (not np.isfinite(mine).all() or not np.isfinite(cos).all()
                    or float(cos.min()) < gpu_autotune.MIN_COSINE or max_abs > gpu_autotune.MAX_ABS):
                raise vector_shard.ContractError("tuned GPU shard failed strict 1000-text CPU parity")
        cert = {"reference": f"onnxruntime {reference.version()} cpu {package['quantization']}",
                "samples": int(len(sample_ids)), "min_cosine": float(cos.min()), "mean_cosine": float(cos.mean())}
        if tuning is not None:
            cert["max_abs"] = max_abs
        doc = {"format": "seforim-gpu-worker-parity", "version": 1, "plan_sha256": plan_["plan_sha256"],
               "passage_package": package, "worker": worker, "reference": cert["reference"],
               "cpu_reference_sha256": cpu_reference.sha256,
               "golden_texts": {"source": golden_document["source"],
                                "cases": [{"name": c["name"], "input_utf8_sha256": c["input_utf8_sha256"],
                                           "cosine": float(x)} for c, x in zip(golden_cases, cos[:golden])]},
               "plan_samples": [{"position": r.position, "embedding_text_sha256": r.digest.hex(), "cosine": float(x)}
                                for r, x in zip(sampled, cos[golden:])],
               "min_cosine": cert["min_cosine"], "mean_cosine": cert["mean_cosine"],
               "quantiles": {str(q): float(np.quantile(cos, q)) for q in (0.001, 0.01, 0.5)}}
        if tuning is not None:
            doc["max_abs"] = max_abs
        inputs.check()
        log(f"parity: {len(sample_ids)} fresh GPU outputs vs session CPU reference; "
            f"min cosine {cert['min_cosine']:.9f}, mean {cert['mean_cosine']:.9f}")
        timing["parity_s"] = time.monotonic() - tp
        return cert, doc

    loaded = time.monotonic()
    log(f"session: one model for {len(jobs)} atomic shard(s); {completed:,} retained records")
    log(progress.message())
    for number, job in enumerate(jobs):
        inputs.check()
        worker_session.check_space(space_checks)
        vector_shard.ensure_output_dir(job.out)
        audit = None
        if a.audit_tokens:
            from token_audit import PassageAudit
            audit = PassageAudit(root / model_package.TOKENIZER_FILE, tok, plan, job.out, job.skip)

        def embed(texts):
            ids = audit.encode(texts) if audit else [e.ids for e in tok.encode_batch(texts, add_special_tokens=True)]
            return torch_bert.embed_id_lists(model, ids, a.token_budget, a.max_batch)

        timing.clear()
        t1 = time.monotonic()
        manifest = vector_shard.write_shard(a.plan, job.out, job.skip, job.take, embed, worker,
                                            parity_fn=parity, chunk=a.chunk,
                                            progress_fn=lambda count: log(progress.message(count)))
        if audit:
            report = audit.finish(manifest["records"])
            log(f"token audit: {report['passages']} passages, {report['over_budget_passages']} over cap, "
                f"{report['discarded_tokens']} discarded tokens (token-audit.json)")
        t2 = time.monotonic()
        progress.commit(manifest["records"])
        log(progress.message())
        load_s = loaded - t0 if number == 0 else 0.0
        parity_s = timing.get("parity_s", 0.0)
        embed_s = t2 - t1 - parity_s
        summary = {"out": str(job.out), "skip": job.skip, "take": job.take, "records": manifest["records"],
                   "vectors_sha256": manifest["vectors_sha256"], "keys_sha256": manifest["keys_sha256"],
                   "parity": manifest["parity"], "worker": worker,
                   "load_s": round(load_s, 1), "parity_s": round(parity_s, 1),
                   "embed_s": round(embed_s, 1), "total_s": round(load_s + t2 - t1, 1),
                   "vec_per_s": round(manifest["records"] / max(embed_s, 1e-9), 1),
                   "cpu_reference_computations": cpu_reference.loads,
                   "cpu_reference_seconds": round(cpu_reference.seconds, 1),
                   "progress": progress.snapshot()}
        print(json.dumps(summary), flush=True)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (vector_shard.ContractError, model_package.PackageError) as error:
        print(f"seforim-gpu-worker: {error}", file=sys.stderr)
        sys.exit(2)
