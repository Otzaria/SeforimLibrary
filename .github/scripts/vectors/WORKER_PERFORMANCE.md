# Vector worker performance and qualification

The worker keeps the v2 plan/shard and exact CPU contracts. Sparse plan reads,
one immutable model session, bounded output buffers and independent atomic
shards apply to the default workers. GPU autotuning, SDPA, prefetch and hardware
benchmarks are explicit options. No target-runner performance profile is shipped.

## Resume a worker session

The driver holds its state lock across job generation, inference and import.
Under that lock it can run:

```bash
python shard_jobs.py --plan "$PLAN" --shards "$SHARDS" --window 65536 \
  --out "$JOBS" --space-path "$WORK" --min-free-gb 40 \
  --host-path "$STATE" --host-min-free-gb 15
python embed_worker.py --plan "$PLAN" --shard-jobs "$JOBS" \
  --model-dir "$PACKAGE" --graph document.fp32.onnx --device cuda \
  --timings-json "$METRICS"
```

The queue contains `format: otzaria-embed-jobs`, `version: 1`, `plan_sha256`,
`completed_records`, `jobs: [{out,skip,take}]` and optional `space_checks`.
`shard_jobs.py` also reports verified shard count and archived partial paths.
It verifies each committed manifest's model/package/dimension, actual range,
file sizes/digests and key order against the plan. GPU shards require their
complete deterministic parity evidence; exact CPU shards require the trusted
CPU policy. Corrupt completed work is refused. Only after validation succeeds
are incomplete directories moved intact into `recovery-partials`.

Retained `skip/take/records` ranges remain authoritative when the next window
size changes. Directory ordinals are unique labels, not positions multiplied by
the new window. Worker chunk size and GPU compute batches are independent of
checkpoint windows. A failed window leaves earlier committed shards intact.

`shard_jobs.py --pilot-records N` optionally commits a first diagnostic window
of at most `min(N, window)` when no work is retained. Later windows use the
normal size in the same persistent session. Resuming a committed pilot never
repeats or reinterprets it. This improves early feedback while retaining all
parity/commit checks; it neither relaxes capacity estimates nor aborts from an
unqualified ETA prediction. The helper default is zero for compatibility.

`--out --skip --take` remains supported for one window. `--shard-jobs` loads one
model/tokenizer or exact CPU pool for all missing windows. GPU sessions compute
one immutable CPU reference, test GPU arithmetic before the first large shard,
and recompute fresh GPU parity for every committed shard. Changing source,
model, tokenizer, golden cases or plan bytes during the session prevents commit.

The plan reader builds one SHA/count-verified sparse index, then seeks to a
nearby offset for windows and parity samples. Its disposable cache is tied to
source identity, mtime/ctime, size, committed digest and count. A diagnostic
`--sequential-plan-read` fallback is available. No source plan is rewritten.

## Resource and numerical controls

| Option | Default | Contract |
| --- | --- | --- |
| `--chunk` | 65,536 records | Bounds each output matrix; independent of shard size |
| `--max-chunk-mib` | 64 | Bounds raw text bytes per prepared chunk |
| `--prefetch-chunks` | 0 | Optional one producer with queue depth 1 or 2; stable output order |
| `--tokenizer-threads` | 0 (auto) | At most 4 serial or 2 overlapped threads, within available CPUs |
| `--cpu-procs`, `--cpu-threads` | 8, 2 | Capped by CPU affinity, cgroup quota, driver cap and memory budget |
| `--cpu-memory-mib` | inferred | May lower the estimated aggregate CPU model-session budget |
| `--cpu-ipc-batch` | 8 | Groups transport only; every graph call still contains one text |
| `--parity-procs` | 0 (auto) | At most four one-thread CPU reference sessions |
| `--autotune` | off | CPU-qualified GPU mode/shape experiments with a sealed cache |
| `--try-sdpa` | off | Additional kernel candidates, only with `--autotune` |

`OTZARIA_VECTOR_THREADS` can lower observed CPU capacity for work overlapping
other pipeline stages. Invalid caps fail; a cap cannot increase observed
capacity. BLAS/OpenMP environment limits are one thread inside the worker.
When tokenizer prefetch overlaps exact CPU inference, its threads are reserved
before allocating model sessions. Sequential phases share the same budget.
Prefetch is disabled automatically when only one CPU is available.

CPU memory accounting reserves an estimated `max(64 MiB, 3 × graph bytes)` per
session and at most 75% of currently available memory, further limited by an
explicit cap. This is a preflight estimate, not an ORT peak-RSS guarantee. The
receipt records requested/effective processes and the estimate. Measure actual
runner memory before expanding concurrency. Parent buffers and optional
prefetched token lists also consume memory.

Pardes requires its pinned INT8 graph, 384 dimensions, 512-token cap and exact
ONNX CPU provider. KleidiAI is disabled. Cross-text dynamic quantization,
FP16/BF16 replacement and GPU emulation are unsupported. `--exact-cpu --device
cpu` also supplies an exact FP32 Meivin backend for controlled benchmarking.

GPU length bucketing, token budgets and fused QKV already existed. The new
metrics expose useful/padded tokens and transfer input bytes. After selecting
precision, unused linear-weight copies are released; a subsequent mode change
is refused. Attention and precision experiments must pass the entire
1,000-input CPU comparison (`min cosine ≥ 0.999999`, `max abs ≤ 0.0005`) and a
worst-length memory probe below 70% of total VRAM. Candidate timings use three
runs; a change needs a measured 10% advantage. Reports are tied to actual token
IDs, package, source, runtime and GPU. Current free memory is checked again.
OOM retry uses only previously qualified smaller shapes with the same mode and
kernel. The usual shard parity and downstream validation remain required.

Vector validation uses blocked float64 reductions and writes a contiguous
little-endian float32 memoryview. It avoids whole-matrix float64 square/bytes
copies while preserving shape, finite-value, unit-norm and serialized-byte
checks. Metrics distinguish load/session startup, input reading, tokenization,
inference/transfer, validation/hash/write, parity and commit. Prefetched phase
wall times overlap and must not be added. Child CPU-seconds appear after pool
workers are reaped; energy is not estimated without a meter.

## Measure the CPU/GPU crossover and thread configurations

```bash
python benchmark_worker.py --plan "$PLAN" --model-dir "$PACKAGE" \
  --graph document.fp32.onnx --backends both --output "$PROFILE" \
  --counts 1000,5000,15000,50000,150000 --repeats 3 \
  --cpu-config 8x2 --cpu-config 4x2 \
  --gpu-config mixed:32768:1024 --gpu-config fp32:16384:128
python worker_policy.py --plan "$PLAN" --profile "$PROFILE" --model-kind meivin
```

This explicitly runs real model inference. Samples span the plan and are shared
by compared backends. Each measurement starts a fresh worker and includes
model/package loading, tokenization, inference, validation, GPU parity and
writes. OS/model-file caches may be warm: this does not measure a cold machine.
CPU/GPU order alternates between repeats. Failed or quality-failing runs cannot
form policy points; at least three successful repeats are needed. Temporary
sample vectors are removed. Use `--work-dir` to select the measured filesystem.

The sealed policy is valid only for matching model/package, runtime versions,
source hashes and hardware/CPU capacity. It interpolates inside measured sizes
and compares both backends before changing Meivin's choice. Missing, stale,
out-of-range or malformed profiles preserve the driver's existing 50,000-record
fallback. GPU is unavailable below the parity minimum; Pardes always stays
exact CPU. Policy configuration keys are allowlisted. The driver's normal
small-plan sidecar fallback remains available when no measured worker profile
applies. Configuration receipts and per-shard timing show warm-session cost;
no universal crossover or speedup is asserted.

## Measure storage and compression before changing defaults

```bash
python benchmark_pipeline.py --input "$EXAMPLE_SEGMENT" \
  --scratch /mnt/fast/vector-bench --scratch /opt/vector-bench \
  --output "$IO_PROFILE" --max-sample-mib 64 --repeats 3 \
  --zstd-level 1 --zstd-level 10 --zstd-threads 1 --zstd-threads 2 \
  --measured-upload-bytes-per-second "$MEASURED_UPLOAD_RATE" \
  --upload-measurement-reference "$MEASUREMENT_RUN_URL"
```

Only a bounded byte sample is read from the input (prefix by default; use
`--sample-offset` for another region). The source remains unchanged. The tool
records filesystem/mount/device/free-space information and compares sequential
read, ordinary copy, and mandatory reflink. Unsupported reflink is reported;
it never silently becomes a full copy. Copies are hashed, compression is
decompressed and hashed, writes are fsynced, and temporary files are removed.
The first observation is labeled uncontrolled cache state; at least three
subsequent measurements follow an explicit read. No global cache eviction or
cold-run claim is made.

Compression summaries include wall/CPU time and bytes. Only a supplied measured
upload rate plus its evidence reference enables `compression time + bytes/rate`.
Optional measured download rate/reference adds client transfer plus measured
decompression time. These are sample-specific estimates, not production
recommendations or automatic settings. Test multiple representative offsets and
runner filesystems before changing storage/compression defaults.

## Full-base publication remains required

`publication_policy.py --release-manifest BASE_RELEASE_JSON --base-bytes N
--delta-bytes N --output POLICY_JSON` makes the current decision explicit and
can calculate hypothetical upload savings using a measured rate/reference.
Release format v1 requires a base for initial installation. A request for
`--request-delta-only` exits 2 and writes a reviewable refusal receipt; asserted
capabilities never enable an unimplemented client format.

Omitting full bases is an architectural follow-up requiring a versioned catalog,
verified empty-install client support, an old-client fallback and complete
topology validation. This change does not implement or claim that migration.

## Offline bootstrap receipts

The exporter and validator share one Cargo invocation with `--features semantic`
and both `--bin` flags. Their revision/build/patch receipts are checked together;
if either is stale both are rebuilt. Files are staged before replacement and
the pair's patch commit markers are invalidated before renames, so interruption
cannot turn a partial installation into a warm cache hit. Compiler output is
shared and remains bounded by `VECTORS_COMPILER_CACHE_GIB` (8 GiB default).

`runtime_ready.py` records exact distribution pins, Python implementation,
`cache_tag`, SOABI, architecture, and hashes of each installed distribution's
`WHEEL`, `METADATA` and `RECORD` files. This is explicitly a metadata receipt,
not an audit of every installed binary or original wheel archive. Bootstrap
checks it entirely offline, then performs all runtime imports even on a warm
match. The receipt is committed atomically only after successful smoke and an
unchanged metadata/ABI snapshot.

An existing environment with matching pins but no receipt is adopted after
smoke without invoking pip. Changed pins trigger fixed-pin installation; ABI,
metadata or receipt mismatch triggers reinstall. An unusable binary import has
one bounded repair attempt and a concrete package error. Failed smoke never
commits a receipt, and bootstrap never upgrades pip automatically. The pinned
ROCm distribution's `.lw.` packaging marker is accounted for when comparing
`torch.__version__`; the distribution pin and git suffix remain exact.

## Tests and qualification limits

Run the focused suites with:

```bash
python -m unittest test_vectors_worker test_pardes_worker test_worker_session \
  test_plan_reader test_worker_performance test_shard_jobs test_onnx_worker \
  test_pipeline_benchmark test_runtime_ready test_library_vectors_workflow.Bootstrap
```

The real ONNX tests construct a tiny dynamic-quantization graph: batching texts
changes its result, while IPC groups remain byte-identical to one-text calls.
An interrupted persistent worker is recovered with a different window size;
retained bytes/mtimes and final reference vectors are checked. Small PyTorch
tests cover padding/order, loader namespaces, unused-weight release and FP32
SDPA equivalence. Dependency-free suites cover sparse indices, mutation
invalidation, atomicity, full parity evidence and bounded prefetch.

These tests establish implementation contracts. Production Meivin/Pardes
throughput, ROCm mixed precision/SDPA qualification, retrieval floors, disk
placement and crossover still require the runner, model packages and real
library sample. The opt-in tools produce that evidence; they do not invent it.
