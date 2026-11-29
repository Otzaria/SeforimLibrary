# BEREL full-library embedding performance

## Observed v41 run

[Run 46168323355, job 141050831371](https://github.com/Otzaria/SeforimLibrary/actions/runs/46168323355/job/141050831371)
started on 2026-11-28 at 17:02:35 UTC and stopped on 2026-11-29 at 07:14:24 UTC
(14 h 11 m 49 s). This first build had 11,891,530 records to embed and no warehouse
reuse. It committed 58 shards, `s000`–`s057`: 3,801,088 records, or 31.96% of the
embedding plan. The final error was the system C-volume free-space guard with a
15 GiB reserve. The old diagnostic did not report the actual free space, and the
log alone does not identify what consumed it. Candidate work was retained.

The job used successive worker overlays. Grouping its completed-shard JSON
summaries by the recorded worker version gives:

| Worker | Completed shards | Median embedding time / shard | Median parity time / shard | Total parity time |
| --- | ---: | ---: | ---: | ---: |
| 1.1 | 25 | 703.0 s | 298.6 s | 8,571.9 s |
| 1.2, sparse plan reader | 32 | 728.2 s | 44.3 s | 1,421.5 s |
| 1.3, first qualified mixed shard `s057` | 1 | 93.5 s | 35.5 s | 35.5 s |

The last shard also reported 155.2 s of loading/setup, including the initial
autotune. Its 1,000-input qualification probe measured 12.56022908 s for the
original FP32 configuration and 1.4046018675 s for the selected mixed
configuration (token budget 16,384, maximum batch 128): about 8.94 times faster
on that sample. The selected probe had minimum cosine 0.9999994773 and maximum
absolute error 0.000267565 against the FP32 CPU graph. These sample measurements
are not a full-job speedup estimate; shard lengths and setup costs differ.

The sparse reader and this mixed-precision tuner already existed by revision
[00aceacb](https://github.com/Otzaria/SeforimLibrary/commit/00aceacb). Upstream
[a6e3cc74](https://github.com/Otzaria/SeforimLibrary/commit/a6e3cc74) subsequently
added a four-process CPU-reference default in the BEREL worker and tuner, plus
recovery of qualified v1.3 shards with qualification-report validation. The
persistent-session changes below build on those features; their new work is
session reuse, v1.4 recovery evidence, global progress and CPU-affinity-aware
resource limits. The measured reader/tuner gains above belong to the earlier
changes.

## Indexed plan reads (worker 1.2)

The 11,891,530-record v41 plan is about 9 GB. Previously each 65,536-record
worker scanned from byte zero to its window, then scanned almost the entire
plan again to retrieve the same deterministic 959 parity samples. Observed
parity phases took 255–573 seconds, of which CPU inference took about 25–32
seconds. GPU inference is a separate remaining cost.

BEREL worker 1.2 enables a disposable sparse byte-offset index beside the plan,
under `.embed-reader-cache`. Building it checks the entire source SHA-256 and
record count against the committed embed manifest. Reuse requires unchanged
file identity, size, mtime and ctime, plus a sealed, structurally checked index.
The original plan and its manifests are never modified.

Each selected record still passes the original text digest/key checks. Every
GPU shard compares 1,000 freshly computed GPU outputs with the CPU reference,
using the same sample selection. The reader change preserves model weights,
FP32 arithmetic, tokenizer, batching, dimensions and vector identity. Other
families retain the old reader unless they explicitly opt in.

Worker 1.2 and its parity certificate recorded SHA-256 hashes of the three
reader/worker source files, identifying overlays separately from the original
workflow revision. Those workers started a new process for each shard. The
persistent worker below also records its source hashes and rejects changes
during a session; do not replace its inputs or source files while it runs.

## GPU qualification (worker 1.3)

Worker 1.3 introduced benchmarking of larger FP32 batches and mixed matmuls
(FP16 inputs with FP32 accumulation and FP32 normalization/pooling).
Before writing a shard, its deterministic 1,000 parity inputs are compared
against the actual FP32 ONNX CPU graph for every candidate. A candidate needs
minimum cosine >=0.999999, maximum absolute error <=0.0005, a worst-case
512-token batch below 70% of device memory, and at least 10% measured benefit
over the original FP32 configuration. Rejected/OOM/unsupported candidates
leave the qualified baseline available. A non-qualified baseline is an error.

The selected configuration is cached against the model package, exact input
IDs, GPU/runtime and encoder/tuner source hashes. Every subsequent full shard
still evaluates all 1,000 GPU sample outputs and enforces these stricter CPU
comparison bounds. Its manifest states the actual precision mode, qualification
identity and source hashes. Completed older FP32 shards remain unchanged.
Precision and batch tuning are numerical qualifications, not a language-quality
evaluation or a target-device search benchmark.

## Persistent BEREL sessions (worker 1.4)

The driver now sends the missing BEREL GPU windows in `embed-jobs.json` to one
`embed_worker.py --shard-jobs` process for the plan. The model, tokenizer, sample
token IDs and selected GPU configuration stay loaded across windows. Shards
remain 65,536 records, with the same short-tail behavior and independent atomic
commit after parity passes. Verified completed shards are excluded from the
queue; a fully completed plan does not load the worker. Existing committed
manifests are never overwritten.

The deterministic CPU reference is computed once for the immutable session,
kept read-only in memory, and shared with qualification when the samples match.
There is no durable CPU-vector cache: a new worker process computes a new
reference. The existing default of at most four BEREL CPU reference processes
now also respects the CPUs available through process affinity; `--parity-procs`
remains an explicit override. Plan, manifest, model, tokenizer, golden inputs
and implementation file identities are checked for changes during the session.
Every shard still runs fresh GPU sample inference, numerical checks and its own
parity document; the CPU-reference digest is recorded with it.

Recovery extends the upstream qualified-v1.3 policy to v1.4 sessions. It still
requires the qualification report in retained work, verifying its seal,
model/package, source hashes, GPU identity and qualified selected configuration.
The report is resolved under the retained family's `.gpu-autotune` directory
using its validated 64-hex JSON basename, permitting relocation without trusting
an old absolute path. Per-shard evidence must also agree with the worker and
plan/package identity. Recovery checks the deterministic sample positions,
every sample cosine and the aggregate minimum/mean, enforcing cosine >=0.999999
and maximum absolute error <=0.0005. The legacy FP32 acceptance policy remains
intact. Resume remains limited to embedding before warehouse import.

Progress reports the whole plan, committed records and the current uncommitted
shard separately. Throughput and the estimated embedding time remaining include
session setup, model loading, qualification and parity; resumed records count
toward completion but do not inflate the new-work rate. This estimate excludes
later warehouse import, assembly, validation and publication.

The existing state-volume, optional system C-volume and Windows host-volume
reserves are checked before each queued shard. No reserve is lowered. The
driver's C-volume failure now includes the path, actual GiB free and required
GiB, while retaining candidate work.

The persistent path and recovery behavior are covered by CPU-only helper tests,
stubbed driver integration and mocked model tests. This change has not had an
end-to-end GPU benchmark on the full plan. Its intended benefit is eliminating
repeated process/model setup and identical CPU reference work; the next real
run's session throughput must establish the resulting full-build improvement.
