# Indexed reads for the BEREL full-library build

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
GPU shard still runs all 1,000 CPU parity comparisons, with the same selection
and minimum cosine. Model weights, FP32 arithmetic, tokenizer, batching,
dimensions and vector identity are unchanged. Other families retain the old
reader unless they explicitly opt in.

The worker and its parity certificate record the exact SHA-256 of all three
reader/worker source files, permitting a recorded atomic source overlay in an
already-running build without misidentifying it as the original worker. Each
Python worker loads its code once; installing the new files in dependency order
affects subsequent workers and requires no cancellation or recomputation of
completed shards. The deployment receipt must name both the original workflow
revision and the overlay revision. Do not infer total-job speedup from reader
microbenchmarks alone.

## GPU worker 1.3 qualification

The existing GPU process can now benchmark larger FP32 batches and mixed
matmuls (FP16 inputs with FP32 accumulation and FP32 normalization/pooling).
Before writing a shard, its deterministic 1,000 parity inputs are compared
against the actual FP32 ONNX CPU graph for every candidate. A candidate needs
minimum cosine >=0.999999, maximum absolute error <=0.0005, a worst-case
512-token batch below 70% of device memory, and at least 10% measured benefit
over the original FP32 configuration. Rejected/OOM/unsupported candidates
leave the qualified baseline available. A non-qualified baseline is an error.

The selected configuration is cached against the model package, exact input
IDs, GPU/runtime and encoder/tuner source hashes. Every subsequent full shard
still repeats all 1,000 CPU comparisons and enforces these stricter bounds.
Its manifest states the actual precision mode, qualification identity and
source hashes. Completed older FP32 shards remain unchanged. Precision and
batch tuning are numerical qualifications, not a language-quality evaluation
or a target-device search benchmark.
