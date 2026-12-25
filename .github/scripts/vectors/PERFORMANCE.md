# Vector pipeline performance, recovery and qualification

Refs [#174](https://github.com/Otzaria/SeforimLibrary/issues/174).

This change implements the performance and recovery mechanisms described below in one SeforimLibrary change, including digest-locked patches for its two Rust dependencies. **Keep #174 open until the relevant production measurements and compatibility acceptance are recorded.** Passing implementation tests does not establish a measured whole-library speedup, a new CPU/GPU crossover, or qualification of an experimental GPU kernel.

The automatic families remain `meivin-qa491-onnx` and `meivin-qa491-windows-onnx`. Pardes is explicitly selected and remains exact INT8 CPU inference. No BEREL, Daas, Round2 or complete-notes family is added to the automatic build. Model packages, chunking identities, quality floors and the public release-v1 base/delta contract remain explicit in [pins.env](pins.env) and [model-pins](model-pins).

Operational entry points are [build_library_vectors.sh](build_library_vectors.sh), [bootstrap_runner.sh](bootstrap_runner.sh), [the vector workflow](../../workflows/build-library-vectors.yml) and [the index workflow](../../workflows/build-library-index.yml). Worker-specific numerical and benchmark details are in [WORKER_PERFORMANCE.md](WORKER_PERFORMANCE.md). Dependency provenance and reproduction instructions are in [patches/README.md](patches/README.md).

## 1. Evidence that sets the priorities

The audit in #174 examined 64 vector-workflow runs among 600 recent repository runs and read 14 job logs in depth. Its source snapshot was SeforimLibrary `5e1945856c573989fecde0838367214ef699d98e`, sidecar `3af594287f0dba1e858ac40937ea10615f923bba`, and plugin `ca822eb93da4e989d702079bcde0a3d3bc41390f`. These are the historical audit inputs, not a claim that an implementation branch has already run in production.

### Historical warm run

[Run #108, v41](https://github.com/Otzaria/SeforimLibrary/actions/runs/45891425700/job/140154843241) took 5:39:33 and included four families. Two Round2 families were subsequently removed. The following figures isolate **only the two QA491 families inside that older four-family run**; they are not a new two-family end-to-end baseline.

| Work in the QA491 portion | Historical time | Share |
| --- | ---: | ---: |
| G3/G4/G6 validation across base/delta/chain | 1:19:05 | 47.45% |
| Planning | 0:33:23 | 20.03% |
| Base and delta publication | 0:29:47 | 17.87% |
| Assembly and sidecar gates | 0:15:21 | 9.21% |
| Ledger backup | 0:05:40 | 3.40% |
| New embeddings | 0:02:53 | 1.73% |
| Import, file preparation and ledger persistence | about 0:00:31 | 0.31% |
| QA491 subtotal | 2:46:40 | 100% |

The common preflight was 17.4 seconds, input download/verification/extraction 4:22.8, bootstrap about three seconds and checkout about one second. The 79:05 validation figure combines G3, G4 and G6; the old log does not establish that G6 alone consumed that time. [#93](https://github.com/Otzaria/SeforimLibrary/actions/runs/44692917365/job/136142807949) and [#94](https://github.com/Otzaria/SeforimLibrary/actions/runs/44692921160/job/136165933839) show similar planning/validation/publication costs.

In that run, anchor had 14,830 new texts among 7,278,641 unique keys; windows had 7,026 among 10,846,807. Optimizing inference alone would remove at most the historical 2:53 embedding portion. This is why loader reuse, authenticated per-book planning, shared validation preparation and resumable publication come first.

The published v41 assets and that job record 4,171,350,542 input bytes, an anchor base of 1,884,437,910 compressed bytes, a windows base of 1,869,414,478 bytes, an 8,206,328-byte windows delta and a 710,949,733-byte ledger backup. Base publication took about 14:45 each, roughly 2.1 MB/s including publication overhead. Vector file preparation took only 3.9 + 9.9 seconds. Changing zstd is therefore an experiment in total compression/transfer cost, not an assumed major optimization. Source: [v41 library release](https://github.com/Otzaria/SeforimLibrary/releases/tag/v41-20261126162443) and [#108](https://github.com/Otzaria/SeforimLibrary/actions/runs/45891425700/job/140154843241).

### Cold-build and recovery failures

| Historical case | What it motivates |
| --- | --- |
| [Pardes #72](https://github.com/Otzaria/SeforimLibrary/actions/runs/42899958387/job/130123079757): 13:09:46 embedding, then a 4,777,654,928-byte base failed the size gate | Plan-only size bounds before inference; increasing a historical 3.5 GB limit to 4 GB would still not fit that output. |
| [Complete-notes #86](https://github.com/Otzaria/SeforimLibrary/actions/runs/44257768773/job/134643522479): 51:42 embedding before a size failure; [#87](https://github.com/Otzaria/SeforimLibrary/actions/runs/44291306747/job/134757032389): smaller codec failed recall@50 | Size feasibility and retrieval qualification are separate gates. These are historical experiments, not current automatic families. |
| [BEREL #118](https://github.com/Otzaria/SeforimLibrary/actions/runs/46168323355/job/141050831371): 14:11:59 before Windows-host headroom failure | Account for the physical volume hosting a growing WSL VHDX before expensive work. |
| [BEREL recovery #122](https://github.com/Otzaria/SeforimLibrary/actions/runs/46291449255/job/141435837612): 2:25:26 without inference | Recovery must cover planning, assembly, validation and upload as well as shards. |

BEREL/Daas observations are not QA491 measurements. One audit inference also needs a correction: repeated warehouse verification reports in #122 do **not** prove repeated physical hashing within one command. The old `Warehouse` already memoized verification in one instance, and G8 already shared that instance. The implemented improvement combines assembly and verification in one command and shares a read-locked warehouse across validator candidates; separate processes and restarts still verify their own snapshot.

## 2. What the pipeline now does

The inexpensive workflow gate classifies the trigger before the expensive job's concurrency queue. Real vector jobs remain serialized with `cancel-in-progress: false`, `queue: max`, and a filesystem state lock. Tag existence at classification time is advisory; the driver rechecks exact published identities, manifests, gates and asset digests under that lock.

The index producer can emit an authenticated source catalog and a local index/database snapshot. Consumers verify provenance and bytes, copy/reflink the snapshot, and verify the destination. A missing/busy/stale producer or a different runner uses the release-download path. The catalog moves source processing to a reusable producer boundary; producing a new catalog still requires processing the source, and consumers still hash immutable input bytes to authenticate it.

Planning reuses one `DocumentLoader` per source book, decodes each path ordinal once, and reuses verified source and per-book recipe results. It always splits against the current warehouse and previous ledger. A changed book invalidates the entire book, preserving context/notes correctness. Identity is calculated before corpus planning so an incompatible epoch selects a new base without a second full planning pass.

Missing vectors are emitted through atomic shard windows. The generic worker reuses a model/runtime/session and sparse plan index across windows. The current small-plan sidecar CPU path remains available. A measured profile can select a qualified worker configuration; absent matching measurements, Meivin retains its 50,000-record fallback and Pardes stays exact CPU.

An unqualified model/codec profile with missing embeddings first runs a bounded retrieval pilot after its first committed window and before subsequent inference. It uses an isolated warehouse and target-codec release with real query inference and exact-reference G6. Only successful full-library G3/G4/G6 validation can qualify the profile for future tags; a pilot result alone cannot do so.

Assembly runs with verification in the same process. Multi-candidate validation shares authenticated source preparation, query sampling, query inference and a verified warehouse snapshot, while installing and checking each base/delta/chain independently. Every topology independently rebuilds and verifies its live-key reference. The validator may reuse exact top-50 results within that one process only when the digest of every sorted `(warehouse record, live key)` and every query-vector bit matches, with the same locked immutable warehouse snapshot, top-k and thread setting. The optional result cache is capped at 32 MiB; larger requests retain tiled exact computation. Runtime scans and gate verdicts remain independent per candidate. Batched vector scanning does not batch INT8 model inference.

Only fully gated, packaged and sealed family output enters publication. One background publisher may overlap the next family's compute; publications themselves remain ordered. Its state progression remains base publication → ledger commit → verified ledger backup → delta publication. Immutable inputs, content receipts, reserved capacity and descendant cleanup protect that overlap. A failed publisher stops subsequent expensive stages and leaves reviewable recovery state.

## 3. Task-by-task implementation and acceptance map

Paths beginning `S:` refer to the sidecar source inside [sidecar.patch](patches/sidecar.patch); `P:` refers to plugin source inside [plugin.patch](patches/plugin.patch). These are exact patched source paths, reproduced by [ci_dependencies.sh](ci_dependencies.sh). Other paths are relative to this directory unless prefixed `.github/`.

**Status language:** “implemented” identifies code and exercised contracts. It does not close a task whose acceptance requires current-corpus, self-hosted, GPU or before/after evidence. “Experiment available” means a bounded tool exists; its result has not been fabricated or applied as a universal default.

### A. Measurement, feasibility and recovery

| Task | Implemented paths and behavior | Evidence and remaining acceptance |
| --- | --- | --- |
| T01 | `pipeline_state.py`, `resource_sampler.py`, `worker_metrics.py`, `metrics_summary.py`, `performance_runtime.sh`; `P:rust/src/semantic_plan.rs`, `P:rust/src/bin/validate_semantic_vectors.rs`. Phase/byte/cache metrics, sampled process-tree RSS and per-device filesystem pressure, bounded failure artifacts. | `test_resource_sampler.py`, `test_storage_hardening.py`, `test_pipeline_integration.py::MetricsContracts`, `test_worker_performance.py`; split source, topology and G6 timings exist. **Pending:** current two-family baseline, queue decomposition, whole-job/VRAM measurements, forecast comparison and energy where a meter exists. |
| T02 | `S:src/distribution/estimate.rs`, `S:src/main.rs`, exporter identity-only, driver preflight, `retrieval_pilot.py`, persistent worker hook and full-validation profile receipts. Cheap compatibility/size checks, numerical parity and bounded target-codec retrieval before later shards. | Sidecar estimate/CLI tests, `test_retrieval_pilot.py`, `test_worker_session.py`, `test_shard_jobs.py` and driver tests. Only a proved size lower-bound failure means impossible. **Pending:** actual new-model/codec qualification; the subset pilot disables aliases and skips G3/G4 only within its non-publishable scope. Full-library gates remain mandatory. |
| T03 | `capacity.py`, `performance_runtime.sh`, `resource_sampler.py`, worker CPU-memory admission. Whole-remainder cold forecast, retained pilot, actual publication-chain copies, per-stage volume/WSL guards, old-index replacement and sampled pressure. | `test_capacity.py`, `test_resource_sampler.py`, `test_storage_hardening.py`, `test_worker_performance.py`. **Pending:** forecast versus actual corpus peaks; CPU memory is an estimate, not a total-process hard RSS bound. |
| T04 | `pipeline_state.py`, `shard_jobs.py`, `performance_runtime.sh`, `build_library_vectors.sh`, `S:src/distribution/warehouse.rs`. Digest-checked stage reuse and idempotent import. | `test_library_vectors_workflow.py::Driver`, `test_storage_hardening.py`, `test_shard_jobs.py`, `S:src/distribution/warehouse_tests.rs`. Interrupted shards and changed windows tested. **Pending:** production fault matrix; conservative context invalidation may redo more preparation than a minimal dependency graph. Compatible committed warehouse vectors remain reusable. |
| T05 | `release_transport.py`, `ledger_transaction.py`, `publication_context.py`, driver publication tail. Reconcile drafts, ambiguous responses, `.next/.prev`, and published-base/local-ledger gaps. | `test_release_transport.py`, `test_ledger_backup.py`, `test_storage_hardening.py`, interrupted-draft driver test. **Pending:** fault injection against real service/network and retained production work. Published mismatched assets are refused, never clobbered. |

### B. Source processing and planning

| Task | Implemented paths and behavior | Evidence and remaining acceptance |
| --- | --- | --- |
| T06 | `P:rust/src/semantic_plan.rs` source loading and sampler reuse `DocumentLoader`; `P:rust/src/doc_store.rs` benchmark. | `P:rust/tests/export_semantic_plan.rs`, `P:rust/tests/validate_semantic_vectors.rs`, ignored `doc_store::tests::measure_reused_document_loader`. **Pending:** isolated runner and full planning timing. |
| T07 | `P:rust/src/semantic_plan.rs::books_of`, `load_source_book`, `plan_source_book`. Term-ordinal grouping, moved strings and reused windows/coverage. | Export/validator regression fixtures retain records, source hashes, notes and coverage. **Pending:** production allocations/RSS and throughput. |
| T08 | `P:rust/src/bin/validate_semantic_vectors.rs --candidates`, `P:rust/src/semantic_plan.rs`, `P:rust/src/semantic_plan_cache.rs`, `performance_runtime.sh::validate_candidates`. | Candidate isolation, stale-report replacement and unchanged retrieval in `P:rust/tests/validate_semantic_vectors.rs`. Expected-source cache is separate from producer-plan cache. **Pending:** real base/delta/chain timing and all topology gates on the same corpus. |
| T09 | `P:rust/src/semantic_plan_cache.rs`, `P:rust/src/semantic_plan.rs`, exporter catalog/cache options, `index_handoff.sh`. Authenticated per-book recipe cache; current split always runs. | `authenticated_caches_preserve_bytes_and_reuse_unchanged_books_across_releases`, `incremental_rename_delete_context_and_notes_match_full_split_and_tombstones`, exhausted-cache fallback. **Pending:** real small-update cache-hit/byte results. Catalog-v1 separated-note recipes use exact full fallback. |
| T10 | Exporter `--identity-only`; `S:src/distribution/assemble.rs::release_identity_for_codec_name`; driver predecessor decision before `make_plan`. | Plugin identity-only fixture includes codec projection and unsupported-codec rejection. **Pending:** measured epoch-change run; no duplicate corpus plan is required by the new decision path. |
| T11 | Shared `source-cache/source`, distinct `source-cache/expected` and `plan-cache`; byte-guided `book_batches` in `P:rust/src/semantic_plan.rs`. | Source-sharing and independent expected-cache fixtures; bounded/concurrent cache admission tests. **Pending:** two-family source-read reduction and peak RSS. A single exceptionally large context-dependent book remains atomic. |

### C. Retrieval, assembly and verification

| Task | Implemented paths and behavior | Evidence and remaining acceptance |
| --- | --- | --- |
| T12 | Upstream [sidecar PR #36](https://github.com/Otzaria/otzaria-semantic-search/pull/36) `scan_many` in `S:src/semantic/oxv/scan.rs` and `segment_set/mod.rs`; tiled G6 in plugin validator. | Scan/occurrence/segment-set equality tests and scalar-versus-tiled plugin fixture. **Pending:** production G6 time and memory; query inference remains `embed_one`. |
| T13 | `S:src/distribution/gates.rs::ExactReference::top_k_many`, bounded tiles, retained worker scope, heap cutoff. | `exact_many_matches_full_sort_for_ties_deleted_keys_and_query_tiles` in sidecar assembly tests. **Pending:** real bytes/CPU/RSS. Full-sort oracle, tie order and floating-point accumulation are preserved; no ANN is introduced. |
| T14 | Plugin validator `QuerySession`; source range sampler in `P:rust/src/semantic_plan.rs`; bounded query-vector and exact-result caches. | Legacy sample-sequence test, candidate-session retrieval equality and exact-cache hit/miss assertions; sidecar equal-count/different-key and base/chain identity tests. **Pending:** current-corpus savings. Live-key reference sets and runtime scans are rebuilt per topology; exact results are reused only for matching complete live-entry/query identities within the same held warehouse snapshot. |
| T15 | `S:src/semantic/oxv/writer.rs::push_f32_batch`, `S:src/distribution/gates.rs`, `alias.rs`, `execution.rs`, assembly integration. Ordered parallel rotation/G5 and bounded neighbor reuse. | Serial/parallel segment-byte, scale, clipping, CRC/SHA tests; G5 sample-bit equality and deterministic G8 fixtures. **Pending:** runner assembly/alias breakdown. |
| T16 | `S:src/distribution/warehouse.rs::open_snapshot`, combined `assemble --kind ... --verify`, shared plugin session. | Reader/writer exclusion, shared-lock mutation refusal, corrupt warehouse and crash-tail repair tests. **Pending:** hashed-byte counters across real command boundaries. Restart never trusts a persistent mtime-only “verified” receipt. |

### D. Input, storage and publication

| Task | Implemented paths and behavior | Evidence and remaining acceptance |
| --- | --- | --- |
| T17 | `index_handoff.sh`, `input_handoff.py`, index workflow producer hook and driver consumer. Provenance-keyed atomic snapshot, lease, verified copy and fallback. | `test_pipeline_integration.py::IndexHandoffContracts`, `test_storage_hardening.py::InputSnapshots`, index-workflow contract tests. **Pending:** same-runner no-DB/index-download measurement and different-runner fallback. Small provenance/catalog metadata may still be fetched. |
| T18 | Typed `publication_context.py`, sealed prepared receipt, background `publish_family`, capacity reservation and `process_control.py`. One publisher overlaps one next-family computation. | Driver overlap/serial-publication fixture, changed-capsule/input tests and actual descendant cleanup test. **Pending:** real end-to-end improvement under uplink/CPU/disk contention. `VECTORS_OVERLAP_UPLOADS=false` provides serial operation. |
| T19 | `ledger_backup.py`, `release_transport.py backup`, driver exact-version restore and legacy tar fallback. Immutable chunks, verified references and periodic full backup. | `test_ledger_backup.py`, shared-family transport fixtures, ledger restore driver tests. **Pending:** clean-host production restore followed by byte-equivalent next delta and measured backup/restore savings. Retain every referenced source release. |
| T20 | `artifact_io.py`, driver streamed extraction and compression-to-parts, chunked ledger backup. | Real zstd round trip, unsafe archive, truncation, part/whole digest and atomic rollback tests. **Pending:** actual bytes-written/peak-disk comparison; historical file preparation was already short. |
| T21 | `benchmark_pipeline.py`, `capacity.py`, `--work`, host-volume overrides. Filesystem metadata, bounded verified copy/read/reflink experiments. | `test_pipeline_benchmark.py`, capacity tests. **Experiment available:** no default storage migration or blanket NTFS performance claim; qualify an actual pipeline phase before choosing a new location. |

### E. Cold inference and memory

| Task | Implemented paths and behavior | Evidence and remaining acceptance |
| --- | --- | --- |
| T22 | `plan_reader.py` and `vector_shard.py`: digest/count-bound sparse seeking and sequential diagnostic fallback. | `test_plan_reader.py`, worker/session tests. **Pending:** real read-byte/CPU comparison; source order and exact texts/keys are retained. |
| T23 | `worker_session.py`, `embed_worker.py`, `reference.py`, `onnx_cpu_worker.py`. One immutable model/tokenizer/pool/reference session across missing windows. | `test_worker_session.py`, real ONNX interrupted-session recovery, per-shard parity fixtures. **Pending:** Meivin/ROCm and full Pardes session startup/throughput qualification. |
| T24 | `benchmark_worker.py`, `worker_policy.py`, allowlisted driver configuration. Same samples, three repeats, matching identity and in-range interpolation. | `test_worker_performance.py`, `test_pipeline_benchmark.py`. **Experiment available:** no target-runner policy is shipped; fallback remains 50,000 for Meivin, CPU for Pardes. |
| T25 | `worker_metrics.py`, `onnx_cpu_worker.py`, `reference.py`, driver thread cap, bounded prefetch and shared Cargo jobs. | Resource-cap/process-startup fixtures and real ONNX tests. **Pending:** wall/CPU/aggregate memory/energy comparison; spinning remains disabled in the reference path. |
| T26 | `gpu_autotune.py`, `torch_bert.py`, `worker_session.py`, padding/transfer metrics. Optional bounded producer, unused-weight release, qualified shape/kernel search. | Small real PyTorch padding/order/FP32-SDPA/weight tests and autotune policy fixtures. **GPU qualification outstanding:** no ROCm production parity/VRAM or speedup claim; autotune, SDPA and prefetch default off. |
| T27 | `vector_shard.py` blocked float64 reductions and contiguous little-endian memoryview writes. | `test_vectors_worker.py`, `test_worker_performance.py`: randomized/edge finite/norm checks and identical serialized digests. **Pending:** runner peak RSS/throughput with real shard distribution. |
| T28 | `onnx_cpu_worker.py`, exact Pardes profile, grouped IPC with one text per graph call. | `test_onnx_worker.py` real dynamic-quantization counterexample and exact IPC equality; `test_pardes_worker.py`. **Pending:** full pinned Pardes quality/throughput. Cross-text INT8 batching and GPU substitution remain unsupported. |
| T29 | `shard_jobs.py`, worker sessions, `VECTORS_SHARD_RECORDS`, separate write chunks and optional pilot. | Interrupted-shard driver and real ONNX tests resume with a different window while retaining committed bytes/mtimes/ranges. **Pending:** measured checkpoint-loss/I/O tradeoff; window size is not selected from invented timing. |

### F. Scheduling, dependencies and protocol policy

| Task | Implemented paths and behavior | Evidence and remaining acceptance |
| --- | --- | --- |
| T30 | Vector workflow: cheap gate before job-level concurrency; state lock and driver authoritative recheck. | `test_library_vectors_workflow.py::Workflow`. **Pending:** real irrelevant-trigger/queue observation during a long build; genuine requests remain queued and uncancelled. |
| T31 | `release_transport.py inspect/tags`, driver family skip and predecessor selection. Complete pagination, exact complete-release inspection, unfinished-local-state repair. | Pagination/inspection transport fixtures and completed-release-before-input-download driver test. **Pending:** real mixed complete/missing-family recovery; remote tag existence alone never authorizes reuse. |
| T32 | `runtime_ready.py`, bootstrap combined plugin build, bounded compiler cache, transport metadata reuse; compression benchmark. | Runtime/Bootstrap tests, dependency patch contracts, pipeline benchmark tests. **Implemented + experiment available:** warm metadata/ABI check is offline with mandatory import smoke; it is not a full installed-wheel payload audit. Compression defaults require measured justification to change. |
| T33 | `publication_policy.py` and driver policy receipt retain every release-v1 base; hypothetical savings require actual byte counts and an evidenced rate. | Policy tests refuse delta-only even when an unreviewed capability file claims support. **Decision implemented: retain full bases.** Versioned catalog/client migration, empty install/old-client fallback and measured chain economics are not implemented or claimed. This follows #174's explicit “otherwise keep a base per release” acceptance. |

## 4. Defaults and supported controls

Values in a sourced pin/profile file are configuration, not generic environment overrides. Use the explicitly supported `VECTORS_*` variables or CLI flags below; exporting `CPU_EMBED_MAX` before a script that sources `pins.env` does not override that pin.

| Control | Current default | Meaning |
| --- | --- | --- |
| Driver `--mode` | `dry-run` | `auto` publishes bases and compatible windows delta; `base` publishes bases; dry-run still creates/reuses warehouse vectors and retains work. |
| Driver `--state` / `--work` | `/home/runner/otzaria-vectors` / `STATE/work/TAG` | Persistent state and per-run work; path overlap with protected state is refused. |
| `--family` | automatic QA491 pair | Repeat for selected families; Pardes requires explicit selection. |
| `VECTORS_THREADS` | observed CPU affinity/quota budget | Passed to sidecar/Rayon/worker controls; next-family compute reserves two threads when a publisher is active and the budget permits. |
| `VECTORS_QUERY_BATCH` | 8 | G6 scan tile, supported plugin range 1–256. Query graph calls remain one text each. |
| CPU fallback pins | 50,000 texts; 8 processes × 2 threads requested | Effective concurrency is capped by available CPU/memory. A matching measured policy can choose another tested configuration. |
| `VECTORS_SHARD_RECORDS` | profile window: QA491 1,048,576; Pardes 65,536 | Atomic checkpoint ranges, independent of compute batches. Already committed ranges remain authoritative after changes. |
| `VECTORS_PILOT_RECORDS` | 1,024 in generic driver queue | Initial diagnostic/parity window; queue helper alone defaults to 0. A required retrieval pilot forces a first window of at most 1,024 regardless of a larger override. |
| `VECTORS_RETRIEVAL_PILOT` | `auto` | Require a bounded G6 pilot when embeddings are missing and no matching full-validation qualification exists. `true` requires it regardless of that profile receipt; `false` explicitly opts out while retaining full-library gates. |
| `VECTORS_PREFETCH_CHUNKS` | 0 | Optional queue depth 1 or 2; bytes and CPU allocation remain bounded. |
| `VECTORS_GPU_AUTOTUNE` / `VECTORS_GPU_SDPA` | `false` / `false` | SDPA requires autotune qualification; neither is a new default kernel. |
| `VECTORS_CPU_MEMORY_MIB` | inferred | Lowers the worker's model-session admission budget; does not guarantee total RSS. |
| `VECTORS_RESOURCE_INTERVAL_S` | 1 second, accepted 0.1–60 | Diagnostic process-tree/filesystem sampling; short peaks can be missed. Invalid settings fall back with an error counter. |
| `VECTORS_RESOURCE_PATHS` | driver-generated JSON labels for WORK/STATE/host volumes | Optional `{label:path}` map, at most 16 entries; sampler output keeps labels/device IDs, not path strings or argv. |
| `VECTORS_OVERLAP_UPLOADS` | `true` | One background publisher; small CPU budgets, explicit `false` or insufficient headroom serialize. |
| `VECTORS_MAX_BASE_BYTES` | 4,000,000,000 | Plan-only feasibility budget. Lowering adds a stricter early guard; raising it does not override downstream format/G7 constraints. |
| `VECTORS_CAPACITY_RESERVE_GIB` | 2 | Margin over each computed allocation (inputs, previous base, each shard and every stage). There is no absolute free-space floor; the retired `VECTORS_MIN_FREE_GB` is refused. |
| `VECTORS_HOST_FREE_PATH` | automatic `/mnt/c` on WSL | Physical VHDX-host free space. WORK/STATE/INPUT-specific host-path variables override the common mapping for the corresponding new checks. |
| `VECTORS_COMPRESS_LEVEL` / `VECTORS_COMPRESS_THREADS` | 10 / 2 | Published vector compression. Backup chunks use zstd level 1, one thread. Change only after total-cost measurement. |
| `VECTORS_BUILD_JOBS` / `VECTORS_COMPILER_CACHE_GIB` | 2 / 8 | Cargo build parallelism and retained target budget; an oversized target is removed after installation. |
| `OTZARIA_VECTOR_PLAN_BATCH_BYTES` | 256 MiB working-set target | Minimum accepted configured value is 1 MiB; one oversized book is processed alone. This is not an absolute RSS ceiling. |
| `OTZARIA_VECTOR_CACHE_NAMESPACE_BYTES` | 8 GiB each namespace | Optional Rust cache admission; 0 prevents new entries but does not invalidate verified existing hits. A full namespace admits nothing and the plugin never evicts, so retention trims each namespace to three quarters of this bound (none when 0). |
| `VECTORS_CACHE_GIB` / `VECTORS_RETAIN_WORK_GIB` | 24 / 40 | Combined source/expected/plan retention (after the per-namespace trim above) and completed-run retention; current and failed work remain protected. |
| `VECTORS_INPUT_CACHE_GIB` / `VECTORS_INPUT_CACHE_KEEP` | 20 / 2 | Producer local snapshot cache: byte budget and most recent snapshots kept, including the one published. Restore reads one exact tag; a miss downloads the verified release inputs. Its own lock protects publication, restore and GC. |

The level-1 setting above is for whole ledger backup chunks; patches against the last full backup use zstd level 9, two threads.

`LIBRARY_VECTORS_PUBLISH=true` is the repository-variable opt-in for automatic publication. Manual dispatch selects its mode explicitly. `LIBRARY_VECTORS_PRERELEASE` defaults to `true`; Pardes and the keyed layout require a prerelease. The workflow timeout remains 12 hours normally and 72 hours for explicitly selected Pardes; this is a failure bound, not an expected runtime.

The keyed layout is published under the family's `KEYED_RELEASE_PREFIXES` prefix by a manual run with `keyed` (`LIBRARY_VECTORS_KEYED` for the driver) and one named family, and by every publishing run once the released index is the new engine's; every other run publishes segments under the prefixes applications already read. The layout keeps state of its own on the build machine: `ledger-keyed/`, `keys/` and `ivf/`. That state is not backed up to `vectors-ledger-*`; if it is lost, the next keyed release is a base alone. The built layout has a `keyed` checkpoint, so a cut-off upload resumes with the bytes its draft holds. If the implementation changes in between, the draft holds another build, the publisher refuses it, and it must be deleted by hand.

The `indexFormat` in the released index's provenance chooses the engine (`released_families.py`, `OTZARIA_INDEX_ENGINE` for the driver, which checks it against the provenance it downloads). For `otzaria_search`, `build-plan` plans from the database alone, the index archive is not downloaded and the plugin is not built. `keyed_gates.py` installs the published files with `key-delta` and runs G3 (the key file is the plan's, every key has a code), G4 (nothing dead in a base, every hit resolves to its line by the key file, and those of 20 of the 200 queries to its text by the database) and G6 (recall of the IVF index against the warehouse, floors 0.97). It proves less than `validate_semantic_vectors` in three ways: it opens no lexical index, so nothing says that index holds the same lines; the plan and the key file come from one implementation of the text recipe; and the notes carry no count of the text the windows cover. The retrieval pilot does not run there. A delta is installed after the base before it, and again at the end of its chain, whose earlier delta indexes are built anew because none is kept; `keys.okadelta` is applied to the extras file of the library before, by the gate's own reading of the engine's format, and must give the published `keys.oka`. Only a gate that failed costs the family its delta; no space, a tool's error or a crash while a delta is gated stops the run, and the next one resumes it.

A keyed base can already be published for the same library with a report of `validate_semantic_vectors` alone, by a run made before the index was the new engine's. A publishing run for the new engine then plans, downloads the published files, runs `keyed_gates.py` on them and adds its report to the release as `validation-keyed.json`; no other file of the release changes, and later runs skip it. It does not rebuild: an index is trained anew each time, so another build proves nothing about the published one. If a gate fails, the run stops with an error and the release stays as it is. A delta published by such an earlier run is named in a warning and not gated.

In mode `dry-run`, `index_run` (`OTZARIA_INDEX_RUN`) reads the provenance of an index dry run in place of a release's.

Model profiles require verified cache seeds for both passage and query packages before work starts. Package directories are content-addressed and separate from optional source/planning caches. The retention tool does not delete model packages, warehouse records or active/failed work to make a capacity test pass.

Completed-work retention uses a 40 GiB budget and a two-run limit by default, while always protecting the current directory and unfinished work; total retained bytes can therefore exceed that target. Diagnostic artifacts retain a bounded 16 MiB event tail within a 32 MiB collection budget and are uploaded on workflow success/failure/cancellation where Actions permits cleanup, with 14-day retention. The bounded collection includes base/delta gates and validation, the latest pilot plus receipt-bound successful attempt, capacity decisions and stripped pin/context/receipt digests; it excludes raw plans, queries, model data, configurations and command arguments. Omitted prefixes and malformed partial events are counted. Save qualification evidence with the PR before artifact expiry.

## 5. Disk and memory accounting

The sidecar estimator reports `impossible`, `fits_upper_bound` or `uncertain`. Only a proved base lower bound above the size budget exits with the impossible verdict. Aliases cannot be assumed before their cosine checks. For an unknown rotated layout, the upper bound assumes full-dimensional int8 payload and maximal rotation metadata; it cannot assume the usual 128+64 packing. Ledger JSON separately charges twice the binary codec-parameter length for hexadecimal encoding and up to six times book-name bytes for JSON escaping. Actual assembled-ledger regressions cover both cases. These bounds can be deliberately loose.

The cold remainder forecast uses retained shard bytes, warehouse growth, base and ledger upper bounds, complete frozen previous-ledger/base/chain bytes, old warehouse `index.bin` replacement, G8 work, installed validator candidates, compression and backup files, `ledger.next` copies and a possible single-asset digest-verification download. It also charges a retained retrieval pilot even when a qualification receipt may make that pilot unnecessary. It assumes no reflink, compression or backup-reuse savings, and sums some temporaries even though they currently run sequentially. A rejection means conservative headroom is unavailable; it is not proof that a measured run must consume that many bytes.

When step 6 builds a family's keyed layout (published behind `LIBRARY_VECTORS_KEYED`, or checked by a dry run), the driver decides so right after the estimate and admits it there, cold or not, before any inference or assembly: `capacity.py --stage keyed` charges step 6's own 2 × `segment.oxv` (bounded by `base_upper_bytes`) beside the base release (base and ledger) and its package, which exist and are kept when it runs. Alone it is always below the assembly, so the largest-stage preflight never saw it; run 50734154492 passed every gate and failed only at step 6. The cold forecast lists it as `keyed_layout`. A resume whose verified base release is still on disk is not charged for it again, here or at the assembly. Step 6 still checks the actual segment.

`pilot_storage_bound(dimension, keys, rotated)` admits 1–1,024 keys and dimensions 1–8,192. It includes the derived sample shard, isolated warehouse/index, bounded plan, base/G8/installed copies, ledgers, a possible full-dimensional rotation and bounded JSON metadata. The original committed source shard is already charged by the main shard forecast. Source/receipt metadata has a 64 MiB document cap, and the pilot allowance deliberately assumes long legal names instead of extrapolating from a tiny fixture. Every new or resumed unqualified attempt checks this bound on its actual output filesystem and WSL host before allocating its attempt; a verified completed receipt needs no new allocation. Child `TMPDIR` stays inside that attempt so validator installations use the admitted volume.

Before publication, `publication_budgets` uses the sealed output's actual core-ledger, base, previous-chain, new-delta and rotation sizes. The retained chain may be larger than today's base; at the chain limit it instead accounts for the frozen previous base, matching persistence behavior. STATE receives the future ledger/chain copies; WORK receives a conservative full backup, rotation upload copy and one temporary asset download if GitHub lacks an API digest. Already prepared compressed assets and G8 work are not charged again. The publisher uses WORK for `TMPDIR`; `capacity.py --stage publication --bytes N` checks that volume, while persistence checks STATE. A keyed publication has no backup to charge, and admits its STATE copies together with WORK, so a full disk stops it before its release exists. The parent reserves the sum on any potentially shared volume during overlap, conservatively avoiding an assumption about free-space borrowing across mounts.

WORK and STATE on the same `st_dev` share one combined requirement. Different volumes must each fit their allocation. WSL host checks independently combine future growth backed by the same physical volume. A pending publisher reserve is charged once per common checked volume. Existing plan/input/frozen snapshot/warehouse bytes are already reflected in free space and are not charged again. Cold preflight belongs before the first shard in an empty directory; per-stage guards cover resumed runs. New model/dependency downloads and arbitrary unrelated writes require separate admission. Before a plan exists, the input download/expansion (published asset sizes plus the provenance's uncompressed sizes) and a previous base (its parts' compression bound plus the segment) are admitted at their size; plan export, a complete-notes index rebuild and a ledger restore have no size known in advance and meet only the reserve.

CPU session admission estimates at least 64 MiB or three times graph size per session and uses at most 75% of currently available memory, further limited by explicit caps. These are admission estimates, not measured aggregate ORT RSS. The exact-reference heap tile and rotated encoding scratch are each approximately bounded to 8 MiB plus required output/row storage. Query-vector reuse is bounded to 32 MiB. Rust cache entries above 64 MiB are processed without caching; namespace admission includes concurrent temporary reservations and skips optional writes after ENOSPC/EDQUOT. A single large book is not split across context boundaries, so its working set needs actual measurement.

Diagnostics report phase walls, CPU-seconds, largest child RSS, sampled process-tree RSS, filesystem minimum free/high-water, I/O counters, bytes and cache decisions where available. Concurrent walls must not be summed into end-to-end time. Largest child RSS is not concurrent aggregate RSS, OS block counters are not logical bytes, and child CPU appears after workers are reaped.

During the actual vector job, the collector may make one read-only GitHub jobs API request with an eight-second timeout. It persists the selected job ID and timestamps, not raw runner metadata. Queue duration is available only when that job's API `created_at` and `started_at` are valid; a missing creation timestamp is explicitly unavailable, and workflow-start time is not substituted.

The sampler polls the measured command and observed descendants by PID/start identity, with bounded process count/scan time and explicit unavailable/truncated counters. Summed RSS can count shared pages more than once; short-lived processes and peaks between samples can be missed. Separate compute/publisher phase wrappers do not observe one another's sibling tree, so adding their peak values is not a measured whole-job peak. The workflow also wraps the complete driver in `pipeline_state.py measure --name whole-run`, observing their common parent. A manual qualification run can use the same wrapper with `VECTORS_RESOURCE_PATHS` supplied to that outer process. Filesystem counters group paths by device and include unrelated writers; growth is relative to the first retained sample. Monitor errors or a full diagnostics filesystem do not replace the command's real exit status. GPU VRAM remains a separate worker measurement. Record hardware, measurement interval and limitations; do not manufacture watts or joules from CPU time.

## 6. Reuse, publication and recovery invariants

1. **A receipt is not permission to trust a filename.** Inputs and outputs are rehashed under the state lease. Missing/added/changed files, changed implementation/model/recipe/codec/threshold context, malformed receipts and changes during hashing invalidate reuse. Archived stale/incomplete output is preserved for diagnosis. Invalidation is deliberately conservative and can redo preparation. The `inputs` and `source-catalog` receipts are bound only to what decides their bytes (`input_stage_contexts` in `performance_runtime.sh`), so another script's change keeps them; when that cannot be named, the full implementation context applies.
2. **Source independence survives caching.** The validator's expected records come from authenticated index/database source, not from the plan it is checking. Raw source, producer recipe results and validator expectations use distinct namespaces. A producer catalog is accepted only with externally authenticated SHA-256 and matching source bytes/implementation. Whole-book changes invalidate context-sensitive results.
3. **Vector semantics remain exact.** Meivin passages use their pinned package; query vectors use the application's INT8 package one text at a time. Pardes uses one text per exact INT8 CPU graph call; grouped IPC does not combine graph inputs. Batching scan queries and heap work does not relax accumulation or tie ordering. G1–G10 retain their applicable contracts, and G8 reconstructs independently.
4. **A warehouse snapshot is process-scoped.** Shared readers hold a filesystem lock; append/repair needs the exclusive lock. In-process verification reuse ends with that handle. New commands/restarts verify again. Reimporting fully held, verified shards leaves data/index/batch history unchanged; corruption of committed bytes remains fatal.
5. **A shard becomes reusable only at atomic commit.** It binds plan/model/package/dimension, actual skip/take, vector/key sizes/digests, key order and required parity. Corrupt committed output is refused. Uncommitted output is archived only after retained completed work validates. A changed future window size never reinterprets committed ordinals as coordinates.
6. **Prepared publication is immutable.** A typed capsule and sealed inputs bind manifests, gates, data, frozen predecessor and rotation before background work. The publisher checks the prepared receipt before side effects. Neither cached shell fragments nor `eval` are used. Only one family publisher runs at a time.
7. **Publication reconciles content, not just size.** Owned drafts carry a complete intent. Fresh remote state is checked before missing-asset mutations and finalization. Ambiguous network responses are reconciled by verified name/size/digest. Existing complete published output can be reused; wrong/extra published assets fail without deletion or clobber. API digests avoid unnecessary large downloads when present; absent digests trigger download-and-hash verification. A bounded process-local cache reuses that verified hash only with the same repository/tag, immutable asset ID, name, size, update timestamp and uploaded state. Missing metadata disables reuse; it never trusts a persistent name/size-only receipt.
8. **Published base and recoverable ledger are separate facts.** Retained unfinished work repairs a base-published/ledger-incomplete state only when its rebuilt uncompressed segment digest/size, identity and version match the published base exactly. Sealed `.next/.prev` generations recover rename interruptions; an incomplete `.next` is preserved, and a verified `.prev` can be restored when current is absent. No stale snapshot is relabeled as the newest ledger.
9. **Backups retain their dependencies.** Each chunk manifest flattens references to immutable release assets and lists `retention_dependencies`. Default maximum incremental depth is four; missing/mismatched historical content or the limit forces a full new backup. Restore verifies compressed chunks, raw chunks and complete files into private staging before promotion. Never delete referenced releases merely because a newer backup exists. The public application delta-chain limit (currently eight) is separate from backup depth.
10. **Cleanup must preserve unfinished work.** Optional caches have bounded admission/LRU retention; completed work is eligible only when all existing family work is complete. Current runs, failed work, ambiguous assets and incomplete ledger generations are retained. Failed-work accumulation can still fill a disk and must be reviewed explicitly; a capacity failure is not authorization to erase it. Parent cancellation terminates owned descendants, including isolated sessions, before releasing the state lock.

## 7. Running and measuring the pipeline

Run commands from the repository root unless a block explicitly changes directory. Use an existing immutable library release tag and verified model packages. Keep inputs immutable during standalone planner/validator/worker experiments; do not run an independent mutation against a state directory currently leased by the workflow.

### Build, dry-run and retry

```bash
STATE=/home/runner/otzaria-vectors
TAG=v41-20261126162443  # replace with the intended existing library release
FAMILY=meivin-qa491-windows-onnx
WORK="$STATE/work/$TAG"

bash .github/scripts/vectors/bootstrap_runner.sh --state "$STATE"
bash .github/scripts/vectors/build_library_vectors.sh \
  --tag "$TAG" --mode dry-run --family "$FAMILY" \
  --state "$STATE" --work "$WORK" --repo Otzaria/SeforimLibrary
```

A dry-run performs real planning/inference/import/assembly/validation/packaging and can be expensive. It publishes nothing and persists no new published ledger, but it retains compatible warehouse embeddings and work. Ordinary invocations already check reusable stages; `--resume` explicitly selects retained/legacy recovery and is required for older compact work without a general journal.

```bash
bash .github/scripts/vectors/build_library_vectors.sh \
  --tag "$TAG" --mode auto --family meivin-qa491-windows-onnx --resume \
  --state "$STATE" --work "$WORK" --repo Otzaria/SeforimLibrary
```

This second command authorizes publication. An already published family is inspected before input downloads or computation; a missing later family can proceed. Keep the same work path when recovering an incomplete upload/backup/delta. A changed context reruns affected checks and preserves prior incomplete artifacts; do not remove receipts to force an unverified skip.

### Inspect a capacity decision

The driver uses `estimate.json` for early base feasibility and stage budgets. The cold remainder API is:

```bash
python3 .github/scripts/vectors/capacity.py --stage preflight \
  --estimate "$WORK/$FAMILY/estimate.json" --work-path "$WORK" --state-path "$STATE" \
  --warehouse-path "$WAREHOUSE" --known-chain-bytes "$FROZEN_PREVIOUS_BYTES" \
  --pending-upload-bytes 0 --reserve-gib 2 --report "$WORK/capacity-review.json"
```

`FROZEN_PREVIOUS_BYTES` is the complete frozen previous ledger/base/chain size, or zero when no previous candidate exists. An absent fresh warehouse is valid. STATE must describe the warehouse/ledger filesystem. The report separates named WORK/STATE allocations, guest filesystem checks, physical host checks and assumptions; do not replace an uncertain size bound with an assumed compression ratio.

### Bounded retrieval qualification before later inference

`VECTORS_RETRIEVAL_PILOT=auto` checks a profile receipt under `STATE/qualifications`. Its context is stable across library tags but binds production source/pins/patches/binary receipts, model identity, passage/query packages, codec, alias threshold, recall floors and rotation. When assembly keeps a previous epoch, qualification extracts and verifies that ledger's exact rotation, even if a newer rotation was pinned meanwhile. Only a successful full base validation with G3, G4 and G6 passing writes `STATE/qualifications/evidence/<family>.json` and seals that profile. A failed or passing subset pilot cannot manufacture that qualification.

When a profile needs qualification and `TO_EMBED > 0`, the driver uses the persistent worker path. After at most 1,024 new vectors are atomically committed and numerically qualified, `embed_worker.py --retrieval-pilot-config PATH` calls `retrieval_pilot.py` before the next window while its backend session remains loaded. On resume, the earliest verified committed shard can supply the pilot before remaining model load; an all-retained worker queue can qualify without loading the passage model or repeating inference. A pilot failure preserves the paid shard and starts no later window. With zero missing embeddings, there is no expensive inference to protect, so the build proceeds to full assembly/validation directly.

The generated JSON configuration identifies immutable inputs/tools, exact query package, target codec, recall floors, at most 1,024 keys and normally 32 queries. Each helper command has a bounded timeout (900 seconds by default). Its vector sample is the first bounded prefix of the authenticated committed shard. The helper streams source records but retains at most one native first-window occurrence per selected key. Repeated common keys cannot expand occurrence count; auxiliary window-only keys are excluded, and an insufficient native sample fails explicitly rather than fabricating anchors. It checks vector/key bytes, source records, tools, context and output receipts before reuse. Neither the production warehouse nor committed source shard is modified.

The isolated base is assembled and sidecar-verified, then the actual validator runs one-text query inference, `scan_many` and exact reference with **G3/G4 explicitly skipped only for this subset pilot**. Independently sampled index queries, or explicit bounded queries, compare target-codec ranking against those same uncompressed sample vectors. This is an early codec/model compatibility and retrieval smoke test, not semantic relevance evaluation or whole-library recall evidence. Pilot reports declare `publication_eligible: false`; they are not the published full validation reports. Aliases are disabled in the pilot. A pinned/kept rotation is used when available; otherwise an explicitly allowed sample-fitted rotation is labeled `rotation_is_final: false`. This does not qualify full-corpus coverage, final aliases, tails, every distribution of query lengths or a subsequently fitted full-corpus rotation. Full G3/G4/G6 and the applicable assembly gates still run before publication.

For an existing generated config and committed shard, the diagnostic entry point is:

```bash
"$STATE/venv/bin/python" .github/scripts/vectors/retrieval_pilot.py \
  --config "$WORK/$FAMILY/retrieval-pilot-config.json" --shard "$COMMITTED_SHARD"
```

Run it under the same state lease with immutable inputs. Do not substitute its report for full `validation.json`, lower floors to force a pass, or edit a qualification receipt by hand. `VECTORS_RETRIEVAL_PILOT=false` is an explicit operational opt-out, not a quality waiver; it retains full-library validation and should be recorded in experiments.

### Bounded CPU/GPU measurement

Start with a small shared sample and a finite timeout before running the full crossover grid:

```bash
PLAN="$WORK/$FAMILY/plan"
. .github/scripts/vectors/model-pins/qa491.env
PACKAGE=$("$STATE/venv/bin/python" .github/scripts/vectors/model_package.py fetch \
  --cache "$STATE/model-cache" --checksum "$PASSAGE_PACKAGE_CHECKSUM" \
  --graph "$MODEL_GRAPH" --cache-only)
"$STATE/venv/bin/python" .github/scripts/vectors/benchmark_worker.py \
  --plan "$PLAN" --model-dir "$PACKAGE" --graph document.fp32.onnx \
  --backends both --counts 1000,5000 --max-sample-records 5000 --repeats 3 \
  --cpu-config 4x2 --gpu-config mixed:32768:1024 \
  --run-timeout 600 --work-dir "$WORK/benchmark-scratch" \
  --output "$WORK/worker-benchmark.json"
"$STATE/venv/bin/python" .github/scripts/vectors/worker_policy.py \
  --plan "$PLAN" --model-kind meivin --profile "$WORK/worker-benchmark.json"
```

This executes real inference and uses a GPU for `both`. For Pardes select its plan and `model-pins/pardesqa491.env` package first, then use `--model-kind pardesqa491 --graph model.onnx --backends cpu`; no GPU comparison is supported. Expand to `1000,5000,15000,50000,150000` only after the bounded run is valid, with a correspondingly explicit sample cap and time budget.

The benchmark starts a fresh worker for each measurement, includes load/tokenization/parity/write cost, alternates backend order and requires three successful quality-passing repeats. OS/model-file caches may be warm; it does not claim a cold machine. Policy interpolation is limited to measured sizes and matching model/package, source, runtime and hardware identity. A Meivin choice changes only with both backend alternatives available. The driver reads `STATE/benchmarks/worker-meivin.json` or `worker-pardesqa491.json`; install a reviewed profile under the state lease only after checking its evidence. No production profile is shipped. Warm-session metrics should be compared separately from fresh-worker crossover measurements.

### Bounded storage/compression measurement

```bash
python3 .github/scripts/vectors/benchmark_pipeline.py --input "$EXAMPLE_SEGMENT" \
  --scratch /mnt/fast/vector-bench --scratch /opt/vector-bench \
  --max-sample-mib 64 --sample-offset 0 --repeats 3 \
  --zstd-level 1 --zstd-level 10 --zstd-threads 1 --zstd-threads 2 \
  --output "$WORK/io-benchmark.json"
```

Use actual approved scratch locations and repeat representative offsets. The tool preserves the source, verifies copies/decompression, fsyncs writes and removes its temporary sample. Unsupported mandatory reflink is reported. The first observation has uncontrolled cache state; subsequent observations follow an explicit read. No global cache drop occurs. Optional `--measured-upload-bytes-per-second` with `--upload-measurement-reference`, and equivalent download options, enable sample-specific total-cost estimates. Without a measured rate and evidence reference, no network-time estimate is invented.

### Synthetic observations already obtained

The local sidecar benchmark used 100,000 synthetic 256-dimensional vectors, 12 queries, four threads and batch size 12. Warm all-book median: separate scans 5.91 ms versus batched 2.85 ms; 5% book filter: 2.13 ms versus 0.587 ms. Outputs were checked equal. Command in the patched sidecar checkout:

```bash
cargo bench --locked --bench vector_search -- \
  --store oxv --vectors 100000 --dim 256 --queries 12 --threads 4 --batch 12
```

The plugin loader experiment used 10,000 synthetic documents, two segments, debug profile and four alternating warm rounds: old loader 207–215 ms versus reused loader 48–51 ms; constructions fell from 10,000 to one for that sample, with equal document values. Its ignored test is `doc_store::tests::measure_reused_document_loader`. These are operation-level local measurements, not production hardware, a full corpus, or a forecast of total workflow acceleration. Earlier issue microbenchmarks for sparse JSONL and norm serialization were exploratory single-run evidence; the numerical tests now establish their contracts, but runner performance acceptance is still required.

## 8. Tests and evidence to attach to the PR

The change-scoped [vectors-performance-ci.yml](../../workflows/vectors-performance-ci.yml) runs on hosted runners with read-only repository permissions. Python 3.12 uses exact NumPy/ONNX/ORT/tokenizer pins and a CPU PyTorch 2.9.1 wheel. The guarded, file-backed [run_test_suites.py](run_test_suites.py) entry point discovers every `test_*.py` in this directory, verifies that all discovered tests ran, and fails on zero tests, skips, errors or failures. Its `FINAL_GATE` JSON reports overall and per-class test counts and timings. The file entry and `if __name__ == "__main__"` guard are required by the real ONNX tests' multiprocessing spawn path; do not substitute inline discovery from standard input. This exercises real small ONNX/PyTorch contracts without claiming ROCm qualification. Rust CI applies the exact patches to clean pinned sources, runs mock semantic/distribution tests, and checks production feature builds with bounded Cargo jobs.

Only this test workflow cancels superseded checks with `cancel-in-progress: true`. The production vector workflow retains `cancel-in-progress: false`, `queue: max` and its state lock; test cancellation does not change paid-build recovery or publication semantics.

For local numerical testing, use an environment containing the same test dependencies plus PyYAML and zstd. A minimal system Python may skip optional numerical tests; that is not equivalent to the strict CI gate.

```bash
python .github/scripts/vectors/run_test_suites.py

CHECK_DIR=$(mktemp -d)
bash .github/scripts/vectors/ci_dependencies.sh "$CHECK_DIR"
```

`ci_dependencies.sh` needs the tested Rust 1.92 toolchain, Git and dependency-network access; it refuses to overwrite existing dependency checkouts. It downloads/builds source dependencies, not the production corpus or model packages. Keep its compile output on a filesystem with sufficient headroom. See the patch README for the exact override and lockfile contract.

Implementation checkpoints include 18 focused capacity tests and 21 transport tests alongside storage/ledger recovery suites; 109 worker tests in an isolated environment with the actual NumPy/ONNX/ORT/tokenizer pins and CPU PyTorch, followed by a 171-test combined worker/runtime/bootstrap/sampler/integration run after the pilot hook; sidecar full distribution/runtime compatibility tests plus the new identity/estimate tests; and plugin export/validator tests for cached/full byte equality, notes/context/delete/rename, independent corrupted candidates and identical tiled G6. These are overlapping component results, not one claimed final global test count. The final PR CI/logs are authoritative for the final patchset. `test_retrieval_pilot.py` covers bounded fanout, mutation/corruption, below-floor or unmeasured reports, retained evidence, explicit rotation scope, per-attempt disk admission and input/output isolation. A separate actual-sidecar/mock-plugin pilot round trip used 64 keys and two queries with recall 1.0; this checks executable integration, not production model recall.

The strict numerical tests include a dynamic-quantization graph where cross-text batching changes output, and prove one-text IPC groups retain exact reference bytes. Recovery tests interrupt actual ONNX output, change later window sizes and verify retained bytes/mtimes. Real zstd tests inject truncation/hash mismatches. Transport tests simulate completed-but-lost responses, partial wrong uploads and an interleaved draft publication. Ledger tests cover both rename crash boundaries. None launches a production vector workflow.

## 9. Qualification, rollout and rollback

Measure the audited code and this patchset against the same immutable inputs, pinned model packages, hardware, filesystem placement and explicit cache conditions. Use independent copies of the same initial warehouse/ledger for comparisons; sequential dry-runs against one advancing warehouse do not have equal missing-vector work. Budget those copies and do not hard-link mutable data. Separate job queue delay, runner setup, useful work and retries. Use three repeats for short experiments with median/range; for expensive cold builds, qualify bounded representative samples first and then perform the necessary full run.

| Qualification scenario | Required evidence before closing affected tasks |
| --- | --- |
| Complete no-op | Exact publication inspection; zero planner/inference/assembly/validator/upload work. Account separately for metadata/report integrity reads. |
| Current two-family warm update | Full end-to-end before/after plus source/planning/G3/G4/G6/assembly/upload/backup breakdown; new/reused keys and cache bytes; unchanged quality. |
| Codec or epoch change | At most one source plan pass, compatible warehouse reuse, correct invalidation, independent full gates and no incompatible delta. |
| Cold model build | Size/capacity admission before inference, representative parity and retrieval pilot, measured throughput and peak CPU/RSS/VRAM/disk, full-corpus gates afterward. |
| Shard/assembly/validation/upload/backup interruption | Resume missing work only; corrupt completed output is refused; published base remains immutable; exact target ledger and missing delta/backup are recovered. |
| Fresh-host backup restore | Exact ledger/rotation bytes, all dependency assets available, correct next delta, base/delta/chain installation and measured restore cost. |
| Overlap and filesystem placement | End-to-end reduction including contention/staging cost; no excess resource peak or publication-order race. Keep serial/default placement if the experiment does not improve the selected workload. |
| New kernel/backend/policy | Exact numerical qualification for its inputs/mode/shape/runtime/hardware plus full retrieval floors. No extrapolated policy outside measured sample sizes. |

The issue's initial engineering target is a 50% reduction in warm end-to-end time after establishing a current baseline. That remains a target, not a measured result or guarantee. Historical windows recall@10 was 0.9705 against 0.97, so apparently small quality regressions cannot be rounded away. Retain each applicable gate and its full evidence.

Roll out first in dry-run on one QA491 family using verified packages and a distinct work path, then both families and their topology checks. Record the patchset digest, runtime versions, hardware/filesystems, identities, input checksums and benchmark conditions. Exercise restart boundaries with fixtures before a deliberately controlled runner interruption. Review diagnostics and capacity reports, then enable publication through the existing explicit mode/repository policy. Test the clean-host backup path before treating smaller backups as operationally sufficient.

For an immediate operational fallback, set `VECTORS_OVERLAP_UPLOADS=false`, leave prefetch/autotune/SDPA disabled, and remove a measured worker profile from selection under the state lease to return to the pinned fallback. Do not disable gates, replace an identity or lower a recall threshold to make a speed experiment pass. To compare uncached planning, invoke the exporter on isolated immutable inputs without its optional cache/catalog arguments; a zero cache-admission budget only stops new writes.

For a code rollback, stop at a safe boundary, preserve work/state and verified backups, revert the reviewed change, and rerun the matching bootstrap under its lease. Binary/cache receipts must match that code's pins/patchset; never manually relabel receipts. Public vector/warehouse formats were not changed by these optimizations, but chunked CI backup restore is a new helper capability: retain a verified local ledger or the new restore tooling when reverting to an older driver that only understands legacy tar backup. Preserve referenced backup releases and published vector releases. A correction to an immutable published artifact requires a new reviewed publication/version path, not clobbering an asset in place.

### T33 decision: keep a full base for every supported release

Current release-v1 clients need a base for empty installation. The pipeline still builds, gates and publishes a full base even when the delta is tiny. `publication_policy.py --request-delta-only` writes a reviewable refusal and exits 2; a supplied capability document is recorded as unadopted evidence and cannot activate an unimplemented client protocol.

Reconsider periodic bases only with a versioned catalog that identifies a reachable verified base and complete bounded chain, tested empty-install and upgrade/rollback behavior, explicit fallback for supported old clients, missing-chain recovery, independent topology gates and measured server/client cost. The historical 8.2 MB versus 1.87 GB example motivates that work; it does not prove those compatibility requirements. This PR implements the safe decision and measurement hook, not the protocol migration. Keep #174 open until its measured acceptance and explicitly deferred architectural decision are reviewed.
