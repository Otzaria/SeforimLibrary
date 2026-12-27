# Pipeline performance follow-up: #174 and #183

This follow-up removes repeated work while retaining the existing quality gates,
numerical policies, stable IDs and release formats. It is a bounded implementation
step, not completion of either performance issue or a whole-corpus speedup claim.

## Vector stage identities (#174)

Previously every retained stage depended on the entire G6 floor/sample policy.
Changing that policy invalidated planning and assembly as well as validation.
The driver now maintains two contexts:

* Build receipts retain implementation, dependency patch, model, package, codec,
  alias, input and output identities. Only literal `G6_FLOORS` / `G6_QUERIES`
  assignments are excluded from their pin identity.
* Validation and prepared-publication receipts retain the full pin/configuration
  identity. They must rerun after policy changes.

The pin normalizer accepts only a conservative literal assignment subset. Unknown
shell syntax or indirect references fall back to hashing the full pin file.
All receipt input/output digests are still checked. The first run of the new
implementation invalidates older receipts intentionally. Unrelated script edits
still invalidate contexts conservatively; this change does not attempt a complete
per-stage implementation dependency graph.

This applies to retained local work. Already published immutable families retain
the existing completed-release inspection policy; a changed sample count does
not force those releases to be rebuilt or republished.

## Exact G6 reference reuse (#174)

This was the validator of the engine before `otzaria_search`, which the pipeline no
longer builds; `keyed_gates.py` runs G6 now. The multi-candidate validator could reuse exact top-k results within its one held,
verified warehouse session. Each candidate still independently constructs and
verifies its exact reference and runs G3, G4 and its own runtime retrieval scan.
The cache requires the same complete sorted live-entry identity and the exact
query-vector bits, ordering and scan configuration. Equal key counts alone are
insufficient. Admission is bounded, with normal exact computation on a miss or
when the result would exceed the cache budget. No reference results persist
between validator processes.

The pinned dependency patch and its digest manifest change together. Bootstrap
therefore rebuilds the corresponding binaries; cached preparation is invalidated
through the existing patchset identity. Model weights, query one-text inference,
recall floors, sample counts and base/delta formats are unchanged.

## Append storage configuration (#183)

`appendOtzariaLines` and `appendOtzariaLinks` now honor `-PinMemoryDb=false`, as the
generation wrappers already do. Their default remains RAM. Explicit disk mode
uses the existing verified candidate and DB/buildstate pair publication path,
avoiding the RAM path's per-table seed and `VACUUM INTO` export. A distinct
`-PpersistDb` remains supported; link append uses the output of line append.

The CLI fixture compares all logical application rows between RAM and disk paths,
including stable IDs and authored links, and checks that a separate base DB and
allocator remain byte-for-byte unchanged. Disk mode's full-corpus time/RSS still
needs measurement on the build runner; a storage option is not a universal speed
guarantee.

## Notification failure after publication

The notification job still fails if the cross-repository workflow dispatch fails.
Its error and job summary now explain the HTTP 403 permission requirement and the
existing **Re-run failed jobs** path (`gh run rerun RUN --repo REPO --failed`).
This retries the failed notification without rerunning the successful vector job.
The change does not modify `PIPELINE_TOKEN`, broaden permissions or retry a 403
automatically.

## Verification and remaining qualification

Focused checks:

```bash
python3 -m unittest discover -s .github/scripts/vectors -p test_stage_contexts.py -v
python3 -m unittest discover -s .github/scripts/vectors -p test_notification_recovery.py -v
./gradlew :otzariasqlite:jvmTest --tests '*OtzariaBookRenameCliTest'
```

Reproduce the actual patched Rust sources and both feature sets with
`.github/scripts/vectors/ci_dependencies.sh`; see the
[dependency patch instructions](../../.github/scripts/vectors/patches/README.md).
The existing vector CI discovers the new Python tests automatically. Local macOS
driver tests need GNU coreutils/findutils/tar/sed and an actual nonsymlink temporary path
(for example `TMPDIR=/private/tmp`); production runs on Linux.

Before claiming production savings, compare the same library/index/model inputs
on the runner, with cache state and toolchain recorded. Check the new exact-cache
hit/miss metrics, unchanged G3/G4/G6 verdicts, per-stage wall time and aggregate
peak memory. Preserve the 2,000-query windows sample and current floors. A warm
recovery run with no new embeddings is not a cold-build baseline.

Intermediate DB phase checkpoints, a shared append session, extracted-tree
caching, allocator persistence changes, cache admission/eviction policy, and
query-batch tuning remain separate work. Each needs its own failure/byte-parity
proof or measured runner experiment. Full v1 bases continue to be published.
