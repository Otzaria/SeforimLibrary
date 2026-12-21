# Reviewed Phase1 recovery records

`manual-generate-release.yml` accepts an optional `phase1_recovery` selector,
currently `48780359002:1`. An empty selector keeps the ordinary build path.
The selector must name a record in this directory; it never supplies a path.

The record binds the exact raw SHA256 of the independently verified `READY.json`
at `/mnt/d/OtzariaRecovery/run-<id>/attempt-<attempt>/post-generate`, its original
source/control commits and all 15 public inputs. The six files are a closed
post-Generate/pre-Linker DB, advanced allocator buildstate, Linker sidecar,
compressed lines snapshot, link-import metrics, and image-embedding report.
The original failed run and successful Generate/Dump steps are checked through
the Actions API. Private inputs are not supported by this public backup format.

The v1 backup did not record the mutable acronymizer and allocator seed pins.
Those must be independently established and reviewed here, together with the
DB's numeric version/schema. For run 48780359002 attempt 1, the acronymizer pin
comes from reconcile job 149966875137, the allocator pin from the retained
parent runner command file (only the three ALLOCATOR_SEED_* names were read),
and DB version 43/schema 7 from an immutable read-only metadata query on the
verified backup. The seed digest also matches the published v42 asset.

Recovery fails if a newer release has consumed that numeric version or changed
its allocator seed. It downloads the exact acronymizer again for the existing
full-DB QA. The release timestamp is calculated normally: `releaseName` was only
a separate text file, while the numeric DB version is embedded in `schema_meta`.

On the local runner, recovery first checks mounted Windows volumes and at least
40 GiB physically free on C: and 20 GiB in the guest workspace, including after
input extraction and again after the copy. Before copying it requires the normal
44 GiB MemAvailable gate and enough tmpfs capacity for both restored Phase1 and
Phase2's DB/buildstate pair publication. These reserves do not size a future
Linker cache: the operator must ensure that the complete child job has room.

Only six regular, non-symlinked files are copied to a new incomplete staging
directory in the empty tmpfs. Source-stream and destination hashes, global
pre/post file identities, the manifest, DB version/schema, and image failure
gate must all pass before no-replace publication. A failure never overwrites
the backup or falls back to Generate. The workflow's ordinary tmpfs cleanup
removes an incomplete attempt; the persistent backup is untouched.

Only Generate, Dump and reseeding are skipped. Immutable snapshot publication,
new Linker dispatch (with new run/request identity) or explicitly selected
Linker recovery, Phase2, required QA, packaging and normal publication remain.
This is separate from `release_checkpoint.py`: a later attempt may still resume
its own sealed final-assets checkpoint with the same complete dispatch inputs.

## Automatic checkpoint

Without a selector, the local runner keeps the same six files by itself:
`.github/scripts/phase1_checkpoint.py` saves them right after the Dump into
`${XDG_CACHE_HOME:-~/.cache}/seforimlibrary/stage-checkpoints/phase1/current`,
with a READY.json the runner wrote and hashed itself, and a later run restores
them before Generate when its whole key matches: source commit, every pinned
input, acronymizer, db_version and seed, the Phase1 workflow steps with the
control scripts they run, and the toolchain. Only the trust differs from this
reviewed format; anything that does not match runs the ordinary build instead
of stopping. There is one checkpoint at a time, replaced by the next save and
kept after publishing. A requested `phase1_recovery` disables both automatic
steps for that run.

Automatic restore verifies that `build/` is an empty, real directory even when
the checkpoint is absent or its key differs. An existing file or an inaccessible
target stops the job without changing those files; it must never let the ordinary
Seed/Generate path consume a partial build from another attempt.
