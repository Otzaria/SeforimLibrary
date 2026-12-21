# Reviewed Rust dependency patches

Refs [SeforimLibrary #174](https://github.com/Otzaria/SeforimLibrary/issues/174). These patches keep the coordinated planner, validator and sidecar implementation reviewable in **one SeforimLibrary PR**. They are explicit source dependencies of the vector build, not unpublished moving branches or runtime downloads of arbitrary patches.

The upstream pins remain in [pins.env](../pins.env). [manifest.json](manifest.json) records the corresponding repository, full base revision, patch filename and SHA-256 for each dependency. The patchset identity is the SHA-256 of the manifest itself after every referenced patch digest has been verified. Do not copy a digest from this README: the committed manifest is the authority and changes when the reviewed patch content changes.

| Dependency | Exact upstream base | Patch |
| --- | --- | --- |
| [Otzaria/SeforimLibrarySemanticSearch](https://github.com/Otzaria/SeforimLibrarySemanticSearch) (the sidecar crate in `crates/engine`) | `7b440d565fe3c68e744dd34f27f6babfc56ffa9b` | [sidecar.patch](sidecar.patch) |
| [Otzaria/otzaria_search_engine](https://github.com/Otzaria/otzaria_search_engine) | `ee0555d14522fdf836cfd0aed52368aea6f6955c` | [plugin.patch](plugin.patch) |

## Scope and attribution

The pinned sidecar already includes upstream [PR #36, `scan_many`](https://github.com/Otzaria/otzaria-semantic-search/pull/36), merged as [`fff4b0ae7cf3e044a5d26312e89f36e09ed93cc0`](https://github.com/Otzaria/otzaria-semantic-search/commit/fff4b0ae7cf3e044a5d26312e89f36e09ed93cc0). The patch retains the coordinated planner/validator optimizations without duplicating that implementation. Preserve upstream license/copyright notices when updating or upstreaming the patches. The plugin reads index schemas 10–12, and both dependencies include the frozen Daas normalization contract.

Daas P256 uses the v41 `rot-head-source-norm-v1` encoder with its pinned full-width 256 i8 rotation. Assembly preserves the rotated norm via the existing scale. The identity preflight, pilot, release manifest, and G1/G5/G8 verification use the same policy. Other families retain their historical encoding.

Additional sidecar changes are:

- `src/distribution/gates.rs`: exact reference `top_k_many`, bounded query tiles, retained worker scope, competitive heap cutoff and ordered parallel G5 checks.
- `src/semantic/oxv/writer.rs`, `src/distribution/assemble.rs`, `execution.rs`: bounded parallel rotation/encoding with serial output order and a canonical codec-to-release-identity helper.
- `src/distribution/alias.rs`: bounded decoded-source/neighbor reuse without changing alias decisions.
- `src/distribution/warehouse.rs`: shared snapshot lock and fully held reimport no-op; existing committed-data verification and crash repair remain required.
- `src/distribution/estimate.rs`, `src/main.rs`: plan-only conservative size/disk estimates and CLI reporting.
- `src/distribution/assemble.rs`: `release-files` lists a release with no IVF index by its segment, as the families the released application installs are published.
- Corresponding exactness, corruption, lock, byte-compatibility, estimate and CLI tests. The upstream scan benchmark remains available in `benches/vector_search.rs`.

The plugin patch changes:

- `rust/src/semantic_plan.rs`: reusable document loaders, ordinal grouping, fewer text copies, source catalogs, authenticated per-book recipe reuse, byte-guided batching and an equivalent range sampler.
- `rust/src/semantic_plan_cache.rs`: content-addressed source/expected/plan entries, source authentication, bounded/concurrent admission, durable receipts and safe fallback when optional cache capacity is exhausted.
- `rust/src/bin/export_semantic_plan.rs`: cheap `--identity-only`, canonical optional `--codec`, catalog producer and optional cache/metrics arguments.
- `rust/src/bin/validate_semantic_vectors.rs`: independent multi-candidate topology validation sharing source/query preparation and a verified warehouse session, tiled runtime/exact scans and detailed timing. A 32 MiB process-local exact-result cache requires the complete verified live-entry digest and exact query-vector bits within the same locked warehouse snapshot; every candidate retains its own live-key verification, runtime scan and gates.
- `rust/src/doc_store.rs`, exporter/validator tests and a focused ignored loader benchmark.
- `rust/Cargo.lock`: the sidecar package changes from a git-source lock entry to the reviewed local path override, with the workspace crate's `libc` edge. The dependency declared in `Cargo.toml` still names its immutable upstream revision. No absolute build-machine path is committed.

Model weights, package checksums, text identities, query-model one-text semantics and public vector/warehouse formats are not replaced by these patches. The implementation and acceptance map is in [PERFORMANCE.md](../PERFORMANCE.md); its remaining runner/GPU/corpus qualifications are not implied complete by the existence of the patch files.

## How bootstrap applies and builds them

[dependency_patches.py](../dependency_patches.py) verifies the manifest format, adjacent patch paths and SHA-256 digests. Application requires a clean checkout whose `HEAD` is exactly the recorded revision. It runs `git apply --check --whitespace=error` before applying with the same whitespace policy. A dirty tree, wrong revision, changed patch bytes or already applied patch is refused; it does not reset the checkout, silently resolve conflicts or update upstream branches.

[bootstrap_runner.sh](../bootstrap_runner.sh) holds the persistent state lease, prepares fresh source trees under `STATE/build`, applies the patches, and builds:

```text
sidecar: cargo build --release --locked -p otzaria-semantic-search --features onnx-backend --bin otzaria-semantic-search
         cargo build --release --locked -p build-plan -p key-delta --bin build-plan --bin key-delta
plugin:  cargo build --release --locked --features semantic
           --bin export_semantic_plan --bin validate_semantic_vectors
```

For the plugin, bootstrap adds a Cargo configuration equivalent to:

```toml
[patch."https://github.com/Otzaria/otzaria-semantic-search"]
otzaria-semantic-search = { path = "<the same patched sidecar checkout>/crates/engine" }
```

This override is essential: all three executables must use the same reviewed sidecar implementation. The patched lockfile makes this build work with `--locked`; the build does not run an unconstrained dependency update. Runtime paths are supplied through a quoted Cargo configuration, not stored in the lockfile.

Bootstrap sets `OTZARIA_VECTOR_BUILD_ID` to the verified patchset identity before compilation. The plugin includes it, relevant source text and its lockfile in persistent-cache implementation identity. A sidecar change therefore invalidates dependent cached planning/validation preparation instead of relying only on unchanged plugin source.

Each installed executable has `.rev`, `.build` and `.patches` receipts: upstream base revision, build argument/features, and patchset identity. Exporter and validator are built together and their patch markers are invalidated before replacing either executable; their markers are committed last. Interruption cannot make a partially replaced pair pass a warm check. The driver checks all three patch receipts before production use. Receipts identify selected build inputs; they are not a signature or a complete audit of every installed executable byte.

Sources are removed after bootstrap. The shared Cargo target is retained up to `VECTORS_COMPILER_CACHE_GIB` (default 8 GiB) and is cleared only after binaries are installed if it exceeds that limit. Cargo's own fingerprints govern reuse across toolchain/feature/source changes. CI selects Rust 1.92.0; production bootstrap uses the installed Cargo/Rust toolchain, so record its version in performance qualification rather than assuming a compiler upgrade occurred during a warm binary reuse.

## Reproduce from the repository

From the SeforimLibrary repository root, with Git, Python 3 and the tested Rust 1.92 toolchain available:

```bash
python3 .github/scripts/vectors/dependency_patches.py identity

CHECK_DIR=$(mktemp -d)
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 \
  bash .github/scripts/vectors/ci_dependencies.sh "$CHECK_DIR"
```

[ci_dependencies.sh](../ci_dependencies.sh) clones each exact upstream revision into the fresh directory, applies the verified patch, sets one shared target directory/build identity, and executes:

1. Sidecar `cargo test --locked --features mock-embedding`.
2. Sidecar production-feature `cargo check --locked --features onnx-backend --bin otzaria-semantic-search`.
3. Plugin `semantic-mock` exporter and validator binary targets **and** the `export_semantic_plan` / `validate_semantic_vectors` integration-test targets, with `--no-default-features --features sqlite-bundled,semantic-mock` and the local sidecar override. Both `--bin` and `--test` selections matter: selecting only the binaries does not execute these integration tests.
4. Plugin semantic-planning library tests under the same mock feature set.
5. Plugin production `--features semantic` checks for both binaries.

The script refuses to replace existing dependency directories. It needs access to GitHub and Rust dependency sources; it does not require production credentials, a GPU, model packages, warehouse or full corpus. Some intentionally ignored Rust scale/benchmark tests require explicit selection. Python's strict numerical CI gate is separate in [vectors-performance-ci.yml](../../../workflows/vectors-performance-ci.yml).

To inspect patched source or run a focused test after that script, use the retained `CHECK_DIR/sidecar` and `CHECK_DIR/plugin/rust` trees. Keep the override for every plugin command:

```bash
SIDECAR_TREE="$CHECK_DIR/sidecar"
PLUGIN_TREE="$CHECK_DIR/plugin"
sidecar_path=$(python3 -c 'import json,sys; print(json.dumps(sys.argv[1]))' "$SIDECAR_TREE")
cargo test --manifest-path "$PLUGIN_TREE/rust/Cargo.toml" --locked \
  --config "patch.\"https://github.com/Otzaria/otzaria-semantic-search\".otzaria-semantic-search.path=$sidecar_path" \
  --no-default-features --features sqlite-bundled,semantic-mock \
  --lib doc_store::tests::measure_reused_document_loader -- --ignored --nocapture
```

That loader benchmark is synthetic and opt-in. The sidecar scan benchmark is documented in PERFORMANCE.md. Their results must be labeled with input size, compiler profile, cache state and hardware; neither establishes a full production workflow gain.

## Reproducible update procedure

Perform updates in explicit development checkouts, then regenerate and verify the committed patch artifacts. Do not patch installed runner binaries or edit their receipt files by hand.

1. **Choose and record the bases.** For a same-base update, use the exact revisions above and apply the current patches to clean trees. For a new upstream base, review upstream changes, update both `pins.env` and manifest revision fields coherently, and ensure the plugin's declared sidecar revision still agrees. Remove local copies of changes that are now upstream rather than applying the same feature twice.
2. **Edit source and tests in the dependency trees.** Review `git status`. Use `git add -N -- <specific-new-source-files>` for intended new files so a normal diff includes them. Do not include target directories, model exports, corpora, local Cargo path configuration or unrelated generated files.
3. **Keep the override lockfile intentional.** If the sidecar path-source entry needs regeneration, run Cargo with the same explicit local override and constrain an offline update to `-p otzaria-semantic-search`. Review the lockfile diff; the current patch removes only that package's git `source` line. Any unrelated dependency/version change needs its own justification. Do not drop `--locked` from bootstrap to hide a lock mismatch.
4. **Run the focused and production-feature checks.** Preserve exact runtime scan/order, serialized-byte/G8, source-independent validation, source-cache corruption and one-text INT8 tests. Use `git diff --check` in each source checkout. Record the toolchain, tests and remaining hardware qualification.
5. **Generate both patches against their declared bases**, not against a prior local patch commit. In the following block, `SIDECAR_TREE` and `PLUGIN_TREE` are those reviewed checkouts and `REPO_ROOT` is the SeforimLibrary checkout:

```bash
. "$REPO_ROOT/.github/scripts/vectors/pins.env"
git -C "$SIDECAR_TREE" diff --binary "$SIDECAR_REV" -- \
  > "$REPO_ROOT/.github/scripts/vectors/patches/sidecar.patch"
git -C "$PLUGIN_TREE" diff --binary "$PLUGIN_REV" -- \
  > "$REPO_ROOT/.github/scripts/vectors/patches/plugin.patch"
```

6. **Update digests deterministically**, preserving repository/revision values already reviewed in the manifest. From the repository root:

```bash
python3 - <<'PY'
import hashlib
import json
from pathlib import Path
path = Path('.github/scripts/vectors/patches/manifest.json')
value = json.loads(path.read_text())
for entry in value['dependencies'].values():
    patch = path.parent / entry['patch']
    entry['sha256'] = hashlib.sha256(patch.read_bytes()).hexdigest()
path.write_text(json.dumps(value, indent=2, sort_keys=True) + '\n')
PY
python3 .github/scripts/vectors/dependency_patches.py identity
```

7. **Test the actual artifacts from fresh checkouts again.** Run `ci_dependencies.sh` with a new empty directory, not the edited development trees. This catches omitted new files, wrong bases, patch context/whitespace errors and an accidental dependency on uncommitted path configuration. Run the repository's strict vector Python tests and workflow/driver integration tests as well.
8. **Review and commit atomically in the SeforimLibrary PR.** Include the paired patches, manifest, any coordinated pins/driver changes, tests and relevant documentation. The patchset digest changes when the manifest changes; bootstrap and cache identities then change together. Keep performance acceptance explicitly open where only fixture/synthetic evidence exists.

When upstream accepts these changes, prefer replacing local deltas with reviewed upstream revisions in a coordinated follow-up. Re-run the same exactness and workflow tests before removing patch hunks. Attribution to PR #36 remains part of the implementation history even when that code no longer appears in a local patch.

## Failure and rollback rules

| Observation | Action |
| --- | --- |
| Patch digest mismatch | Restore/review the committed patch and manifest pair. Do not bless unexpected bytes by blindly regenerating a digest. |
| Wrong or dirty dependency checkout | Preserve it for inspection and use a fresh pinned checkout. Application never resets user work. |
| Patch fails strict context/whitespace check | Rebase/review in development, regenerate against the declared base and rerun clean-checkout CI. |
| Plugin tries to resolve the unpatched git sidecar or changes the lockfile | Restore the explicit override and reviewed path-source lock entry; keep `--locked`. |
| Missing/stale binary patch marker | Rerun the corresponding reviewed bootstrap. Do not write a matching marker around an unknown binary. |
| Interrupted exporter/validator replacement | Both markers remain invalid; bootstrap rebuilds/reinstalls the pair before it can be reused. |
| Revert to an earlier patchset | Preserve state/work/backups, use that code's pins/manifest, and bootstrap under the state lease. Allow context/cache invalidation; do not relabel old artifacts as newly qualified. |

Published vector assets remain immutable across rollback. Internal chunked ledger backup support is new to this change, so retain the restore helper or an already verified compatible local ledger when falling back to an older driver that only reads legacy tar backups. Preserve every backup release named by a live manifest's `retention_dependencies`. The safe full-base v1 publication policy remains in force; this dependency packaging does not implement a client/catalog protocol migration.
