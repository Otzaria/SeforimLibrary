# Reviewed Rust dependency patch

Refs [SeforimLibrary #174](https://github.com/Otzaria/SeforimLibrary/issues/174). The patch keeps the changes to the pinned sidecar reviewable in this repository. It is an explicit source dependency of the vector build, not an unpublished moving branch or a runtime download of an arbitrary patch.

The upstream pin remains in [pins.env](../pins.env). [manifest.json](manifest.json) records the corresponding repository, full base revision, patch filename and SHA-256. The patchset identity is the SHA-256 of the manifest itself after every referenced patch digest has been verified. Do not copy a digest from this README: the committed manifest is the authority and changes when the reviewed patch content changes.

| Dependency | Exact upstream base | Patch |
| --- | --- | --- |
| [Otzaria/SeforimSemanticSearch](https://github.com/Otzaria/SeforimSemanticSearch) (the sidecar crate in `crates/engine`) | `25f4188ad1add2ed68f2e0ad13ed80a9310fc7df` | [sidecar.patch](sidecar.patch) |

## Scope and attribution

The pinned sidecar already includes upstream [PR #36, `scan_many`](https://github.com/Otzaria/otzaria-semantic-search/pull/36), merged as [`fff4b0ae7cf3e044a5d26312e89f36e09ed93cc0`](https://github.com/Otzaria/otzaria-semantic-search/commit/fff4b0ae7cf3e044a5d26312e89f36e09ed93cc0). The patch does not duplicate that implementation. Preserve upstream license/copyright notices when updating or upstreaming the patch.

Daas P256 uses the v41 `rot-head-source-norm-v1` encoder with its pinned full-width 256 i8 rotation. Assembly preserves the rotated norm via the existing scale. The identity preflight, release manifest, and G1/G5/G8 verification use the same policy. Other families retain their historical encoding.

The patch changes:

- `src/distribution/gates.rs`: exact reference `top_k_many`, bounded query tiles, retained worker scope, competitive heap cutoff and ordered parallel G5 checks.
- `src/semantic/oxv/writer.rs`, `src/distribution/assemble.rs`, `execution.rs`: bounded parallel rotation/encoding with serial output order and a canonical codec-to-release-identity helper.
- `src/distribution/alias.rs`: bounded decoded-source/neighbor reuse without changing alias decisions.
- `src/distribution/warehouse.rs`: shared snapshot lock and fully held reimport no-op; existing committed-data verification and crash repair remain required.
- `src/distribution/estimate.rs`, `src/main.rs`: plan-only conservative size/disk estimates and CLI reporting.
- `src/distribution/assemble.rs`: `release-files` lists a release with no IVF index by its segment, as the pipeline's own base releases are listed.
- Corresponding exactness, corruption, lock, byte-compatibility, estimate and CLI tests. The upstream scan benchmark remains available in `benches/vector_search.rs`.

Model weights, package checksums, text identities, query-model one-text semantics and public vector/warehouse formats are not replaced by this patch. The implementation and acceptance map is in [PERFORMANCE.md](../PERFORMANCE.md); its remaining runner/GPU/corpus qualifications are not implied complete by the existence of the patch file.

## How bootstrap applies and builds them

[dependency_patches.py](../dependency_patches.py) verifies the manifest format, adjacent patch paths and SHA-256 digests. Application requires a clean checkout whose `HEAD` is exactly the recorded revision. It runs `git apply --check --whitespace=error` before applying with the same whitespace policy. A dirty tree, wrong revision, changed patch bytes or already applied patch is refused; it does not reset the checkout, silently resolve conflicts or update upstream branches.

[bootstrap_runner.sh](../bootstrap_runner.sh) holds the persistent state lease, prepares fresh source trees under `STATE/build`, applies the patch, and builds:

```text
cargo build --release --locked -p otzaria-semantic-search --features onnx-backend --bin otzaria-semantic-search
cargo build --release --locked -p build-plan -p key-delta --bin build-plan --bin key-delta
```

Bootstrap sets `OTZARIA_VECTOR_BUILD_ID` to the verified patchset identity before compilation.

Each installed executable has `.rev`, `.build` and `.patches` receipts: upstream base revision, build argument/features, and patchset identity. `build-plan` and `key-delta` are built together and their patch markers are invalidated before replacing either executable; their markers are committed last. Interruption cannot make a partially replaced pair pass a warm check. The driver checks all three patch receipts before production use. Receipts identify selected build inputs; they are not a signature or a complete audit of every installed executable byte.

Sources are removed after bootstrap. The shared Cargo target is retained up to `VECTORS_COMPILER_CACHE_GIB` (default 8 GiB) and is cleared only after binaries are installed if it exceeds that limit. Cargo's own fingerprints govern reuse across toolchain/feature/source changes. CI selects Rust 1.92.0; production bootstrap uses the installed Cargo/Rust toolchain, so record its version in performance qualification rather than assuming a compiler upgrade occurred during a warm binary reuse.

## Reproduce from the repository

From the SeforimLibrary repository root, with Git, Python 3 and the tested Rust 1.92 toolchain available:

```bash
python3 .github/scripts/vectors/dependency_patches.py identity

CHECK_DIR=$(mktemp -d)
CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0 \
  bash .github/scripts/vectors/ci_dependencies.sh "$CHECK_DIR"
```

[ci_dependencies.sh](../ci_dependencies.sh) clones the exact upstream revision into the fresh directory, applies the verified patch, and executes:

1. `cargo test --locked --features mock-embedding`.
2. The production-feature `cargo check --locked --features onnx-backend --bin otzaria-semantic-search`.
3. `cargo check --locked` of `build-plan` and `key-delta`.

The script refuses to replace an existing checkout. It needs access to GitHub and Rust dependency sources; it does not require production credentials, a GPU, model packages, warehouse or full corpus. Some intentionally ignored Rust scale/benchmark tests require explicit selection. Python's strict numerical CI gate is separate in [vectors-performance-ci.yml](../../../workflows/vectors-performance-ci.yml).

To inspect patched source or run a focused test after that script, use the retained `CHECK_DIR/sidecar` tree. The sidecar scan benchmark is documented in PERFORMANCE.md; its results must be labeled with input size, compiler profile, cache state and hardware.

## Reproducible update procedure

Perform updates in an explicit development checkout, then regenerate and verify the committed patch. Do not patch installed runner binaries or edit their receipt files by hand.

1. **Choose and record the base.** For a same-base update, use the exact revision above and apply the current patch to a clean tree. For a new upstream base, review upstream changes, and update `pins.env` and the manifest's revision coherently. Remove local copies of changes that are now upstream rather than applying the same feature twice.
2. **Edit source and tests in that tree.** Review `git status`. Use `git add -N -- <specific-new-source-files>` for intended new files so a normal diff includes them. Do not include target directories, model exports, corpora, local Cargo path configuration or unrelated generated files.
3. **Run the focused and production-feature checks.** Preserve exact runtime scan/order and serialized-byte/G8 tests. Use `git diff --check` in the source checkout. Record the toolchain, tests and remaining hardware qualification.
4. **Generate the patch against its declared base**, not against a prior local patch commit. In the following block, `SIDECAR_TREE` is that reviewed checkout and `REPO_ROOT` is the SeforimLibrary checkout:

```bash
. "$REPO_ROOT/.github/scripts/vectors/pins.env"
git -C "$SIDECAR_TREE" diff --binary "$SIDECAR_REV" -- \
  > "$REPO_ROOT/.github/scripts/vectors/patches/sidecar.patch"
```

5. **Update the digest deterministically**, preserving repository/revision values already reviewed in the manifest. From the repository root:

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

6. **Test the actual patch from a fresh checkout again.** Run `ci_dependencies.sh` with a new empty directory, not the edited development tree. This catches omitted new files, a wrong base and patch context/whitespace errors. Run the repository's strict vector Python tests and workflow/driver integration tests as well.
7. **Review and commit atomically in the SeforimLibrary PR.** Include the patch, manifest, any coordinated pins/driver changes, tests and relevant documentation. The patchset digest changes when the manifest changes; bootstrap then rebuilds the binaries once. Keep performance acceptance explicitly open where only fixture/synthetic evidence exists.

When upstream accepts these changes, prefer replacing local deltas with reviewed upstream revisions in a coordinated follow-up. Re-run the same exactness and workflow tests before removing patch hunks. Attribution to PR #36 remains part of the implementation history even when that code no longer appears in a local patch.

## Failure and rollback rules

| Observation | Action |
| --- | --- |
| Patch digest mismatch | Restore/review the committed patch and manifest pair. Do not bless unexpected bytes by blindly regenerating a digest. |
| Wrong or dirty dependency checkout | Preserve it for inspection and use a fresh pinned checkout. Application never resets user work. |
| Patch fails strict context/whitespace check | Rebase/review in development, regenerate against the declared base and rerun clean-checkout CI. |
| Missing/stale binary patch marker | Rerun the corresponding reviewed bootstrap. Do not write a matching marker around an unknown binary. |
| Interrupted `build-plan`/`key-delta` replacement | Both markers remain invalid; bootstrap rebuilds/reinstalls the pair before it can be reused. |
| Revert to an earlier patchset | Preserve state/work/backups, use that code's pins/manifest, and bootstrap under the state lease. Allow context/cache invalidation; do not relabel old artifacts as newly qualified. |

Published vector assets remain immutable across rollback. The keyed layout's ledger is kept on the build machine alone; `ledger_backup.py` still verifies and restores the chunked backups published before. Preserve every backup release named by a live manifest's `retention_dependencies`. The safe full-base v1 publication policy remains in force.
