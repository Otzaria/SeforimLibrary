#!/usr/bin/env bash
# Optional producer acceleration. Both paths fall back to the verified release
# archive; an index runner without vector binaries never needs a new toolchain.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
action=$1; work=$2; tag=$3
state=${VECTORS_STATE:-$HOME/otzaria-vectors}
catalog=otzaria-library-index.source-catalog.json
metadata=$work/vector-catalog-metadata.json
case "$action" in
  catalog)
    echo '{}' > "$metadata"
    if [ ! -x "$state/bin/export_semantic_plan" ] \
      || ! python3 "$HERE/dependency_patches.py" check-installed --state "$state" >/dev/null 2>&1; then
      echo "vector catalog: matching producer is unavailable; vector job will derive its catalog"
      exit 0
    fi
    exec 9>"$state/.lock"
    if ! flock -n 9; then
      echo "vector catalog: state is busy; vector job will derive its catalog"
      exit 0
    fi
    # Bootstrap may have replaced the producer between the optimistic check and
    # acquiring its state lease. Authenticate it again under that same lease.
    if ! python3 "$HERE/dependency_patches.py" check-installed --state "$state" >/dev/null 2>&1; then
      echo "vector catalog: producer changed before the state lease; use vector-job fallback"
      exit 0
    fi
    if ! "$state/bin/export_semantic_plan" --index "$work/index" --seforim-db "$work/books/seforim.db" \
        --source-cache "$state/source-cache" --source-catalog-out "$work/parts/$catalog" \
        --metrics "$work/vector-catalog-metrics.json" > "$work/vector-catalog-result.json"; then
      rm -f "$work/parts/$catalog"
      echo "::warning::optional vector source catalog failed; release inputs remain available for fallback"
      exit 0
    fi
    digest=$(sha256sum < "$work/parts/$catalog" | cut -d' ' -f1)
    [ "$digest" = "$(jq -r .catalogSha256 "$work/vector-catalog-result.json")" ] || { echo "::error::catalog producer digest mismatch"; exit 1; }
    patchset=$(python3 "$HERE/dependency_patches.py" identity)
    jq -n --arg name "$catalog" --arg sha "$digest" --arg patchset "$patchset" \
      '{sourceCatalogAsset:$name,sourceCatalogSha256:$sha,sourceCatalogPatchset:$patchset}' > "$metadata"
    ;;
  publish)
    # input_handoff owns its own read/write/GC lock. A cross-filesystem copy is
    # budgeted as real bytes; reflinks are only an optional copy optimization.
    if ! python3 "$HERE/input_handoff.py" publish --cache "$state/input-cache" --tag "$tag" \
      --index "$work/index" --db "$work/books/seforim.db" --provenance "$work/parts/otzaria-library-index.provenance.json" \
      --max-gib "${VECTORS_INPUT_CACHE_GIB:-20}" --keep "${VECTORS_INPUT_CACHE_KEEP:-2}"; then
      echo "::warning::local vector input handoff unavailable; vector job will use verified release downloads"
    fi
    ;;
  *) echo "usage: index_handoff.sh catalog|publish WORK TAG" >&2; exit 64 ;;
esac
