#!/usr/bin/env bash
# Prepare the build machine for build_library_vectors.sh, once and idempotently.
#
#   bootstrap_runner.sh [--state DIR] [--seed-model-dir DIR]
#
# Into the persistent state directory (default /home/runner/otzaria-vectors, on ext4):
#   bin/otzaria-semantic-search (+ .rev, .build)   the sidecar CLI at SIDECAR_REV, a release build
#                                          with onnx-backend, so its embed-shard embeds on the CPU
#                                          (ONNX Runtime is the venv's libonnxruntime, loaded at run time)
#   bin/build-plan, key-delta (+ .rev, .build)   the workspace's key file tools at SIDECAR_REV
#   bin/bundled-families                   the engine's families the released application installs
#                                          from the segment, one family_id a line, at SIDECAR_REV
#   bin/export_semantic_plan (+ .rev, .build)   the plugin's planner at PLUGIN_REV
#   bin/validate_semantic_vectors (+ .rev, .build)   the plugin's validator at PLUGIN_REV, with
#                                          --features semantic: G6 runs the int8 query model
#   bin/families/<name>/{model,chunking}.json   each family's identity and recipe at SIDECAR_REV
#   bin/ivf/                               the sidecar's IVF tools (build_ivf.py, retrain_ivf.py) at SIDECAR_REV
#   venv/                                  the worker's Python: PyTorch ROCm, ONNX Runtime, tokenizers
#   model-cache/<checksum>/                seeded from --seed-model-dir (checksum-verified), or
#                                          fetched by the worker on its first run
#   warehouse/                             its package's warehouse is created by the first
#                                          build, which plans and embeds every text
# Sources are ephemeral; the bounded compiler cache is retained between pins.
#
# Prerequisites, which this script does not install: cargo, from rustup installed for the user
# that runs it (curl --proto '=https' -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal),
# python3 with venv, and network access to GitHub, crates.io and PyPI. pip is handed the system
# CA bundle (PIP_CERT, unless set): behind TLS inspection, as NetFree is on the build machine,
# its root is in the system bundle and not in pip's own.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=pins.env
. "$HERE/pins.env"
FAMILY_CONFIGS=${OTZARIA_RELEASED_FAMILY_CONFIGS:-$FAMILY_CONFIGS}
STATE=/home/runner/otzaria-vectors
SEED=""
while [ $# -gt 0 ]; do
  case "$1" in
    --state) STATE=$2; shift 2 ;;
    --seed-model-dir) SEED=$2; shift 2 ;;
    *) echo "usage: bootstrap_runner.sh [--state DIR] [--seed-model-dir DIR]" >&2; exit 64 ;;
  esac
done
SYSTEM_CA=${SYSTEM_CA:-/etc/ssl/certs/ca-certificates.crt}
if [ -f "$SYSTEM_CA" ]; then export PIP_CERT=${PIP_CERT:-$SYSTEM_CA}; fi
mkdir -p "$STATE/bin" "$STATE/model-cache" "$STATE/warehouse"
exec 9>"$STATE/.lock"; flock -n 9 || { echo "another build or bootstrap holds $STATE/.lock" >&2; exit 75; }

# One reviewed patchset extends both pinned dependencies. Its digest is part of
# every binary receipt and the planner's implementation/cache identity.
PATCHSET=$(python3 "$HERE/dependency_patches.py" identity)
export OTZARIA_VECTOR_BUILD_ID=$PATCHSET
export CARGO_BUILD_JOBS=${VECTORS_BUILD_JOBS:-2}
rm -rf "$STATE/build"
trap 'rm -rf "$STATE/build"' EXIT
mkdir -p "$STATE/build" "$STATE/compiler-cache"

prepare_source() {  # <dependency name> <repository> <revision>
  local name=$1 repo=$2 rev=$3 dest=$STATE/build/$1
  [ ! -d "$dest" ] || return 0
  git clone -q --filter=blob:none "https://github.com/$repo.git" "$dest"
  git -C "$dest" checkout -q "$rev"
  python3 "$HERE/dependency_patches.py" apply --name "$name" --source "$dest"
}

build_bin() {  # <primary name> <repo> <rev> <package dir> [cargo args with one or more --bin]
  local name=$1 repo=$2 rev=$3 sub=$4; shift 4
  local build="$*" binary ready=1 i
  local arguments=("$@") binaries=()
  for ((i=0; i<${#arguments[@]}; i++)); do
    if [ "${arguments[i]}" = --bin ]; then
      ((i+1 < ${#arguments[@]})) || { echo "--bin needs a name" >&2; exit 64; }
      binaries+=("${arguments[i+1]}")
    fi
  done
  [ "${binaries[0]:-}" = "$name" ] || { echo "primary binary must be the first --bin" >&2; exit 64; }
  for binary in "${binaries[@]}"; do
    if [ ! -x "$STATE/bin/$binary" ] || [ "$(cat "$STATE/bin/$binary.rev" 2>/dev/null)" != "$rev" ] \
       || [ "$(cat "$STATE/bin/$binary.build" 2>/dev/null)" != "$build" ] \
       || [ "$(cat "$STATE/bin/$binary.patches" 2>/dev/null)" != "$PATCHSET" ]; then
      ready=0
    fi
  done
  if [ "$ready" -eq 1 ]; then
    echo "${binaries[*]} at $rev ($build): present"; return
  fi
  command -v cargo >/dev/null || {
    echo "cargo is needed to build $name: install rustup for this user first" \
         "(curl --proto '=https' -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal), then run this again" >&2
    exit 69
  }
  local dependency=sidecar config=()
  prepare_source sidecar "$SIDECAR_REPO" "$SIDECAR_REV"
  if [ "$repo" = "$PLUGIN_REPO" ]; then
    dependency=plugin
    prepare_source plugin "$PLUGIN_REPO" "$PLUGIN_REV"
    # A Cargo config path override uses the exact same patched sidecar, with a
    # reviewed path-source Cargo.lock. Never resolve a moving upstream branch.
    local cargo_path
    cargo_path=$(python3 -c 'import json,sys; print(json.dumps(sys.argv[1]))' "$STATE/build/sidecar/$SIDECAR_CRATE")
    config=(--config "patch.\"$SIDECAR_PLUGIN_SOURCE\".otzaria-semantic-search.path=$cargo_path")
  fi
  (cd "$STATE/build/$dependency/$sub" && CARGO_TARGET_DIR="$STATE/compiler-cache" cargo build --release --locked "${config[@]}" "$@")
  # Stage every executable before replacing any. Invalidate the group's commit
  # markers before renaming; a crash cannot leave a warm, partially installed pair.
  for binary in "${binaries[@]}"; do
    install -m 0755 "$STATE/compiler-cache/release/$binary" "$STATE/bin/$binary.next"
  done
  for binary in "${binaries[@]}"; do rm -f "$STATE/bin/$binary.patches"; done
  for binary in "${binaries[@]}"; do mv "$STATE/bin/$binary.next" "$STATE/bin/$binary"; done
  if [ "$name" = otzaria-semantic-search ]; then
    rm -rf "$STATE/bin/families" "$STATE/bin/family-model.json" "$STATE/bin/chunking.json"
    for family in $FAMILY_CONFIGS ${OPT_IN_FAMILY_CONFIGS:-} ${CATALOG_FAMILY_CONFIGS:-}; do
      config=${family%%:*}
      mkdir -p "$STATE/bin/families/${config##*/}"
      local source="$STATE/build/sidecar/$SIDECAR_CRATE/$config"
      [ ! -d "$HERE/$config" ] || source="$HERE/$config"
      cp "$source/model.json" "$source/chunking.json" "$STATE/bin/families/${config##*/}/"
    done
    rm -rf "$STATE/bin/ivf"
    cp -r "$STATE/build/sidecar/$SIDECAR_CRATE/tools/ivf" "$STATE/bin/ivf"
    sed -n '/^const BUNDLED_FAMILIES/,/];/p' "$STATE/build/sidecar/crates/api/src/catalog.rs" \
      | grep -o '"[^"]*"' | tr -d '"' > "$STATE/bin/bundled-families"
    [ -s "$STATE/bin/bundled-families" ] || { echo "no BUNDLED_FAMILIES in the engine's catalog.rs" >&2; exit 1; }
  fi
  for binary in "${binaries[@]}"; do
    printf '%s\n' "$rev" > "$STATE/bin/$binary.rev.next"
    printf '%s\n' "$build" > "$STATE/bin/$binary.build.next"
    printf '%s\n' "$PATCHSET" > "$STATE/bin/$binary.patches.next"
    mv "$STATE/bin/$binary.rev.next" "$STATE/bin/$binary.rev"
    mv "$STATE/bin/$binary.build.next" "$STATE/bin/$binary.build"
    mv "$STATE/bin/$binary.patches.next" "$STATE/bin/$binary.patches"
  done
  echo "${binaries[*]} at $rev: built"
}

build_bin otzaria-semantic-search "$SIDECAR_REPO" "$SIDECAR_REV" . -p otzaria-semantic-search --features onnx-backend --bin otzaria-semantic-search
build_bin build-plan "$SIDECAR_REPO" "$SIDECAR_REV" . -p build-plan -p key-delta --bin build-plan --bin key-delta
if [ "${OTZARIA_INDEX_ENGINE:-old}" = new ]; then
  echo "export_semantic_plan, validate_semantic_vectors: not needed for an index of the new engine"
elif [ -n "$PLUGIN_REV" ]; then
  build_bin export_semantic_plan "$PLUGIN_REPO" "$PLUGIN_REV" rust --features semantic \
    --bin export_semantic_plan --bin validate_semantic_vectors
else
  echo "export_semantic_plan, validate_semantic_vectors: PLUGIN_REV is not pinned — the build can neither plan nor validate"
fi
rm -rf "$STATE/build"
# Bound retained compiler output. The active build is finished and installed;
# clearing an oversized cache cannot affect running or installed executables.
cache_limit=${VECTORS_COMPILER_CACHE_GIB:-8}
[[ "$cache_limit" =~ ^[0-9]+$ ]] || { echo "VECTORS_COMPILER_CACHE_GIB must be an integer" >&2; exit 64; }
if [ "$(du -sk "$STATE/compiler-cache" | cut -f1)" -gt "$((cache_limit * 1024 * 1024))" ]; then
  rm -rf "$STATE/compiler-cache"
fi
for family in $FAMILY_CONFIGS ${OPT_IN_FAMILY_CONFIGS:-} ${CATALOG_FAMILY_CONFIGS:-}; do
  config=${family%%:*}
  [ -f "$STATE/bin/families/${config##*/}/chunking.json" ] \
    || { echo "bin/families/${config##*/}/chunking.json missing: rebuild the sidecar CLI (remove bin/otzaria-semantic-search.rev)" >&2; exit 1; }
done

if [ ! -x "$STATE/venv/bin/python" ]; then
  python3 -m venv "$STATE/venv"
fi
# Check exact pins, interpreter ABI and installed wheel metadata offline. An
# unreceipted but matching environment is adopted only after executable smoke,
# without querying pip. These hashes are not a full wheel-payload byte audit.
RUNTIME_RECEIPT=$STATE/venv/runtime-receipt.json
runtime_status=0
runtime_repaired=0
# shellcheck disable=SC2086
"$STATE/venv/bin/python" "$HERE/runtime_ready.py" check --receipt "$RUNTIME_RECEIPT" "$TORCH_PIN" $PY_PINS || runtime_status=$?
repair_runtime() {
  local reinstall=()
  [ "${1:-}" != force ] || reinstall=(--force-reinstall)
  # shellcheck disable=SC2086
  "$STATE/venv/bin/python" -m pip install -q "${reinstall[@]}" --find-links "$ROCM_WHEELS" "$TORCH_PIN" $PY_PINS
  runtime_repaired=1
}
case "$runtime_status" in
  0|4) ;;  # matching receipt, or legacy adoption after smoke
  3) repair_runtime ;;
  6) repair_runtime force ;;
  *) echo "runtime readiness check failed (status $runtime_status)" >&2; exit "$runtime_status" ;;
esac
# Full smoke is also mandatory on a warm match: metadata cannot establish that
# a binary extension still exists or can load its shared libraries.
# shellcheck disable=SC2086
if ! HSA_ENABLE_DXG_DETECTION=1 "$STATE/venv/bin/python" "$HERE/runtime_ready.py" smoke --receipt "$RUNTIME_RECEIPT" "$TORCH_PIN" $PY_PINS; then
  if [ "$runtime_repaired" -eq 1 ]; then
    echo "pinned runtime still fails import smoke after repair; inspect the binary wheel/shared-library error above" >&2
    exit 1
  fi
  echo "runtime import smoke failed; attempting one pinned binary-wheel reinstall" >&2
  repair_runtime force
  # shellcheck disable=SC2086
  HSA_ENABLE_DXG_DETECTION=1 "$STATE/venv/bin/python" "$HERE/runtime_ready.py" smoke --receipt "$RUNTIME_RECEIPT" "$TORCH_PIN" $PY_PINS
fi

# FAISS for the IVF tools, beside the pins above, which stay as they are
if ! "$STATE/venv/bin/python" -c 'import sys, faiss; sys.exit(faiss.__version__ != sys.argv[1])' "${IVF_FAISS_PIN#*==}" 2>/dev/null; then
  # shellcheck disable=SC2086
  "$STATE/venv/bin/python" -m pip install -q --find-links "$ROCM_WHEELS" "$IVF_FAISS_PIN" "$TORCH_PIN" $PY_PINS
fi

if [ -n "$SEED" ]; then
  dest="$STATE/model-cache/$PASSAGE_PACKAGE_CHECKSUM"
  mkdir -p "$dest"
  cp -f "$SEED/$MODEL_GRAPH" "$SEED/tokenizer.json" "$dest/"
  got=$("$STATE/venv/bin/python" -c 'import sys; sys.path.insert(0, sys.argv[1]); import model_package as m; print(m.package_checksum(sys.argv[2], sys.argv[3]))' \
    "$HERE" "$dest" "$MODEL_GRAPH")   # paths as arguments, never as Python source
  [ "$got" = "$PASSAGE_PACKAGE_CHECKSUM" ] || { rm -rf "$dest"; echo "the seed package hashes to $got, not $PASSAGE_PACKAGE_CHECKSUM" >&2; exit 1; }
  echo "model cache seeded: $PASSAGE_PACKAGE_CHECKSUM"
fi
echo "bootstrap: done ($STATE)"
