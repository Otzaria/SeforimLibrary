#!/usr/bin/env bash
# Reproduce the reviewed dependency build from clean upstream checkouts. No
# production model, warehouse, credentials or self-hosted runner is required.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=pins.env
. "$HERE/pins.env"
work=${1:-${RUNNER_TEMP:?RUNNER_TEMP or an explicit scratch directory is required}/vector-dependencies}
mkdir -p "$work"
work=$(realpath "$work")
export OTZARIA_VECTOR_BUILD_ID
OTZARIA_VECTOR_BUILD_ID=$(python3 "$HERE/dependency_patches.py" identity)
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$work/target}
export CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-2}
export CARGO_INCREMENTAL=0

for dependency in sidecar plugin; do
  if [ "$dependency" = sidecar ]; then repo=$SIDECAR_REPO; revision=$SIDECAR_REV
  else repo=$PLUGIN_REPO; revision=$PLUGIN_REV; fi
  [ ! -e "$work/$dependency" ] || { echo "refusing to replace existing dependency checkout: $work/$dependency" >&2; exit 1; }
  git clone -q --filter=blob:none --no-checkout "https://github.com/$repo.git" "$work/$dependency"
  git -C "$work/$dependency" checkout -q "$revision"
  python3 "$HERE/dependency_patches.py" apply --name "$dependency" --source "$work/$dependency"
done

cargo test --manifest-path "$work/sidecar/Cargo.toml" -p otzaria-semantic-search --locked --features mock-embedding
cargo check --manifest-path "$work/sidecar/Cargo.toml" -p otzaria-semantic-search --locked --features onnx-backend --bin otzaria-semantic-search
cargo check --manifest-path "$work/sidecar/Cargo.toml" --locked -p build-plan -p key-delta -p release-index \
  --bin build-plan --bin key-delta --bin release-index

sidecar_path=$(python3 -c 'import json,sys; print(json.dumps(sys.argv[1]))' "$work/sidecar/$SIDECAR_CRATE")
config=(--config "patch.\"$SIDECAR_PLUGIN_SOURCE\".otzaria-semantic-search.path=$sidecar_path")
cd "$work/plugin/rust"
cargo test --locked "${config[@]}" --no-default-features --features sqlite-bundled,semantic-mock \
  --bin export_semantic_plan --bin validate_semantic_vectors \
  --test export_semantic_plan --test validate_semantic_vectors
cargo test --locked "${config[@]}" --no-default-features --features sqlite-bundled,semantic-mock --lib semantic_plan
cargo check --locked "${config[@]}" --features semantic --bin export_semantic_plan --bin validate_semantic_vectors
