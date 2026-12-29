#!/usr/bin/env bash
# Reproduce the reviewed dependency build from a clean upstream checkout. No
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

[ ! -e "$work/sidecar" ] || { echo "refusing to replace existing dependency checkout: $work/sidecar" >&2; exit 1; }
git clone -q --filter=blob:none --no-checkout "https://github.com/$SIDECAR_REPO.git" "$work/sidecar"
git -C "$work/sidecar" checkout -q "$SIDECAR_REV"
python3 "$HERE/dependency_patches.py" apply --name sidecar --source "$work/sidecar"

cargo test --manifest-path "$work/sidecar/Cargo.toml" -p otzaria-semantic-search --locked --features mock-embedding
cargo check --manifest-path "$work/sidecar/Cargo.toml" -p otzaria-semantic-search --locked --features onnx-backend --bin otzaria-semantic-search
cargo check --manifest-path "$work/sidecar/Cargo.toml" --locked -p build-plan -p key-delta --bin build-plan --bin key-delta
