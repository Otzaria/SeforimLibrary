#!/usr/bin/env bash
# Fail the release when a fixed-page edition that an earlier release served as
# ready is no longer ready in build/seforim.db. Run on the release payload
# checkout (fetch-depth: 0), after sync_release_fixed_pages.sh.
#
#   gate_release_fixed_pages.sh <previous-release-tag> [<latest-stable-release-tag>]
#
# Both releases are compared; a regression against either one fails.
# HAS_PREV: the prior-release discovery result, true or false.
# FIXED_PAGE_ALLOW_REGRESSION: comma-separated edition IDs that may stop being ready.
# PREFETCH_DIR: the anchor prefetch directory (default: prefetch); used when verified.
set -euo pipefail
db=build/seforim.db
report=build/fixed-page-gate.json
previous_tag=${1-}
stable_tag=${2-}
allow=${FIXED_PAGE_ALLOW_REGRESSION-}
prefetch=${PREFETCH_DIR:-prefetch}
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
gate="$here/../../tool/fixed_page_gate.py"
rm -f -- "$report"
[[ -f "$gate" ]] || { echo "::error::fixed-page readiness gate $gate is missing"; exit 1; }

case "${HAS_PREV-}" in
  true)
    [[ -n "$previous_tag" ]] || { echo "::error::a prior release exists but no previous release tag was given"; exit 1; }
    ;;
  false)
    [[ -z "$previous_tag$stable_tag" ]] || { echo "::error::no prior release was discovered, yet a previous release tag was given"; exit 1; }
    [[ -z "$allow" ]] || echo "::notice::first release: fixed_page_allow_regression has nothing to allow"
    echo "fixed-page readiness: first release, no previous editions"
    exit 0
    ;;
  *)
    echo "::error::missing prior-release discovery result (HAS_PREV)"; exit 1
    ;;
esac

# A release tag targets the payload commit it was built from, and the importer
# removes every edition its registry does not list. A previous registry without
# editions therefore proves that release's database served none.
registered_editions() {  # <tag> -> number of editions in that release's registry
  local commit
  commit=$(git rev-parse --verify "refs/tags/$1^{commit}")
  if [[ -z "$(git ls-tree "$commit" -- fixed-pages/editions.json)" ]]; then
    echo 0
    return
  fi
  git show "$commit:fixed-pages/editions.json" \
    | python3 -c 'import json, sys; print(len(json.load(sys.stdin)["editions"]))'
}
tags=()
candidates=("$previous_tag")
[[ -z "$stable_tag" || "$stable_tag" == "$previous_tag" ]] || candidates+=("$stable_tag")
for tag in "${candidates[@]}"; do
  count=$(registered_editions "$tag")
  if [[ "$count" == 0 ]]; then
    echo "fixed-page readiness: $tag registered no editions"
  else
    tags+=("$tag")
  fi
done
if [[ ${#tags[@]} == 0 ]]; then
  [[ -z "$allow" ]] || echo "::notice::no earlier release registered editions: fixed_page_allow_regression has nothing to allow"
  exit 0
fi

: "${GITHUB_REPOSITORY:?GITHUB_REPOSITORY is required to read the previous release}"
# shellcheck source=SCRIPTDIR/db_asset_names.sh
source "$here/db_asset_names.sh"
work=$(mktemp -d "${RUNNER_TEMP:-/tmp}/fixed-page-gate.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
sha256_of() {
  python3 - "$1" <<'PY'
import hashlib
import sys

digest = hashlib.sha256()
with open(sys.argv[1], "rb") as stream:
    for block in iter(lambda: stream.read(1 << 20), b""):
        digest.update(block)
print("sha256:" + digest.hexdigest())
PY
}
size_of() { wc -c < "$1" | tr -d ' '; }

fetch_release_db() {  # <tag> <dest.db>: the verified full database of that release
  local tag="$1" dest="$2" name size digest manifest cached archive
  gh api "repos/$GITHUB_REPOSITORY/releases/tags/$tag" > "$work/release.json"
  IFS=$'\t' read -r name size digest manifest < <(jq -er "$FULL_DB_ASSET_JQ"' | select(. != null)
    | [.name, ((.size // "none") | tostring), (.digest // "none"), (.manifest // "none")] | @tsv' "$work/release.json") || {
    echo "::error::$tag publishes no full database"; exit 1; }
  if [[ "$manifest" != none ]]; then
    IFS=$'\t' read -r size digest < <(split_full_db_meta "$tag" "$name" "$GITHUB_REPOSITORY")
  fi
  [[ "$size" =~ ^[1-9][0-9]*$ && "$digest" =~ ^sha256:[0-9a-f]{64}$ ]] || {
    echo "::error::$tag/$name has no published size and SHA-256"; exit 1; }
  cached="$prefetch/$tag/seforim.db.zst"
  if [[ -f "$prefetch/$tag/.done" && "$(head -n1 "$prefetch/$tag/.done")" == ok
        && -f "$cached" && "$(size_of "$cached")" == "$size" && "$(sha256_of "$cached")" == "$digest" ]]; then
    archive=$cached
    echo "fixed-page readiness: verified prefetch of $tag"
  else
    echo "fixed-page readiness: fetching $tag/$name"
    download_full_db_by_name "$tag" "$name" "$work" "$GITHUB_REPOSITORY"
    archive="$work/$name"
    [[ "$(size_of "$archive")" == "$size" && "$(sha256_of "$archive")" == "$digest" ]] || {
      echo "::error::$tag/$name does not match its published size and SHA-256"; exit 1; }
  fi
  unzstd -q -c "$archive" > "$dest"
  [[ "$archive" == "$cached" ]] || rm -f -- "$archive"
}

args=()
for tag in "${tags[@]}"; do
  fetch_release_db "$tag" "$work/$tag.db"
  args+=("--previous-db=$work/$tag.db")
done
python3 "$gate" "${args[@]}" --db "$db" --allow-regression="$allow" --report "$report"
