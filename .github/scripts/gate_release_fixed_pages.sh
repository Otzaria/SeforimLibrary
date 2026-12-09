#!/usr/bin/env bash
# Fail the release when a fixed-page edition that the previous release served as
# ready is no longer ready in build/seforim.db. Run on the release payload
# checkout (fetch-depth: 0), after sync_release_fixed_pages.sh.
#
#   gate_release_fixed_pages.sh <previous-release-tag>
#
# FIXED_PAGE_ALLOW_REGRESSION: comma-separated edition IDs that may stop being ready.
# PREFETCH_DIR: the anchor prefetch directory (default: prefetch); used when verified.
set -euo pipefail
db=build/seforim.db
report=build/fixed-page-gate.json
previous_tag=${1-}
allow=${FIXED_PAGE_ALLOW_REGRESSION-}
prefetch=${PREFETCH_DIR:-prefetch}
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
gate="$here/../../tool/fixed_page_gate.py"
rm -f -- "$report"
[[ -f "$gate" ]] || { echo "::error::fixed-page readiness gate $gate is missing"; exit 1; }

if [[ -z "$previous_tag" ]]; then
  [[ -z "$allow" ]] || echo "::notice::first release: fixed_page_allow_regression has nothing to allow"
  echo "fixed-page readiness: first release, no previous editions"
  exit 0
fi

# A release tag targets the payload commit it was built from, and the importer
# removes every edition its registry does not list. A previous registry without
# editions therefore proves the previous database served none.
commit=$(git rev-parse --verify "refs/tags/$previous_tag^{commit}")
registered=0
if [[ -n "$(git ls-tree "$commit" -- fixed-pages/editions.json)" ]]; then
  registered=$(git show "$commit:fixed-pages/editions.json" \
    | python3 -c 'import json, sys; print(len(json.load(sys.stdin)["editions"]))')
fi
if [[ "$registered" == 0 ]]; then
  [[ -z "$allow" ]] || echo "::notice::$previous_tag registered no editions: fixed_page_allow_regression has nothing to allow"
  echo "fixed-page readiness: $previous_tag registered no editions"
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

gh api "repos/$GITHUB_REPOSITORY/releases/tags/$previous_tag" > "$work/release.json"
IFS=$'\t' read -r name size digest manifest < <(jq -er "$FULL_DB_ASSET_JQ"' | select(. != null)
  | [.name, ((.size // "none") | tostring), (.digest // "none"), (.manifest // "none")] | @tsv' "$work/release.json") || {
  echo "::error::$previous_tag publishes no full database"; exit 1; }
if [[ "$manifest" != none ]]; then
  IFS=$'\t' read -r size digest < <(split_full_db_meta "$previous_tag" "$name" "$GITHUB_REPOSITORY")
fi
[[ "$size" =~ ^[1-9][0-9]*$ && "$digest" =~ ^sha256:[0-9a-f]{64}$ ]] || {
  echo "::error::$previous_tag/$name has no published size and SHA-256"; exit 1; }

cached="$prefetch/$previous_tag/seforim.db.zst"
if [[ -f "$prefetch/$previous_tag/.done" && "$(head -n1 "$prefetch/$previous_tag/.done")" == ok
      && -f "$cached" && "$(size_of "$cached")" == "$size" && "$(sha256_of "$cached")" == "$digest" ]]; then
  archive=$cached
  echo "fixed-page readiness: verified prefetch of $previous_tag"
else
  echo "fixed-page readiness: fetching $previous_tag/$name"
  download_full_db_by_name "$previous_tag" "$name" "$work" "$GITHUB_REPOSITORY"
  archive="$work/$name"
  [[ "$(size_of "$archive")" == "$size" && "$(sha256_of "$archive")" == "$digest" ]] || {
    echo "::error::$previous_tag/$name does not match its published size and SHA-256"; exit 1; }
fi
unzstd -q -c "$archive" > "$work/previous.db"
[[ "$archive" == "$cached" ]] || rm -f -- "$archive"

python3 "$gate" --previous-db "$work/previous.db" --db "$db" \
  --allow-regression "$allow" --report "$report"
