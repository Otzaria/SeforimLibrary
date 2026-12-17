#!/usr/bin/env bash
# Run on the release payload checkout, after the last writer of layout inputs.
# FIXED_PAGE_ARTIFACT_DIR, when set, is the checkout of a pinned artifact repository.
# Editions whose registry entry pins a releaseAsset are fetched by the payload's
# tool/fixed_page_release_assets.py and verified against their pins first.
set -euo pipefail
db=build/seforim.db
report=build/fixed-page-build-plan.json
seed_tag=${1-}
artifact_dir=${FIXED_PAGE_ARTIFACT_DIR-}
# A report left by an earlier attempt must never stand in for this one.
rm -f -- "$report"

if [[ ! -f tool/fixed_pages.py ]]; then
  if [[ -n "$artifact_dir" ]]; then
    echo "::error::FIXED_PAGE_ARTIFACT_DIR is set, but this payload has no fixed-page importer"
    exit 1
  fi
  python3 - "$db" <<'PY'
from pathlib import Path
import sqlite3
import sys

uri = Path(sys.argv[1]).resolve().as_uri() + "?mode=ro"
with sqlite3.connect(uri, uri=True) as db:
    row = db.execute("SELECT value FROM schema_meta WHERE key='db_schema_version'").fetchone()
    if row is None or not 1 <= int(row[0]) < 8:
        sys.exit("Schema 8 and later require a fixed-page importer")
PY
  exit 0
fi

work=$(mktemp -d "${RUNNER_TEMP:-/tmp}/fixed-pages.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
args=(--db "$db" --report "$report")
if [[ -n "$artifact_dir" ]]; then
  [[ -d "$artifact_dir" ]] || { echo "::error::FIXED_PAGE_ARTIFACT_DIR $artifact_dir is not a directory"; exit 1; }
  args+=(--artifact-dir "$artifact_dir")
fi
if [[ -n "$seed_tag" ]]; then
  # checkout uses fetch-depth: 0. A missing tag is an error; only a missing
  # registry on a known release commit signifies a pre-feature release.
  commit=$(git rev-parse --verify "refs/tags/$seed_tag^{commit}")
  entry=$(git ls-tree "$commit" -- fixed-pages/editions.json)
  if [[ -n "$entry" ]]; then
    git show "$commit:fixed-pages/editions.json" > "$work/previous.json"
    args+=(--previous-registry "$work/previous.json")
  fi
fi

# No compressed input is read when the registry is empty. Keep the persistent
# runner's system Python untouched when a decoder is needed for a real edition.
count=$(python3 -c 'import json; from pathlib import Path; print(len(json.loads(Path("fixed-pages/editions.json").read_text(encoding="utf-8"))["editions"]))')
if [[ "$count" != 0 ]] && ! python3 -c 'import zstandard; assert zstandard.__version__ == "0.25.0"' 2>/dev/null; then
  python3 -m pip install --disable-pip-version-check --no-deps --target "$work/python" zstandard==0.25.0
  export PYTHONPATH="$work/python${PYTHONPATH:+:$PYTHONPATH}"
fi
# Pinned release assets: a missing or altered asset fails the step; an asset built
# for other inputs is not fetched, and the importer reports that edition as needsBuild.
pins=$(python3 -c 'import json; from pathlib import Path; print(sum("releaseAsset" in e for e in json.loads(Path("fixed-pages/editions.json").read_text(encoding="utf-8"))["editions"]))')
if [[ "$pins" != 0 ]]; then
  if [[ ! -f tool/fixed_page_release_assets.py ]]; then
    echo "::error::fixed-pages/editions.json pins release assets, but this payload has no release asset fetcher"
    exit 1
  fi
  fetch=(fetch --registry fixed-pages/editions.json --db "$db" --output "$work/release-assets")
  if [[ -n "$artifact_dir" ]]; then fetch+=(--artifact-dir "$artifact_dir"); fi
  status=0
  python3 tool/fixed_page_release_assets.py "${fetch[@]}" || status=$?
  if [[ "$status" != 0 ]]; then
    echo "::error::pinned fixed-page release assets could not be fetched and verified (exit $status)"
    exit "$status"
  fi
  args+=(--release-dir "$work/release-assets")
fi
# Explicit status check: an importer failure always fails the release step,
# whatever the caller's errexit context, and never leaves a report behind.
status=0
python3 tool/fixed_pages.py "${args[@]}" || status=$?
if [[ "$status" != 0 ]]; then
  rm -f -- "$report"
  echo "::error::fixed-page import failed (exit $status)"
  exit "$status"
fi
python3 -c 'import json, sys; assert isinstance(json.load(open(sys.argv[1], encoding="utf-8")), list)' "$report"
cat "$report"
