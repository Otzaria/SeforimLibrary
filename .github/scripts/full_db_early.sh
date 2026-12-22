#!/usr/bin/env bash
# Compress and stage the finished full DB in the background while the patch fan
# runs, then announce it to the early uploader (T29).
#
#   full_db_early.sh start  <full-db-asset> <workers>   (from the workflow)
#   full_db_early.sh finish [timeout-seconds]           waits; fails unless it is exact
#   full_db_early.sh settle [timeout-seconds]           waits for the cloud assembly to end
#   full_db_early.sh abort
#   full_db_early.sh run    <full-db-asset> <workers>   (internal)
#
# By "start" the DB is final: Phase-2, compress line text, VACUUM and QA have
# run, and no later step writes it. Its stat identity (dev, inode, size,
# mtime/ctime ns) is recorded at start and re-checked by `finish`, so a writer
# that touched it meanwhile fails the build instead of shipping a stale .zst.
# The bytes are those of the synchronous step: same level, and zstd's -T worker
# count is byte-neutral (see zstd_workers.sh); `nice` only yields CPU to the fan.
#
# Output, all on the workspace disk (not the tmpfs build/):
#   full-db/staged/    the asset exactly as stage_full_db lays it out
#   full-db/.verified/<full-db-asset>.json, renamed into place when staged:
#     {"format":"otzaria-verified-full-db-v1","assets":[{name,size,sha256}...]}
#     listing every file of full-db/staged in bytewise name order.
#
# With $FULL_DB_PREVIOUS_ARCHIVE (the previous release's archive, of tag
# $FULL_DB_PREVIOUS_TAG), full_db_cloud.py has a hosted runner put the same bytes in
# the draft meanwhile. The marker then waits for its verdict, so that the uploader
# sends the patches first, and the DB only when the cloud did not.
set -uo pipefail

self="${BASH_SOURCE[0]}"
here="$(cd "$(dirname "$self")" && pwd)"
root="${FULL_DB_EARLY_DIR:-full-db}"
db="${FULL_DB_EARLY_SOURCE:-build/seforim.db}"
mode="${1:-}"
shift || true

identity() {  # <file> -> one line naming the exact inode state of the file
  python3 -c 'import os,sys; s=os.stat(sys.argv[1]); print(s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns)' "$1"
}

alive() {
  local pid
  pid=$(cat "$root/run.pid" 2>/dev/null || true)
  [ -n "${pid:-}" ] && ps -o args= -p "$pid" 2>/dev/null | grep -q 'full_db_early\.sh'
}

abort_run() {
  local pid
  pid=$(cat "$root/run.pid" 2>/dev/null || true)
  if [ -z "${pid:-}" ]; then
    echo "full-DB background compression: nothing to abort"
  elif ! alive; then
    echo "full-DB background compression: nothing to abort — it had already finished ($(head -n1 "$root/run.done" 2>/dev/null || echo no verdict))"
  else
    kill -TERM -- "-$pid" 2>/dev/null || kill -TERM "$pid" 2>/dev/null || true
    for _ in $(seq 1 60); do kill -0 -- "-$pid" 2>/dev/null || break; sleep 1; done
    if kill -0 -- "-$pid" 2>/dev/null; then
      echo "::warning::full-DB background compression: pid $pid still alive 60s after the signal"
    else
      echo "full-DB background compression aborted: process group $pid is gone"
    fi
  fi
}

retain_cached_archive() {
  local asset="$1" sha=""
  if [ -f "$root/staged/$asset.manifest.json" ]; then
    sha=$(jq -er .sha256 "$root/staged/$asset.manifest.json") || sha=""
  else
    sha=$(sha256sum "$root/staged/$asset" | awk '{print $1}') || sha=""
  fi
  # Store the original archive before deleting it, never the staged inodes:
  # input_cache links/chmods its source; staged descriptor identity must not change.
  # This is optional acceleration for the index on this runner. Its consumer
  # still resolves the published digest and verifies every cache hit against it.
  if [[ "$sha" =~ ^[0-9a-f]{64}$ ]] && timeout --kill-after=5 180 \
       python3 "$here/input_cache.py" store --sha256 "$sha" --src "$root/$asset"; then
    echo "full DB archive retained in the verified runner cache"
  else
    echo "::warning::full DB archive cache unavailable; the index can download the verified release"
  fi
  return 0
}

case "$mode" in
  start)
    asset="${1:?usage: full_db_early.sh start <full-db-asset> <workers>}"
    workers="${2:?usage: full_db_early.sh start <full-db-asset> <workers>}"
    rm -rf "$root"
    mkdir -p "$root/staged" "$root/.verified"
    identity "$db" > "$root/db-identity"
    # Linked now: the patch fan moves the prefetched archive away.
    if [ -n "${FULL_DB_PREVIOUS_ARCHIVE:-}" ]; then
      ln "$FULL_DB_PREVIOUS_ARCHIVE" "$root/previous.db.zst" \
        || echo "::warning::$FULL_DB_PREVIOUS_ARCHIVE cannot be linked; the full DB is uploaded whole"
    fi
    setsid nohup bash "$self" run "$asset" "$workers" > "$root/run.log" 2>&1 &
    echo "full-DB compression of $db into $asset started in the background (-T$workers, nice 10)"
    ;;
  run)
    asset="$1"
    workers="$2"
    echo "$$" > "$root/run.pid"
    # shellcheck source=db_asset_names.sh
    . "$here/db_asset_names.sh"
    started=$SECONDS
    cloud=""
    if [ -f "$root/previous.db.zst" ]; then
      nice -n 10 python3 "$here/full_db_cloud.py" --repo "$GITHUB_REPOSITORY" send --tag "$RELEASE_TAG" \
        --target "$SOURCE_COMMIT" --previous-tag "$FULL_DB_PREVIOUS_TAG" --asset "$asset" \
        --root "$root" --db "$db" > "$root/cloud.log" 2>&1 &
      cloud=$!
    fi
    if python3 "$here/step_metrics.py" run --name compress-full-db-background -- \
         nice -n 10 zstd -T"$workers" -19 -f -o "$root/$asset" "$db" \
       && stage_full_db "$root/$asset" "$root/staged" \
        && retain_cached_archive "$asset" \
       && rm -f "$root/$asset" \
       && python3 - "$root/staged" "$root/staged.json" <<'PY'
import hashlib, json, os, sys
from pathlib import Path
staged, marker = Path(sys.argv[1]), Path(sys.argv[2])
assets = []
for path in sorted(staged.iterdir(), key=lambda p: p.name.encode()):
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1 << 20), b""):
            digest.update(chunk)
    assets.append({"name": path.name, "size": path.stat().st_size, "sha256": digest.hexdigest()})
tmp = marker.with_name(marker.name + ".tmp")
tmp.write_text(json.dumps({"format": "otzaria-verified-full-db-v1", "assets": assets}) + "\n", encoding="utf-8")
os.replace(tmp, marker)
PY
    then
      echo "full DB compressed and staged in $((SECONDS - started))s"
      echo ok > "$root/run.done"
      [ -z "$cloud" ] || wait "$cloud" || true
      mv "$root/staged.json" "$root/.verified/$asset.json"
    else
      echo "full-DB background compression failed after $((SECONDS - started))s"
      echo failed > "$root/run.done"
      [ -z "$cloud" ] || wait "$cloud" || true
    fi
    ;;
  finish)
    timeout="${1:-7200}"
    waited=0
    [ -f "$root/db-identity" ] || { echo "::error::the background full-DB compression was never started"; exit 1; }
    while [ ! -f "$root/run.done" ]; do
      if ! alive; then
        sleep 2
        [ -f "$root/run.done" ] || { cat "$root/run.log" 2>/dev/null; echo "::error::the background full-DB compression died without a verdict"; exit 1; }
        break
      fi
      [ "$waited" -lt "$timeout" ] || { cat "$root/run.log"; echo "::error::the background full-DB compression did not finish within ${timeout}s"; exit 1; }
      sleep 5
      waited=$((waited + 5))
    done
    cat "$root/run.log"
    [ "$(head -n1 "$root/run.done")" = ok ] || { echo "::error::the background full-DB compression failed"; exit 1; }
    [ "$(identity "$db")" = "$(cat "$root/db-identity")" ] || {
      echo "::error::$db changed after its compression started — the staged full DB would not be this build's"; exit 1; }
    echo "full DB ready after waiting ${waited}s here; $db unchanged since its compression started"
    ;;
  settle)
    # Nothing but the uploader and the publish step may touch the draft after this.
    timeout="${1:-1800}"
    waited=0
    while alive; do
      [ "$waited" -lt "$timeout" ] || { echo "::warning::the cloud assembly did not end within ${timeout}s"; abort_run; break; }
      sleep 5
      waited=$((waited + 5))
    done
    cat "$root/cloud.log" 2>/dev/null || true
    ;;
  abort)
    abort_run
    ;;
  *)
    echo "usage: ${0##*/} start|finish|settle|abort ..." >&2
    exit 2
    ;;
esac
