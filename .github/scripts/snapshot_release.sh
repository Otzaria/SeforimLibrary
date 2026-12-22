#!/usr/bin/env bash
# Publish this build's lines snapshot as its immutable, content-addressed pre-release.
#
#   snapshot_release.sh create <file>             create (or adopt) the release: seconds
#   snapshot_release.sh upload <file>             upload the asset and verify it, right here
#   snapshot_release.sh start  <file>             the same upload, in the background
#   snapshot_release.sh finish [timeout-seconds]  wait for it; fails unless the asset is exact
#   snapshot_release.sh abort
#   snapshot_release.sh run    <file>             (internal)
#
# The Linker on this host reads the snapshot from a local handoff, so the ~1.4 GiB upload
# (1268 s on run 50638222501) may overlap the relink instead of delaying it. The release is
# still required: the published provenance names it, and a recovery downloads it.
set -euo pipefail

self="${BASH_SOURCE[0]}"
here="$(cd "$(dirname "$self")" && pwd)"
state_file="$RUNNER_TEMP/snapshot-upload"
mode="${1:?usage: snapshot_release.sh create|upload|start|finish|abort ...}"
shift
tag="lines-snapshot-sha256-$SNAPSHOT_ZST_SHA256"
use_token() {
  case "$1" in
    automatic)
      [ "$RELEASE_AUTOMATIC_WRITABLE" = true ] || return 1
      export GH_TOKEN="$AUTOMATIC_TOKEN"
      ;;
    cross-repo)
      [ "$RELEASE_CROSS_REPO_WRITABLE" = true ] || return 1
      export GH_TOKEN="$CROSS_REPO_TOKEN"
      ;;
    *) return 1 ;;
  esac
  token_kind="$1"
}
switch_token() {
  case "$token_kind" in
    automatic) use_token cross-repo ;;
    cross-repo) use_token automatic ;;
    *) return 1 ;;
  esac
}
release_state() {
  local out="$RUNNER_TEMP/snapshot-release.json" err="$RUNNER_TEMP/snapshot-release.err"
  if ! gh api "repos/$GITHUB_REPOSITORY/releases/tags/$tag" > "$out" 2> "$err"; then
    if grep -q 'HTTP 404' "$err"; then echo absent; return 0; fi
    cat "$err" >&2
    return 1
  fi
  python3 - "$out" "$tag" "$SNAPSHOT_ZST_SHA256" "$expected_size" <<'PY'
import json,sys
value=json.load(open(sys.argv[1],encoding="utf-8"))
all_assets=value.get("assets",[])
matches=[a for a in all_assets if a.get("name")=="lines_snapshot.db.zst"]
identity=(value.get("tag_name")==sys.argv[2] and value.get("draft") is False and
          value.get("prerelease") is True)
if not identity or len(matches)>1 or len(all_assets)!=len(matches):
    print("conflict")
elif not matches:
    print("empty")
else:
    asset=matches[0]
    digest=asset.get("digest")
    if asset.get("state") == "starter": print("incomplete")
    elif asset.get("size") != int(sys.argv[4]): print("conflict")
    elif digest in (None, ""): print("pending")
    else: print("exact" if digest=="sha256:"+sys.argv[3] else "conflict")
PY
}
checked_release_state() {
  # A failed GET is not evidence that a write is safe to repeat.
  local state query_attempt
  for query_attempt in 1 2 3; do
    if state=$(release_state); then
      printf '%s\n' "$state"
      return 0
    fi
    [ "$query_attempt" -lt 3 ] || {
      echo "::error::cannot establish the immutable snapshot release state" >&2
      return 1
    }
    sleep $((5 * query_attempt))
  done
}
retry_snapshot_write() {
  local attempt="$1" err="$2"
  [ "$attempt" -lt "$max_write_attempts" ] || {
    echo "::error::snapshot publication exhausted $max_write_attempts write attempts" >&2
    return 1
  }
  # Transport errors do not invalidate the preflighted credential.
  # In particular, the automatic token may be known to be read-only.
  if grep -qE 'HTTP (408|429|5[0-9][0-9])|TLS handshake timeout|i/o timeout|Client\.Timeout|context deadline exceeded|timed out|connection reset|connection refused|broken pipe|unexpected EOF|no such host|temporary failure in name resolution|server misbehaving|stream error|http2: |API rate limit exceeded|secondary rate limit' "$err"; then
    :
  elif grep -qE 'HTTP (401|403)|Bad credentials|Resource not accessible by integration' "$err" \
      && [ "$snapshot_token_switched" = false ] && switch_token; then
    snapshot_token_switched=true
  else
    echo "::error::snapshot write failed without a safe retry or writable credential fallback" >&2
    return 1
  fi
  echo "::warning::snapshot write attempt $attempt/$max_write_attempts failed; rechecking before retry with $token_kind credential" >&2
  sleep $((15 * attempt))
}
ensure_release() {
  local state attempt err="$RUNNER_TEMP/snapshot-write.err"
  for ((attempt = 1; attempt <= max_write_attempts; attempt++)); do
    state=$(checked_release_state) || return 1
    case "$state" in
      exact|empty|pending|incomplete) return 0 ;;
      conflict) echo "::error::conflicting immutable snapshot release $tag"; return 1 ;;
      absent) ;;
      *) echo "::error::unknown snapshot release state: $state"; return 1 ;;
    esac
    if gh release create "$tag" --target "$SOURCE_COMMIT" \
        --title "Immutable Linker snapshot $SNAPSHOT_ZST_SHA256" \
        --notes "Content-addressed lines snapshot for exact weekly Linker handoff." \
        --prerelease 2> "$err"; then
      created_here=1
      return 0
    fi
    cat "$err" >&2
    # A timed-out create may already have succeeded. Adopt it without
    # claiming ownership; only an acknowledged create sets created_here.
    state=$(checked_release_state) || return 1
    case "$state" in
      exact|empty|pending|incomplete) return 0 ;;
      absent) ;;
      *) echo "::error::snapshot release changed after create: $state"; return 1 ;;
    esac
    retry_snapshot_write "$attempt" "$err" || return 1
  done
}
# GitHub keeps the name of an asset whose upload was cut off, and refuses every later
# upload of it. One build at a time writes this release, so nobody is still sending it.
discard_incomplete() {
  local id
  id=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1], encoding="utf-8"))["assets"][0]["id"])' \
    "$RUNNER_TEMP/snapshot-release.json") || return 1
  echo "removing the incomplete snapshot upload (asset $id)"
  gh api --method DELETE "repos/$GITHUB_REPOSITORY/releases/assets/$id"
}
upload_snapshot() {
  local state attempt err="$RUNNER_TEMP/snapshot-write.err"
  for ((attempt = 1; attempt <= max_write_attempts; attempt++)); do
    state=$(checked_release_state) || return 1
    case "$state" in
      exact|pending) return 0 ;;
      empty) ;;
      incomplete) discard_incomplete || return 1 ;;
      *) echo "::error::snapshot release is not safe to upload: $state"; return 1 ;;
    esac
    if python3 "$here/step_metrics.py" run --name upload-lines-snapshot --kind network -- gh release upload "$tag" "$snapshot" 2> "$err"; then
      cat "$err" >&2
      return 0
    fi
    cat "$err" >&2
    # Never clobber: reconcile first even when the final attempt fails.
    state=$(checked_release_state) || return 1
    case "$state" in
      exact|pending) return 0 ;;
      empty|incomplete) ;;
      *) echo "::error::snapshot release changed after upload: $state"; return 1 ;;
    esac
    retry_snapshot_write "$attempt" "$err" || return 1
  done
}
settle_snapshot() {
  local state verified=false
  for _ in $(seq 1 24); do
    state=$(release_state) || state=query-error
    case "$state" in
      exact) verified=true; break ;;
      conflict|absent|empty) break ;;
    esac
    sleep 5
  done
  [ "$verified" = true ] || {
    echo "::error::snapshot release asset did not settle to the exact size and digest"
    return 1
  }
}
load_snapshot() {  # <file>: what every writing mode needs
  snapshot="$1"
  # Ownership, for the failure hook below: 1 only when THIS attempt's own
  # `gh release create` succeeded. The tag is content-addressed, so a
  # later attempt that rebuilds byte-identical bytes resolves to an
  # existing release and must never claim (or delete) it.
  created_here=0
  max_write_attempts=3
  snapshot_token_switched=false
  expected_size=$(stat --format='%s' "$snapshot")
  [ "$expected_size" -le 2147483647 ] || {
    echo "::error::snapshot exceeds GitHub's 2 GiB release-asset limit"
    exit 1
  }
  use_token "$RELEASE_TOKEN_KIND" || {
    echo "::error::release credential preflight result is missing or invalid"
    exit 1
  }
}

# True while the recorded pid is still THIS script: pids get reused on this runner.
alive() {
  ps -o args= -p "$(cat "$state_file.pid" 2>/dev/null || echo 0)" 2>/dev/null | grep -q 'snapshot_release\.sh'
}
stop_upload() {
  local pid
  alive || return 0
  pid=$(cat "$state_file.pid")
  # Right after "start" the process may not lead its own group yet.
  kill -TERM -- "-$pid" 2>/dev/null || kill -TERM "$pid" 2>/dev/null || true
  for _ in $(seq 1 60); do
    kill -0 -- "-$pid" 2>/dev/null || kill -0 "$pid" 2>/dev/null || return 0
    sleep 1
  done
  # Never start a replacement while the old writer may still own an HTTP upload.
  kill -KILL -- "-$pid" 2>/dev/null || kill -KILL "$pid" 2>/dev/null || true
  for _ in $(seq 1 10); do
    kill -0 -- "-$pid" 2>/dev/null || kill -0 "$pid" 2>/dev/null || return 0
    sleep 1
  done
  echo "::error::background snapshot upload: process group $pid did not stop; refusing a second writer"
  return 1
}

case "$mode" in
  create)
    load_snapshot "$1"
    ensure_release
    echo "SNAPSHOT_RELEASE_TAG=$tag" >> "$GITHUB_ENV"
    echo "SNAPSHOT_RELEASE_CREATED_HERE=$created_here" >> "$GITHUB_ENV"
    echo "Immutable snapshot release $tag exists (created_here=$created_here)"
    ;;
  upload)
    load_snapshot "$1"
    upload_snapshot
    settle_snapshot
    echo "Published immutable snapshot release $tag"
    ;;
  start)
    rm -f "$state_file".{pid,ready,done,log,file}
    # Its own session, so one signal reaches this script and the `gh` it drives.
    setsid nohup bash "$self" run "$1" > "$state_file.log" 2>&1 &
    launcher=$!
    printf '%s\n' "$1" > "$state_file.file"
    # The session launcher can fork. The worker records its own PID/PGID before
    # acknowledging startup, so an immediate finish/abort cannot miss it.
    for _ in $(seq 1 100); do
      [ ! -e "$state_file.ready" ] || break
      command sleep 0.05
    done
    [ -e "$state_file.ready" ] || {
      stop_upload
      kill -TERM -- "-$launcher" 2>/dev/null || kill -TERM "$launcher" 2>/dev/null || true
      echo "::error::the background snapshot uploader did not acknowledge startup"
      exit 1
    }
    echo "upload of $1 to $tag started in the background"
    ;;
  run)
    echo "$$" > "$state_file.pid"
    touch "$state_file.ready"
    verdict=failed
    if bash "$self" upload "$1"; then verdict=ok; fi
    echo "$verdict" > "$state_file.done"
    ;;
  finish)
    [ -f "$state_file.file" ] || { echo "no background snapshot upload was started"; exit 0; }
    waited=0
    while [ ! -f "$state_file.done" ] && [ "$waited" -lt "${1:-5400}" ] && alive; do
      sleep 5
      waited=$((waited + 5))
    done
    stop_upload
    cat "$state_file.log"
    if [ "$(cat "$state_file.done" 2>/dev/null)" != ok ]; then
      echo "::warning::the background snapshot upload did not complete; uploading it in this step"
      bash "$self" upload "$(cat "$state_file.file")"
      echo ok > "$state_file.done"
    fi
    echo "background snapshot upload finished (waited ${waited}s here)"
    ;;
  abort)
    stop_upload
    ;;
  *)
    echo "usage: ${0##*/} create|upload|start|finish|abort ..." >&2
    exit 2
    ;;
esac
