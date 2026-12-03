#!/usr/bin/env bash
# Push release assets that are already byte-final up the ~2.1 MB/s uplink while
# the job is busy doing something else.
#
# Run 33865604251 spent 1756 s in "Create draft, verify every uploaded asset,
# then publish", almost all of it serial upload — while "Run LinkerToOtzaria
# relink on this snapshot (and wait)" had spent 1119 s doing nothing but polling
# and the patch fan another 2015 s of pure CPU. Anything final by then can ride
# along in those windows for free.
#
#   upload_early_release_assets.sh start <label> [--watch <marker-dir>]... <asset-path>...
#   upload_early_release_assets.sh wait  <label> [timeout-seconds]
#   upload_early_release_assets.sh abort <label>
#   upload_early_release_assets.sh run   <label> ...   (internal)
#
# --watch: after the listed assets, keep uploading the patches the fan verifies
# until `wait` (or `abort`) asks it to stop. The fan announces each one with a
# marker, written only once the patch and its manifest are final and verified:
#   <marker-dir>/<patch>.json, <patch> = patch-v<N>-v<db_version>.db.zst, renamed
#   into place atomically (anything else in the directory is ignored), holding
#   {"format":"otzaria-verified-patch-v1","assets":[
#     {"name":"<patch>","size":<bytes>,"sha256":"<hex>"},
#     {"name":"<patch>.manifest.json","size":<bytes>,"sha256":"<hex>"}]}
#   for files in the marker directory's parent. The fan never rewrites or deletes
#   them afterwards. An invalid marker, or bytes that differ from it, stops the
#   watch (the publish step then uploads the rest and fails on any conflict).
# A second --watch directory may hold full_db_early.sh's marker for this build's
# full DB (format otzaria-verified-full-db-v1, see that script): <full-db>.json
# listing the whole asset, or its manifest and parts, in <marker-dir>/../staged.
#
# `start` creates/adopts this build's draft release (the shared release_draft.sh
# machinery the publish step itself uses) and returns immediately. `wait` blocks
# until the upload is done, echoes its log and ALWAYS succeeds: a failed early
# upload is a lost optimisation, never a failed build — the publish step uploads
# whatever is missing exactly as it always did and re-verifies every asset by
# name+size+digest either way.
set -uo pipefail

self="${BASH_SOURCE[0]}"
mode="${1:-}"
label="${2:-}"
if [ -z "$mode" ] || [ -z "$label" ]; then
  echo "usage: ${0##*/} start|wait|run <label> ..." >&2
  exit 2
fi
shift 2

state="${RUNNER_TEMP:-/tmp}/early-upload-$label"
pid_file="$state.pid"
done_file="$state.done"
log_file="$state.log"
stop_file="$state.stop"
uploaded_file="$state.uploaded"
WATCH_POLL_SECONDS="${EARLY_UPLOAD_WATCH_POLL_SECONDS:-10}"

# True while the recorded pid is still THIS script (pids get reused on a runner
# that lives for weeks, so identity is checked, never just existence).
process_alive() {
  local pid
  pid=$(cat "$pid_file" 2>/dev/null || true)
  [ -n "${pid:-}" ] || return 1
  ps -o args= -p "$pid" 2>/dev/null | grep -q 'upload_early_release_assets\.sh'
}

# Exit status is the ONLY channel back to `abort`, which turns it into the line
# that says what it aborted and why: 0 signalled · 1 nothing was ever started ·
# 2 the recorded pid is no longer this script · 3 the signal itself failed.
kill_group() {
  local pid
  pid=$(cat "$pid_file" 2>/dev/null || true)
  [ -n "${pid:-}" ] || return 1
  # This runner lives for weeks and pids get reused: only ever signal a process
  # that is still this very script.
  ps -o args= -p "$pid" 2>/dev/null | grep -q 'upload_early_release_assets\.sh' || return 2
  kill -TERM -- "-$pid" 2>/dev/null || kill -TERM "$pid" 2>/dev/null || return 3
}

# After a signal, nothing of this attempt's uploader may still talk to the
# release: wait (bounded) until its whole process group is gone.
reap_group() {
  local pid waited=0
  pid=$(cat "$pid_file" 2>/dev/null || true)
  [ -n "${pid:-}" ] || return 0
  while kill -0 -- "-$pid" 2>/dev/null; do
    [ "$waited" -lt 60 ] || return 1
    sleep 1
    waited=$((waited + 1))
  done
}

# Validate one marker (see the header) and print "<path>\t<sha256>" for each of
# its assets; fail on anything else. A patch must target this build
# (early_patch_pattern); a full DB must be this build's schema-named asset.
marker_assets() {
  python3 - "$1" "$(early_patch_pattern)" "$(dirname "$self")" <<'PY'
import hashlib, json, re, sys
from pathlib import Path
marker, pattern = Path(sys.argv[1]), sys.argv[2]
sys.path.insert(0, sys.argv[3])
def fail(message):
    print(f"marker {marker.name}: {message}", file=sys.stderr)
    raise SystemExit(1)
try:
    value = json.loads(marker.read_text(encoding="utf-8"))
except (OSError, ValueError) as error:
    fail(f"unreadable ({error})")
subject = marker.name[:-len(".json")]
if not isinstance(value, dict) or set(value) != {"format", "assets"} or not isinstance(value["assets"], list):
    fail("unknown format")
assets = value["assets"]
names = [a.get("name") if isinstance(a, dict) else None for a in assets]
location = marker.parent.parent
if value["format"] == "otzaria-verified-patch-v1":
    if not pattern or not re.fullmatch(pattern, subject) or not subject.endswith(".db.zst"):
        fail("does not name a patch of this build")
    if names != [subject, subject + ".manifest.json"]:
        fail("must list exactly the patch and its manifest")
elif value["format"] == "otzaria-verified-full-db-v1":
    from validate_build_provenance import full_db_asset_name
    try:
        schema = json.loads(Path("build/db_schema.json").read_text(encoding="utf-8"))["db_schema_version"]
    except (OSError, ValueError, KeyError) as error:
        fail(f"this build's DB schema is unknown ({error})")
    full = full_db_asset_name(schema)
    parts = [n for n in names[1:] if isinstance(n, str) and re.fullmatch(re.escape(full) + r"\.part-[0-9]{3}", n)]
    whole = names == [full]
    split = names[:1] == [full + ".manifest.json"] and parts == names[1:] and parts == sorted(parts) and parts
    if subject != full or not (whole or split):
        fail(f"must list this build's full DB {full}, whole or as manifest and parts")
    location = location / "staged"
else:
    fail("unknown format")
rows = []
for asset in assets:
    path = location / asset["name"]
    if set(asset) != {"name", "size", "sha256"} or type(asset["size"]) is not int or not re.fullmatch(r"[0-9a-f]{64}", str(asset["sha256"])):
        fail(f"invalid descriptor for {asset['name']}")
    digest = hashlib.sha256()
    try:
        with path.open("rb") as source:
            for chunk in iter(lambda: source.read(1 << 20), b""):
                digest.update(chunk)
        size = path.stat().st_size
    except OSError as error:
        fail(f"{asset['name']} unreadable ({error})")
    if size != asset["size"] or digest.hexdigest() != asset["sha256"]:
        fail(f"{asset['name']} differs from the verified bytes")
    rows.append(f"{path}\t{asset['sha256']}")
print("\n".join(rows))
PY
}

# Upload every new verified marker's assets until a stop is requested and none
# is left. The bytes were hashed while validating, so upload_asset reuses that.
watch_markers() {
  local marker stop dir line path sha rows_text
  local -a rows
  touch "$uploaded_file"
  while true; do
    # Read the stop request BEFORE scanning: a marker written before the stop
    # is then always seen by this final pass.
    stop=0
    [ ! -e "$stop_file" ] || stop=1
    for dir in "$@"; do
      [ -d "$dir" ] || continue
      while IFS= read -r -d '' marker; do
        grep -qxF "$marker" "$uploaded_file" && continue
        rows_text=$(marker_assets "$marker") || { echo "refusing marker ${marker##*/}"; return 1; }
        mapfile -t rows <<< "$rows_text"
        for line in "${rows[@]}"; do
          path="${line%$'\t'*}"
          sha="${line##*$'\t'}"
          upload_asset "$path" "$sha" || return 1
        done
        printf '%s\n' "$marker" >> "$uploaded_file"
      done < <(find "$dir" -maxdepth 1 -type f \( -name 'patch-v*.db.zst.json' -o -name 'seforim*.db.zst.json' \) -print0 | sort -z)
    done
    [ "$stop" -eq 0 ] || return 0
    sleep "$WATCH_POLL_SECONDS"
  done
}

run_uploads() {
  local path
  # shellcheck source=release_draft.sh
  source "$(dirname "$self")/release_draft.sh" || return 1
  use_token "$RELEASE_TOKEN_KIND" || {
    echo "release credential preflight result is missing or invalid"
    return 1
  }
  ensure_draft || return 1
  RELEASE_ID="$(resolve_release_id)" || {
    echo "could not resolve the exact draft release id"
    return 1
  }
  local -a watch_dirs=()
  while [ "${1:-}" = --watch ]; do
    watch_dirs+=("$2")
    shift 2
  done
  for path in "$@"; do
    [ -f "$path" ] || { echo "asset $path does not exist — refusing to guess"; return 1; }
    # upload_asset now prints the per-asset summary line itself (name, size,
    # digest prefix, elapsed, rate) for every caller, so restating size/elapsed
    # here would only duplicate it in this log.
    upload_asset "$path" || return 1
  done
  if [ "${#watch_dirs[@]}" -gt 0 ]; then
    watch_markers "${watch_dirs[@]}" || return 1
  fi
  release_upload_summary
}

case "$mode" in
  start)
    [ "$#" -ge 1 ] || { echo "usage: ${0##*/} start <label> [--watch <marker-dir>] <asset-path>..." >&2; exit 2; }
    rm -f "$pid_file" "$done_file" "$log_file" "$stop_file" "$uploaded_file"
    # setsid: its own session, so a cancelled job can take down the whole group
    # (this script plus the `gh` upload it drives) with one signal.
    setsid nohup bash "$self" run "$label" "$@" > "$log_file" 2>&1 &
    echo "early release-asset upload '$label' started in the background for: $*"
    ;;
  run)
    echo "$$" > "$pid_file"
    if run_uploads "$@"; then
      echo ok > "$done_file"
    else
      echo failed > "$done_file"
    fi
    ;;
  wait)
    timeout="${1:-3600}"
    waited=0
    if [ ! -f "$pid_file" ] && [ ! -f "$done_file" ]; then
      echo "no early release-asset upload '$label' was started — nothing to wait for"
      exit 0
    fi
    # A watching uploader finishes the markers already written, then exits.
    touch "$stop_file"
    while [ ! -f "$done_file" ]; do
      if [ "$waited" -ge "$timeout" ]; then
        echo "::warning::early release-asset upload '$label' did not finish within ${timeout}s — abandoning it; the publish step uploads what is missing"
        kill_group
        reap_group || echo "::warning::early release-asset upload '$label' was signalled but its process group is still alive after 60s"
        break
      fi
      sleep 5
      waited=$((waited + 5))
      # The uploader writes its verdict on every exit path it controls, but it
      # can also be killed outright (the OOM killer on this 32 GB VM, an abort,
      # a reboot). Without this the wait would then block for the WHOLE timeout
      # — an hour added to a step that has nothing left to wait for. Re-check
      # the marker once after the pid is gone, so a child that finished between
      # the two probes is still read as finished.
      if ! process_alive; then
        sleep 2
        [ -f "$done_file" ] || {
          echo "::warning::early release-asset upload '$label' died without a verdict after ${waited}s; the publish step will upload these assets as usual"
          break
        }
      fi
    done
    [ -f "$log_file" ] && cat "$log_file"
    status=$(head -n1 "$done_file" 2>/dev/null || true)
    case "${status:-}" in
      ok) echo "early release-asset upload '$label' completed (waited ${waited}s in this step)" ;;
      *) echo "::warning::early release-asset upload '$label' ended '${status:-unfinished}'; the publish step will upload these assets as usual" ;;
    esac
    ;;
  abort)
    # "(if it was still running)" covered four different outcomes with one
    # sentence, and the caller's `|| true` hid the rest: say which one it was.
    aborted_pid=$(cat "$pid_file" 2>/dev/null || true)
    verdict=$(head -n1 "$done_file" 2>/dev/null || true)
    abort_rc=0
    touch "$stop_file" 2>/dev/null || true
    kill_group || abort_rc=$?
    if [ "$abort_rc" -eq 0 ] && ! reap_group; then
      echo "::warning::early release-asset upload '$label': signalled pid $aborted_pid but its process group is still alive after 60s"
    fi
    case "$abort_rc" in
      0) echo "early release-asset upload '$label' aborted: signalled pid $aborted_pid before it wrote a verdict — the publish step uploads whatever is missing" ;;
      1) echo "early release-asset upload '$label': nothing to abort — no upload was ever started for this label" ;;
      2) echo "early release-asset upload '$label': nothing to abort — it had already finished (${verdict:-no verdict recorded})" ;;
      *) echo "::warning::early release-asset upload '$label': could not signal pid $aborted_pid — it may still be uploading; the publish step re-verifies every asset by name+size+digest either way" ;;
    esac
    ;;
  *)
    echo "usage: ${0##*/} start|wait|run|abort <label> ..." >&2
    exit 2
    ;;
esac
exit 0
