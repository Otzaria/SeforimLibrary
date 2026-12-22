#!/usr/bin/env bash
# Shared machinery for the weekly DB release's "Produce + verify patch fan"
# step: one anchor start to finish, the heartbeat that keeps the step from
# going dark, and the driver's bounded pool. Sourced, not run.
#
# WHY THIS EXISTS
# ---------------
# GitHub Actions refuses to LOAD a workflow whose single `run:` template is
# longer than 21,000 characters. Run 34195296928 never started a job:
# "Invalid workflow file … (Line: 1974, Col: 14): Exceeded max expression
# length 21000" — the fan's body had grown to 22,592 characters. Taking the
# function definitions out leaves the step body as the driver alone.
#
# SHELL SEMANTICS
# ---------------
# Sourced into the step's own shell, so nothing about how any of this runs
# changes: the caller's `set -euo pipefail` is inherited verbatim (that is why
# this is sourced and not executed), the variables below are the step's own
# globals, and `produce_anchor` still forks from the step's shell when the
# driver backgrounds it. Deliberately NO `set` line here — re-issuing the
# options would be a no-op for the one caller and would silently impose them
# on anyone else who sources this.
#
# Read at SOURCE time: RUNNER_TEMP, GITHUB_RUN_ID, GITHUB_RUN_ATTEMPT, the
# optional PATCH_FAN_HEARTBEAT_SECONDS (the heartbeat's cadence and paths) and
# the release credential preflight (RELEASE_TOKEN_KIND and what release_draft.sh
# reads for it).
# Read at CALL time, from the driver's globals: THIS_VER, THIS_SCHEMA,
# PREFETCH_DIR, PREFETCH_WAIT_SECONDS, PATCH_MAIN_CLASS, PATCH_JVM_ARGS,
# PATCH_CLASSPATH and FAN_PARALLELISM.

# This step runs after the relink wait, which can outlive the job's automatic
# GITHUB_TOKEN; every `gh` below uses the preflighted release credential instead.
# shellcheck source=release_draft.sh
. "$(dirname "${BASH_SOURCE[0]}")/release_draft.sh"
use_token "${RELEASE_TOKEN_KIND:-}" || {
  echo "::error::patch fan: release credential preflight result is missing or invalid" >&2
  return 1
}
# shellcheck source=db_asset_names.sh
. "$(dirname "${BASH_SOURCE[0]}")/db_asset_names.sh"

# Mirrors PatchTables.kt requiresFullRebase: no delta crosses the line_content
# split (schema 6), because it would have to drop line.content.
requires_full_rebase() {  # <anchor-schema> <this-schema>
  [ "$1" -lt 6 ] && [ "$2" -ge 6 ]
}

# The schema barrier for an anchor no delta can leave: a placeholder patch every
# applier refuses plus a "fullRebase" manifest, so that anchor's clients are sent
# to the full DB (or told to update the app) instead of finding no edge at all.
write_barrier() {  # <target-version> <anchor-schema> <tag>
  local TARGET_VER="$1" ANCHOR_SCHEMA="$2" TAG="$3" OUT BARRIER_MAIN_CLASS RC=0
  OUT="$PWD/patches/patch-v${TARGET_VER}-v${THIS_VER}.db"
  BARRIER_MAIN_CLASS=$(sed -n 's/^barrierMainClass=//p' \
    generator/common/build/patch-pipeline-launcher.properties 2>/dev/null || true)
  if [ -n "$PATCH_MAIN_CLASS" ] && [ -n "$BARRIER_MAIN_CLASS" ]; then
    java $PATCH_JVM_ARGS -cp "$PATCH_CLASSPATH" \
      -Dout="$OUT" \
      -DfromVersion="$TARGET_VER" -DtoVersion="$THIS_VER" \
      -DfromSchemaVersion="$ANCHOR_SCHEMA" -DtoSchemaVersion="$THIS_SCHEMA" \
      "$BARRIER_MAIN_CLASS" || RC=$?
  else
    "${GRADLE:?no Gradle toolchain selected}" :generator-common:writeSchemaBarrier \
      -Pout="$OUT" \
      -PfromVersion="$TARGET_VER" -PtoVersion="$THIS_VER" \
      -PfromSchemaVersion="$ANCHOR_SCHEMA" -PtoSchemaVersion="$THIS_SCHEMA" \
      --no-daemon --stacktrace || RC=$?
  fi
  if [ "$RC" -ne 0 ] || [ ! -s "$OUT.zst" ] || [ ! -s "$OUT.zst.manifest.json" ]; then
    echo "::error::anchor v${TARGET_VER} ($TAG): could not write the schema $ANCHOR_SCHEMA → $THIS_SCHEMA barrier (exit $RC)"
    rm -f "$OUT" "$OUT.zst" "$OUT.zst.manifest.json"
    return 1
  fi
  echo "anchor v${TARGET_VER} ($TAG): schema $ANCHOR_SCHEMA → $THIS_SCHEMA is a full rebase — published the schema barrier $(basename "$OUT.zst")"
}
announce_barriers() {  # the driver's summary of the barriers staged in patches/
  local n
  n=$({ grep -l '"fullRebase": true' patches/*.manifest.json 2>/dev/null || true; } | wc -l | tr -d ' ')
  [ "$n" -eq 0 ] || echo "::notice::patch fan: $n anchor(s) get the schema $THIS_SCHEMA full-rebase barrier instead of a delta"
}

# קורא db_schema_version מ-DB; טבלה/שורה חסרה → ERROR (release DB חייב מוטבע).
# sqlite3 זמין ברנרים ה-self-hosted (בשימוש גם בוורקפלואי delta-real-diff-*).
read_schema() {
  local db="$1" v
  if ! v=$(sqlite3 "$db" "SELECT value FROM schema_meta WHERE key='db_schema_version'" 2>/dev/null); then
    echo "::error::schema_meta missing/unreadable in $db (release DB must be stamped)" >&2
    return 1
  fi
  [ -n "$v" ] || { echo "::error::db_schema_version row missing in $db (release DB must be stamped)" >&2; return 1; }
  printf '%s' "$v"
}

# Why an anchor shipped no patch has to outlive its own subshell: the driver's
# final "no patch at all" check must tell a size-guard skip (still a
# publishable full-only release) from a broken fan.
SKIP_DIR="$RUNNER_TEMP/patch-fan-skips"
rm -rf "$SKIP_DIR"
mkdir -p "$SKIP_DIR"
record_skip() {  # <oversized|structural> <target-version> <reason>
  printf 'anchor v%s: %s\n' "$2" "$3" > "$SKIP_DIR/v$2.$1"
}

# One hash report of the target per fan (#183 T21); each anchor's CLI refuses it unless
# build/seforim.db is the very file hashed. A payload without the CLI leaves it empty.
TARGET_REPORT=""
compute_target_report() {
  local main out rc=0
  main=$(sed -n 's/^targetReportMainClass=//p' \
    generator/common/build/patch-pipeline-launcher.properties 2>/dev/null || true)
  if [ -z "$PATCH_MAIN_CLASS" ] || [ -z "$main" ]; then
    echo "no target-report launcher in this payload — every anchor hashes the target itself"
    return 0
  fi
  out="$RUNNER_TEMP/patch-fan-target-report-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}.json"
  rm -f "$out"
  java $PATCH_JVM_ARGS -cp "$PATCH_CLASSPATH" \
    -DnewDb="$PWD/build/seforim.db" -Dout="$out" "$main" || rc=$?
  if [ "$rc" -ne 0 ] || [ ! -s "$out" ]; then
    echo "::error::patch fan: hashing the target DB for the shared report failed (exit $rc)"
    rm -f "$out"
    return 1
  fi
  chmod a-w "$out"
  TARGET_REPORT="$out"
}

# One anchor, start to finish: pre-check, reconstitute, produce,
# verify, clean up. Every path it touches is scoped to its own offset
# so two of these can run side by side, it writes to its own log, and
# its exit status is the only channel back to the driver: 0 for a
# produced patch AND for every legitimate skip, non-zero only for a
# genuine failure — which fails the step exactly as `set -e` inside
# the serial loop always did.
produce_anchor() {  # <offset> <target-version> <tag>
  local OFFSET="$1" TARGET_VER="$2" TAG="$3"
  local ANCHOR_DIR="prev-dbs/anchor-$OFFSET"
  local META_DIR="prev-meta/anchor-$OFFSET"
  local PREV_DB="$ANCHOR_DIR/seforim.db"
  local PATCH_OUT="$PWD/patches/patch-v${TARGET_VER}-v${THIS_VER}.db"
  local PRECHECK WAIT_BUDGET PREFETCH_STATE PREFETCH_WAITED
  local PREV_SCHEMA PRODUCE_RC REASON SKIP_KIND ANCHOR_SCHEMA DB_ASSETS DB_ASSET CANDIDATE
  local T_START T_DOWNLOADED T_EXTRACTED T_DONE
  echo "=== Producing patch v${TARGET_VER} → v${THIS_VER} (offset $OFFSET, tag=$TAG) ==="

  # Reconstituting an anchor costs 110–135 s of download plus a
  # decompress; run 33865604251 paid ~140 s for the v10 anchor only
  # to be told it was unpatchable. patch_anchor_schema.py answers the
  # same question first, from the anchor's own build_provenance.json
  # `db_schema` block (a few KB, exact from db_version 27 on — the
  # published v26 provenance is schema_version 3 and carries none) or —
  # for releases that predate that block — from a documented list of
  # db_versions proven unpatchable by this repository's history.
  # It is advisory in one direction only: PROCEED is NOT a
  # patchability claim, the producer's exit-3 + "<out>.unpatchable"
  # marker below stays the sole authority, and the pre-check itself
  # can never fail the release (any surprise degrades to PROCEED).
  # --contract-tables scopes the column comparison to the producer's
  # own table list. It comes from the PAYLOAD checkout — the same
  # commit whose PatchDbProducer runs below, not the control-plane
  # checkout — because a comparison wider than that list would skip
  # anchors the producer would still have patched.
  rm -rf "$META_DIR"
  mkdir -p "$META_DIR"
  # An anchor without provenance is normal (every release before
  # v27 carries none) but gh's bare "no assets match the file
  # pattern" never says which asset was missing — this does.
  if ! gh release download "$TAG" \
       --pattern 'build_provenance.json' \
       --dir "$META_DIR" 2>"$META_DIR/gh.err"; then
    echo "anchor v${TARGET_VER} ($TAG): release carries no build_provenance.json ($(tr -d '\r' < "$META_DIR/gh.err" | head -n1)) — the pre-check falls back to the documented unpatchable list"
  fi
  rm -f "$META_DIR/gh.err"
  PRECHECK=$(python3 .pipeline-control/.github/scripts/patch_anchor_schema.py check \
    --this-schema build/db_schema.json \
    --anchor-version "$TARGET_VER" \
    --anchor-provenance "$META_DIR/build_provenance.json" \
    --contract-tables generator/common/src/jvmTest/resources/patch_tables_contract.json) \
    || PRECHECK="PROCEED pre-check did not run — deferring to the producer"
  rm -rf "$META_DIR"
  echo "pre-check: $PRECHECK"
  if [ "${PRECHECK%% *}" = BARRIER ]; then
    ANCHOR_SCHEMA="${PRECHECK#BARRIER }"
    write_barrier "$TARGET_VER" "${ANCHOR_SCHEMA%% *}" "$TAG"
    return
  fi
  if [ "${PRECHECK%% *}" = UNPATCHABLE ]; then
    echo "::warning::anchor v${TARGET_VER} ($TAG): ${PRECHECK#* } — pre-download schema check declared the anchor unpatchable; skip anchor"
    record_skip structural "$TARGET_VER" "${PRECHECK#* }"
    return 0
  fi

  rm -rf "$ANCHOR_DIR"
  mkdir -p "$ANCHOR_DIR"
  # A1: this anchor was very probably downloaded and verified (size,
  # and digest when GitHub published one) while the DB was being
  # generated. Wait for THIS tag's marker; anything short of a
  # verified hit — no marker inside the budget, a failed or
  # unpatchable verdict, a vanished file — falls straight back to the
  # unchanged serial download below. A missing marker also aborts the
  # prefetch, so it cannot keep competing for the downlink.
  # The "stop waiting" verdict has to outlive this anchor: the ones
  # still to come run in their own subshells, where a shell variable
  # could not reach them, so it is recorded as a file next to the
  # prefetch state.
  WAIT_BUDGET="$PREFETCH_WAIT_SECONDS"
  if [ -f "$PREFETCH_DIR/.abandoned" ]; then
    WAIT_BUDGET=0
  fi
  PREFETCH_STATE=absent
  if [ -f "$PREFETCH_DIR/.started" ]; then
    PREFETCH_WAITED=0
    while [ ! -f "$PREFETCH_DIR/$TAG/.done" ] && [ ! -f "$PREFETCH_DIR/.abandoned" ] && [ "$PREFETCH_WAITED" -lt "$WAIT_BUDGET" ]; do
      sleep 5
      PREFETCH_WAITED=$((PREFETCH_WAITED + 5))
    done
    if [ -f "$PREFETCH_DIR/$TAG/.done" ]; then
      PREFETCH_STATE=$(head -n1 "$PREFETCH_DIR/$TAG/.done")
      sed -n '2,$p' "$PREFETCH_DIR/$TAG/.done"
    else
      echo "::warning::anchor v${TARGET_VER} ($TAG): no prefetch marker after ${PREFETCH_WAITED}s — falling back to the serial download"
      bash .pipeline-control/.github/scripts/prefetch_patch_anchors.sh abort "$PREFETCH_DIR" \
        || echo "::warning::anchor v${TARGET_VER} ($TAG): the prefetch abort helper itself failed — continuing with the serial download"
      : > "$PREFETCH_DIR/.abandoned"
    fi
  fi
  T_START=$(date +%s)
  if [ "$PREFETCH_STATE" = ok ] && [ -s "$PREFETCH_DIR/$TAG/seforim.db.zst" ]; then
    mv "$PREFETCH_DIR/$TAG/seforim.db.zst" "$ANCHOR_DIR/seforim.db.zst"
    echo "anchor v${TARGET_VER} ($TAG): reused the prefetched DB"
  else
    # Under `set -e` a failed download used to end this subshell with
    # nothing but gh's own bare stderr, and the driver could only say
    # "exit code 1". Name the release, the asset and gh's reason.
    # Every schema a delta can start from (this one down to the line_content
    # split), then the legacy name every schema <= 5 release carries.
    DB_ASSETS=""
    for ((ASSET_SCHEMA = THIS_SCHEMA; ASSET_SCHEMA >= 6; ASSET_SCHEMA--)); do
      DB_ASSETS="$DB_ASSETS$(full_db_asset_name "$ASSET_SCHEMA") " || return 1
    done
    DB_ASSETS="$DB_ASSETS$LEGACY_FULL_DB_ASSET"
    DB_ASSET=""
    for CANDIDATE in $DB_ASSETS; do
      if download_full_db_by_name "$TAG" "$CANDIDATE" "$ANCHOR_DIR" \
           2>"$ANCHOR_DIR/gh.err"; then
        DB_ASSET="$CANDIDATE"
        break
      fi
    done
    if [ -z "$DB_ASSET" ]; then
      echo "::error::anchor v${TARGET_VER} ($TAG): could not download ${DB_ASSETS// / or } from that release ($(tr -d '\r' < "$ANCHOR_DIR/gh.err" | head -n1)) — no patch can be produced against this anchor"
      rm -rf "$ANCHOR_DIR"
      return 1
    fi
    rm -f "$ANCHOR_DIR/gh.err"
    [ "$DB_ASSET" = seforim.db.zst ] || mv "$ANCHOR_DIR/$DB_ASSET" "$ANCHOR_DIR/seforim.db.zst"
  fi
  T_DOWNLOADED=$(date +%s)
  if ! unzstd -c "$ANCHOR_DIR/seforim.db.zst" > "$PREV_DB"; then
    echo "::error::anchor v${TARGET_VER} ($TAG): the full DB from that release could not be decompressed — no patch can be produced against this anchor"
    rm -rf "$ANCHOR_DIR"
    return 1
  fi
  T_EXTRACTED=$(date +%s)
  test -s "$PREV_DB" || { echo "::error::the full DB of release $TAG is empty"; return 1; }

  PREV_SCHEMA=$(read_schema "$PREV_DB") || return 1
  # Reached for an anchor whose provenance does not state its schema.
  if requires_full_rebase "$PREV_SCHEMA" "$THIS_SCHEMA"; then
    rm -rf "$ANCHOR_DIR"
    write_barrier "$TARGET_VER" "$PREV_SCHEMA" "$TAG"
    return
  fi

  # Explicitly supported schema transitions. The producer derives
  # contract promotions from both signed schema versions, rebuilds
  # newly tracked tables from a full snapshot, and verifies a real
  # apply. Unknown transitions remain fail-closed per anchor; a bump of
  # CURRENT_DB_SCHEMA_VERSION (PatchTables.kt) adds its transition here.
  if [ "$PREV_SCHEMA" != "$THIS_SCHEMA" ]; then
    if { [ "$PREV_SCHEMA" = 2 ] && [ "$THIS_SCHEMA" = 3 ]; } || \
       { [ "$PREV_SCHEMA" = 1 ] && [ "$THIS_SCHEMA" = 4 ]; } || \
       { [ "$PREV_SCHEMA" = 2 ] && [ "$THIS_SCHEMA" = 4 ]; } || \
       { [ "$PREV_SCHEMA" = 3 ] && [ "$THIS_SCHEMA" = 4 ]; } || \
       { [ "$PREV_SCHEMA" = 1 ] && [ "$THIS_SCHEMA" = 5 ]; } || \
       { [ "$PREV_SCHEMA" = 2 ] && [ "$THIS_SCHEMA" = 5 ]; } || \
       { [ "$PREV_SCHEMA" = 3 ] && [ "$THIS_SCHEMA" = 5 ]; } || \
       { [ "$PREV_SCHEMA" = 4 ] && [ "$THIS_SCHEMA" = 5 ]; } || \
       { [ "$PREV_SCHEMA" = 6 ] && [ "$THIS_SCHEMA" = 7 ]; } || \
       { [ "$PREV_SCHEMA" = 6 ] && [ "$THIS_SCHEMA" = 8 ]; } || \
       { [ "$PREV_SCHEMA" = 7 ] && [ "$THIS_SCHEMA" = 8 ]; }; then
      echo "schema $PREV_SCHEMA → $THIS_SCHEMA — producing the supported cross-schema delta"
    else
      echo "schema $PREV_SCHEMA → $THIS_SCHEMA is unsupported — skip anchor"
      record_skip structural "$TARGET_VER" "schema $PREV_SCHEMA → $THIS_SCHEMA is unsupported"
      rm -rf "$ANCHOR_DIR"
      return 0
    fi
  fi

  # A column added without a db_schema_version bump (e.g.
  # category.heShortDesc, 2026-07-16, still schema 1) no longer costs
  # us the anchor: PatchDbProducer emits an
  # `ALTER TABLE … ADD COLUMN` migration — plain SQL that every
  # released PatchApplier already runs before the upserts — and ships
  # every row whose new value is non-NULL. The shell pre-check that
  # compared PRAGMA table_info is therefore gone; the producer itself
  # is now the single authority on what is patchable.
  #
  # It declares an anchor unpatchable only when no patch could ever
  # express the change (a PRIMARY KEY column missing from prev, or a
  # column dropped without a bump): PatchPipelineCli then exits 3
  # (UnpatchableAnchor) and drops "<out>.unpatchable" carrying the
  # reason, and this anchor is skipped for that one code.
  # Every other non-zero exit still fails the release.
  rm -f "$PATCH_OUT.unpatchable"
  PRODUCE_RC=0
  if [ -n "$PATCH_MAIN_CLASS" ]; then
    # Exactly what `gradle :generator-common:producePatchAndVerify`
    # forks: main class, -Xmx/GC flags and runtime classpath all come
    # from that task's own definition (see patchPipelineLauncher in
    # generator/common/build.gradle.kts), and its -P properties are
    # the -D system properties the task sets on the fork. ZSTD_LEVEL
    # reaches the CLI through the step env either way. Keeping Gradle
    # out of the loop is what lets two of these run at once.
    # TARGET_REPORT: the fan's one hash of build/seforim.db (compute_target_report).
    # consumePrev: this anchor was extracted for this patch only, so it needs no verify copy.
    java $PATCH_JVM_ARGS -cp "$PATCH_CLASSPATH" \
      -DprevDb=$PWD/$PREV_DB \
      -DnewDb=$PWD/build/seforim.db \
      -Dout=$PATCH_OUT \
      -DfromVersion=$TARGET_VER -DtoVersion=$THIS_VER -DconsumePrev=true \
      ${TARGET_REPORT:+"-DtargetReport=$TARGET_REPORT"} \
      "$PATCH_MAIN_CLASS" || PRODUCE_RC=$?
  else
    "${GRADLE:?no Gradle toolchain selected}" :generator-common:producePatchAndVerify \
      -PprevDb=$PWD/$PREV_DB \
      -PnewDb=$PWD/build/seforim.db \
      -Pout=$PATCH_OUT \
      -PfromVersion=$TARGET_VER -PtoVersion=$THIS_VER -PconsumePrev=true \
      ${TARGET_REPORT:+"-PtargetReport=$TARGET_REPORT"} \
      --no-daemon --stacktrace || PRODUCE_RC=$?
  fi
  # The Gradle task maps the CLI's exit 3 onto a warning and a
  # successful build; run directly, that 3 arrives here. Both funnel
  # into the one marker path below, and every OTHER non-zero exit
  # fails this anchor — which fails the whole step, as before.
  if [ "$PRODUCE_RC" -ne 0 ] && [ "$PRODUCE_RC" -ne 3 ]; then
    echo "::error::anchor v${TARGET_VER} ($TAG): producePatchAndVerify failed with exit code $PRODUCE_RC"
    rm -rf "$ANCHOR_DIR" "$PATCH_OUT.zst"
    return "$PRODUCE_RC"
  fi
  if [ "$PRODUCE_RC" -eq 3 ] || [ -f "$PATCH_OUT.unpatchable" ]; then
    REASON=$(cat "$PATCH_OUT.unpatchable" 2>/dev/null || true)
    echo "::warning::anchor v${TARGET_VER} ($TAG): ${REASON:-see PatchPipelineCli output} — producer declared the anchor unpatchable; skip anchor"
    # PatchSizeGuard.MARKER_REASON_TOKEN leads the marker when the
    # delta was merely too big — a full-only release, not a defect.
    SKIP_KIND=structural
    case "$REASON" in oversized-delta:*) SKIP_KIND=oversized ;; esac
    record_skip "$SKIP_KIND" "$TARGET_VER" "${REASON:-see PatchPipelineCli output}"
    # Leave nothing behind: the marker plus the producer's half-built
    # .tmp (and any stale .db) must not clutter patches/, which the
    # release staging step globs.
    rm -f "$PATCH_OUT.unpatchable" "$PATCH_OUT" "$PATCH_OUT.tmp"
    rm -rf "$ANCHOR_DIR"
    return 0
  fi
  T_DONE=$(date +%s)
  echo "anchor v${TARGET_VER} timings: download=$((T_DOWNLOADED - T_START))s extract=$((T_EXTRACTED - T_DOWNLOADED))s produce+verify+compress=$((T_DONE - T_EXTRACTED))s total=$((T_DONE - T_START))s"

  # Free disk for the anchors still to come — only the .zst + manifest
  # need to ship; the .db was the verify ground-truth.
  rm -rf "$ANCHOR_DIR"
  rm -f "patches/patch-v${TARGET_VER}-v${THIS_VER}.db" \
        "patches/verify-patch-v${TARGET_VER}-v${THIS_VER}.db"
  df -h /
}

# Batch-buffered logging is why the two longest gaps in run
# 34024655297 (1318 s and 1076 s) were both inside this step with
# nothing on stdout: a hung producer looked exactly like a working
# one for 22 minutes. PatchPipelineCli emits nothing between
# "Producing patch" and its result — no progress to forward — so the
# heartbeat is the shell's: one line every HEARTBEAT_SECONDS naming
# the anchors still in flight, and one end line per anchor below.
# PATCH_FAN_HEARTBEAT_SECONDS exists so a test can drive this loop in
# seconds instead of in five-minute steps; the default is the one the
# runner uses.
HEARTBEAT_SECONDS="${PATCH_FAN_HEARTBEAT_SECONDS:-300}"
case "$HEARTBEAT_SECONDS" in ''|*[!0-9]*|0) HEARTBEAT_SECONDS=300 ;; esac
HEARTBEAT_POLL=5
[ "$HEARTBEAT_POLL" -le "$HEARTBEAT_SECONDS" ] || HEARTBEAT_POLL="$HEARTBEAT_SECONDS"
HEARTBEAT_PID=""
HEARTBEAT_FLAG="$RUNNER_TEMP/patch-fan-heartbeat-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}"
# Which anchors the heartbeat is allowed to claim are still running.
# A file, because the heartbeat is a subshell: the pool rewrites it
# as each anchor starts and lands, so the line never names an anchor that has
# already finished.
HEARTBEAT_INFLIGHT="$HEARTBEAT_FLAG.inflight"
heartbeat_inflight() {  # <label>... — the anchors still being waited on
  local label
  : > "$HEARTBEAT_INFLIGHT"
  for label in "$@"; do
    printf '%s\n' "$label" >> "$HEARTBEAT_INFLIGHT"
  done
}
heartbeat_start() {  # <in-flight anchor label>...
  heartbeat_inflight "$@"
  : > "$HEARTBEAT_FLAG"
  (
    waited=0
    since=0
    # The flag file is the stop signal, polled often; the line itself
    # is printed only every HEARTBEAT_SECONDS, and only while some
    # anchor is still in flight.
    while [ -f "$HEARTBEAT_FLAG" ]; do
      sleep "$HEARTBEAT_POLL"
      waited=$((waited + HEARTBEAT_POLL))
      since=$((since + HEARTBEAT_POLL))
      [ "$since" -ge "$HEARTBEAT_SECONDS" ] || continue
      since=0
      names=$(tr '\n' ';' < "$HEARTBEAT_INFLIGHT" 2>/dev/null | sed 's/;$//; s/;/; /g')
      [ -n "$names" ] || continue
      echo "still producing patch for $names (elapsed $((waited / 60))m$((waited % 60))s)"
    done
  ) &
  HEARTBEAT_PID=$!
}
heartbeat_stop() {
  rm -f "$HEARTBEAT_FLAG" "$HEARTBEAT_INFLIGHT"
  [ -n "$HEARTBEAT_PID" ] || return 0
  kill "$HEARTBEAT_PID" 2>/dev/null || true
  wait "$HEARTBEAT_PID" 2>/dev/null || true
  HEARTBEAT_PID=""
}
# Bounded pool (#183 T25): an anchor starts as soon as one lands, never more than FAN_PARALLELISM;
# logs replay in launch order, and after a failure nothing starts while the running ones finish.
POOL_PIDS=()
POOL_LOGS=()
POOL_NAMES=()
POOL_TARGETS=()
POOL_STARTS=()
POOL_ENDS=()
POOL_STATUS=()
POOL_STATUS_FILES=()
POOL_RUNNING=0
POOL_PRINTED=0
POOL_FAILED=0
POOL_FAILURE=0
# T30: announce a landed anchor's final patch + manifest to the early uploader
# (upload_early_release_assets.sh --watch); the tmp name never matches its glob.
mark_verified_patch() {  # <target-version>
  local patch="patch-v$1-v${THIS_VER}.db.zst"
  [ -s "patches/$patch" ] && [ -s "patches/$patch.manifest.json" ] || return 0
  mkdir -p patches/.verified
  python3 - "patches" "$patch" <<'PY'
import hashlib, json, os, sys
root, patch = sys.argv[1], sys.argv[2]
def describe(name):
    digest = hashlib.sha256()
    with open(os.path.join(root, name), "rb") as source:
        for chunk in iter(lambda: source.read(1 << 20), b""):
            digest.update(chunk)
    return {"name": name, "size": os.path.getsize(os.path.join(root, name)), "sha256": digest.hexdigest()}
marker = os.path.join(root, ".verified", patch + ".json")
tmp = os.path.join(root, ".verified", "." + patch + ".tmp")
with open(tmp, "w", encoding="utf-8") as out:
    json.dump({"format": "otzaria-verified-patch-v1", "assets": [describe(patch), describe(patch + ".manifest.json")]}, out)
os.replace(tmp, marker)
PY
}
pool_launch() {  # <offset> <target-version> <tag> <label> <log>
  local status_file="$RUNNER_TEMP/patch-fan-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}-anchor-$1.status"
  rm -f "$status_file"
  # produce_anchor keeps the step's errexit; the status file, written last, marks it landed.
  (
    set +e
    (set -e; produce_anchor "$1" "$2" "$3")
    rc=$?
    printf '%s\n' "$rc" > "$status_file"
    exit "$rc"
  ) > "$5" 2>&1 < /dev/null &
  POOL_PIDS+=("$!")
  POOL_LOGS+=("$5")
  POOL_NAMES+=("$4")
  POOL_TARGETS+=("$2")
  POOL_STARTS+=("$(date +%s)")
  POOL_ENDS+=("")
  POOL_STATUS+=("")
  POOL_STATUS_FILES+=("$status_file")
  POOL_RUNNING=$((POOL_RUNNING + 1))
  [ -n "$HEARTBEAT_PID" ] || heartbeat_start
  pool_inflight
}
pool_inflight() {  # what the heartbeat may claim: exactly the running anchors
  local i names=()
  for i in "${!POOL_PIDS[@]}"; do
    [ -n "${POOL_STATUS[$i]}" ] || names+=("${POOL_NAMES[$i]}")
  done
  heartbeat_inflight ${names[@]+"${names[@]}"}
}
pool_wait() {  # blocks until at least one running anchor lands, then reports
  local i status landed=0
  [ "$POOL_RUNNING" -gt 0 ] || return 0
  while :; do
    for i in "${!POOL_PIDS[@]}"; do
      [ -z "${POOL_STATUS[$i]}" ] || continue
      if [ -f "${POOL_STATUS_FILES[$i]}" ] || ! kill -0 "${POOL_PIDS[$i]}" 2>/dev/null; then
        status=0
        wait "${POOL_PIDS[$i]}" || status=$?
        [ "$status" -ne 0 ] || mark_verified_patch "${POOL_TARGETS[$i]}" || status=1
        POOL_STATUS[$i]="$status"
        POOL_ENDS[$i]=$(date +%s)
        POOL_RUNNING=$((POOL_RUNNING - 1))
        landed=1
        [ "$status" -eq 0 ] || POOL_FAILED=1
      fi
    done
    [ "$landed" -eq 0 ] || break
    sleep 1
  done
  pool_inflight
  pool_report
  return 0
}
pool_report() {  # replays every landed anchor whose predecessors have all been replayed
  local i status elapsed shipped verify columns
  while [ "$POOL_PRINTED" -lt "${#POOL_PIDS[@]}" ] && [ -n "${POOL_STATUS[$POOL_PRINTED]}" ]; do
    i=$POOL_PRINTED
    POOL_PRINTED=$((POOL_PRINTED + 1))
    status=${POOL_STATUS[$i]}
    cat "${POOL_LOGS[$i]}" || true
    elapsed=$(( POOL_ENDS[$i] - POOL_STARTS[$i] ))
    # What this anchor actually shipped, said by the driver: the
    # producer's own lines are buffered in the log above, so without
    # this the anchor ends with no summary of its own.
    shipped="patches/patch-v${POOL_TARGETS[$i]}-v${THIS_VER}.db.zst"
    if [ -s "$shipped" ]; then
      shipped="$(basename "$shipped") $(du -h "$shipped" 2>/dev/null | cut -f1)"
    else
      shipped="no patch (anchor skipped)"
    fi
    verify=not-reported
    grep -q 'Patch apply verified' "${POOL_LOGS[$i]}" && verify=ok
    grep -q 'published the schema barrier' "${POOL_LOGS[$i]}" && verify=barrier
    # The producer repeats one Info line per anchor, every cycle, for
    # the same standing condition (a column added since that anchor,
    # e.g. line_dh.dhDisplay in v27): it is what explains a 454 MB
    # offset-1 patch, so it belongs on the size line, not on its own.
    columns=$(sed -n "s/.*Table '\([^']*\)': prev lacks \[\([^]]*\)\].*full snapshot.*/\1[\2]/p" \
      "${POOL_LOGS[$i]}" | tr '\n' ' ')
    rm -f "${POOL_LOGS[$i]}" "${POOL_STATUS_FILES[$i]}"
    if [ "$status" -ne 0 ]; then
      echo "::error::${POOL_NAMES[$i]} failed after ${elapsed}s with exit code $status"
      [ "$POOL_FAILURE" -ne 0 ] || POOL_FAILURE="$status"
    else
      echo "${POOL_NAMES[$i]} done in ${elapsed}s: $shipped, verify=$verify${columns:+, full-snapshot columns: ${columns% }}"
    fi
  done
  return 0
}
pool_drain() {  # waits for every running anchor; returns the first failure in launch order
  while [ "$POOL_RUNNING" -gt 0 ]; do
    pool_wait
  done
  heartbeat_stop
  return "$POOL_FAILURE"
}
