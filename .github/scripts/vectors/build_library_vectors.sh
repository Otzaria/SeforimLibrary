#!/usr/bin/env bash
# Build, independently validate and publish one library release's vectors.
#
#   build_library_vectors.sh --tag v<N>-<YYYYMMDDHHMMSS> [--mode auto|base|dry-run]
#                            [--family all|NAME]... [--state DIR] [--work DIR]
#                            [--repo OWNER/NAME] [--resume]
#
# Under one STATE lock: inspect published identities, verify/reuse the inputs,
# produce a shared source catalog, then plan each requested family once. Full
# content receipts resume planning, committed shards, import, assembly/gates,
# independent validation, packaging and publication. A changed embedding
# contract archives old shards intact; compatible paid inference is retained.
#
# Before new inference, estimate codec feasibility and conservative remaining
# disk allocations. One persistent worker handles bounded atomic windows;
# measured, identity-qualified policy chooses a backend when available. Exact
# ONNX INT8 remains one text per model call. Warehouse import is idempotent.
#
# Build the full v1 base on every release. In auto mode a compatible previous
# ledger additionally enables a bounded delta chain. Each base/delta/chain is
# independently checked. Publishing follows those gates, uses immutable digest
# reconciliation, resumes draft uploads, then commits the ledger and its
# incremental backup. A failed backup/delta is retryable from the saved work.
# Publication A may overlap computation B, with one ordered publisher at a
# time and resource admission; all children remain under the same state lock.
#
# Dry-run retains verified work/warehouse without publishing or persisting a
# ledger. Normal reruns also retain pending work; --resume additionally adopts
# the supported historical Pardes/complete-notes recovery layouts. Automatic
# retention collects only confirmed completed runs, never pending failures.
#
# See PERFORMANCE.md for task coverage, resource controls, recovery details,
# measured limitations and self-hosted qualification. Test overrides are
# OTZARIA_SEMANTIC_CLI, EXPORT_SEMANTIC_PLAN, VALIDATE_SEMANTIC_VECTORS,
# VECTOR_PYTHON, GH and ZSTD.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=pins.env
. "$HERE/pins.env"
FAMILY_CONFIGS=${OTZARIA_RELEASED_FAMILY_CONFIGS:-$FAMILY_CONFIGS}
# The search engine of the application the release's index was built for (released_families.py). With the
# new one the vectors are made from the database alone and published only in the keyed layout.
NEW_ENGINE=""
case "${OTZARIA_INDEX_ENGINE:-old}" in
  old) ;;
  new) NEW_ENGINE=1; LIBRARY_VECTORS_KEYED=true; LIBRARY_VECTORS_PRERELEASE=true; PLUGIN_REV="" ;;
  *) echo "::error::OTZARIA_INDEX_ENGINE is old or new, not '$OTZARIA_INDEX_ENGINE'"; exit 64 ;;
esac
# shellcheck source=model_profiles.sh
. "$HERE/model_profiles.sh"
# shellcheck source=../db_asset_names.sh
. "$HERE/../db_asset_names.sh"   # FULL_DB_ASSET_JQ: the release's full DB, which the index is built from

TAG=""; MODE=dry-run; STATE=/home/runner/otzaria-vectors; WORK=""; REPO=${GITHUB_REPOSITORY:-Otzaria/SeforimLibrary}
WANTED=(); ALL=""; RESUME=""
while [ $# -gt 0 ]; do
  case "$1" in
    --tag) TAG=$2; shift 2 ;;
    --mode) MODE=$2; shift 2 ;;
    --family) [ $# -ge 2 ] || { echo "::error::--family needs a value: all, or a family's name"; exit 64; }
      if [ "$2" = all ]; then ALL=1; else WANTED+=("$2"); fi; shift 2 ;;
    --state) STATE=$2; shift 2 ;;
    --work) WORK=$2; shift 2 ;;
    --repo) REPO=$2; shift 2 ;;
    --resume) RESUME=1; shift ;;
    *) echo "usage: build_library_vectors.sh --tag vN-YYYYMMDDHHMMSS [--mode auto|base|dry-run] [--family all|NAME]... [--state DIR] [--work DIR] [--repo R] [--resume]" >&2; exit 64 ;;
  esac
done
echo "$TAG" | grep -Eq '^v[0-9]+-[0-9]{14}$' || { echo "::error::'$TAG' is not a database release tag (v<dbVersion>-<utcTimestamp>)"; exit 64; }
case "$MODE" in auto|base|dry-run) ;; *) echo "::error::--mode is auto, base or dry-run, not '$MODE'"; exit 64 ;; esac
INDEX_RUN=${OTZARIA_INDEX_RUN:-}   # an index dry run, whose provenance is read in place of the release's
[ -z "$INDEX_RUN" ] || { [ "$MODE" = dry-run ] && [ -n "$NEW_ENGINE" ]; } \
  || { echo "::error::OTZARIA_INDEX_RUN is for a dry run of the new engine's vectors alone: a run that publishes reads the released index"; exit 64; }
PRERELEASE=${LIBRARY_VECTORS_PRERELEASE:-true}
case "$PRERELEASE" in true|false) ;; *) echo "::error::LIBRARY_VECTORS_PRERELEASE is true or false, not '$PRERELEASE'"; exit 64 ;; esac
# The families built: <name>, <release prefix>, <codec> ("" for the sidecar's) and <alias
# threshold> ("" for none), in FAMILY_CONFIGS's order
NAMES=(); PREFIXES=(); CODECS=(); THRESHOLDS=()
# On-request families: opt-in ones, and catalog ones the released application does not
# require (their model ships in no released application yet).
ON_REQUEST_FAMILY_CONFIGS=""
for family in ${OPT_IN_FAMILY_CONFIGS:-} ${CATALOG_FAMILY_CONFIGS:-}; do
  [[ " $FAMILY_CONFIGS " == *" $family "* ]] || ON_REQUEST_FAMILY_CONFIGS="$ON_REQUEST_FAMILY_CONFIGS $family"
done
for family in $FAMILY_CONFIGS $ON_REQUEST_FAMILY_CONFIGS; do
  IFS=: read -r config prefix codec threshold extra <<< "$family"
  name=${config##*/}
  [ -z "$extra" ] || { echo "::error::FAMILY_CONFIGS entry '$family' has fields past <alias threshold>"; exit 64; }
  # On-request families are built only by name; automatic runs and `all` keep released families.
  if [[ " $ON_REQUEST_FAMILY_CONFIGS " == *" $family "* ]] && [ "${#WANTED[@]}" -eq 0 ]; then continue; fi
  if [ "${#WANTED[@]}" -gt 0 ] && [[ " ${WANTED[*]} " != *" $name "* ]]; then continue; fi
  NAMES+=("$name"); PREFIXES+=("$prefix"); CODECS+=("$codec"); THRESHOLDS+=("$threshold")
done
DEFAULT_CODEC=i8-sym-vec    # the sidecar's, when FAMILY_CONFIGS names none
LEDGER_BACKUPS=vectors-ledger
MAX_CHAIN=8                 # the deltas a device applies after its base (the application's findDeltaChain)
keyed_family() { [[ " ${KEYED_PREFIXES:-} " == *" $1 "* ]]; }   # <prefix>: published in the keyed layout
delta_family() { [ "$MODE" = auto ] && [[ " ${DELTA_PREFIXES:-} " == *" $1 "* ]]; }
if [ -n "$ALL" ] && [ "${#WANTED[@]}" -gt 0 ]; then
  echo "::error::--family all and --family ${WANTED[*]} together: give all, or the families to build"; exit 64
fi
for name in ${WANTED[@]+"${WANTED[@]}"}; do
  [[ " ${NAMES[*]} " == *" $name "* ]] || { echo "::error::--family '$name' is not a family of FAMILY_CONFIGS ($FAMILY_CONFIGS)"; exit 64; }
done
[ "${#NAMES[@]}" -gt 0 ] || { echo "::error::pins.env names no family in FAMILY_CONFIGS"; exit 64; }
# Every family has digest-bound stage receipts. The old compact/complete-notes
# adoption paths below are retained for work produced before these receipts.
VERSION=${TAG#v}; VERSION=${VERSION%%-*}
COMPLETE_NOTES=""
if [[ " ${NAMES[*]} " == *" meivin-qa491-complete-notes-onnx "* ]]; then
  [ "${#NAMES[@]}" -eq 1 ] || { echo "::error::the complete-notes family requires its own fresh-index run"; exit 64; }
  COMPLETE_NOTES=1
fi
if [ -n "$COMPLETE_NOTES" ] && [ -z "$WORK" ]; then WORK=$STATE/work/$TAG-complete-notes-v1; fi
WORK=${WORK:-$STATE/work/$TAG}
CLI=${OTZARIA_SEMANTIC_CLI:-$STATE/bin/otzaria-semantic-search}
EXPORT=${EXPORT_SEMANTIC_PLAN:-$STATE/bin/export_semantic_plan}
VALIDATE=${VALIDATE_SEMANTIC_VECTORS:-$STATE/bin/validate_semantic_vectors}
BUILD_INDEX=${BUILD_SEMANTIC_INDEX:-$STATE/bin/build_semantic_index}
BUILD_PLAN=${BUILD_PLAN:-$STATE/bin/build-plan}
KEY_DELTA=${KEY_DELTA:-$STATE/bin/key-delta}
BUNDLED_FAMILIES=${BUNDLED_FAMILIES:-$STATE/bin/bundled-families}   # the engine's: families the released application installs from the segment
KEYS=$STATE/keys   # v<N>.olk: the key file each keyed delta is made from (kept once keyed releases are published)
IVF_TOOLS=${IVF_TOOLS:-$STATE/bin/ivf}
IVF_KEPT=$STATE/ivf   # <family>/v<N>.ivf.{faiss,json}: the IVF index of base v<N>, whose quantizer the deltas of its chain extend (kept once keyed releases are published)
PY=${VECTOR_PYTHON:-$STATE/venv/bin/python}
GH=${GH:-gh}
ZSTD=${ZSTD:-zstd}
LEDGERS=$STATE/ledger   # one ledger per family identity: ledger/<identityDigest[0:8]>
KEYED_LEDGERS=$STATE/ledger-keyed   # the keyed layout's: a family has one identity in both layouts, and a chain of its own in each
PART_SIZE=1992294400
export HSA_ENABLE_DXG_DETECTION=1
# shellcheck source=performance_runtime.sh
. "$HERE/performance_runtime.sh"
VECTOR_THREADS=${VECTORS_THREADS:-$("$CONTROL_PYTHON" -c 'import sys; sys.path.insert(0,sys.argv[1]); from worker_metrics import available_cpus; print(available_cpus())' "$HERE")}
[[ "$VECTOR_THREADS" =~ ^[1-9][0-9]*$ ]] || { echo "::error::VECTORS_THREADS must be positive"; exit 64; }
export OTZARIA_VECTOR_THREADS=$VECTOR_THREADS
export OMP_NUM_THREADS=$VECTOR_THREADS
export MKL_NUM_THREADS=$VECTOR_THREADS
export RAYON_NUM_THREADS=$VECTOR_THREADS

T0=$(date +%s)
group() { local t="[+$(( $(date +%s) - T0 ))s]"; if [ "${GITHUB_ACTIONS:-}" = true ]; then echo "::group::$* $t"; else echo "== $* $t"; fi; }
endgroup() { if [ "${GITHUB_ACTIONS:-}" = true ]; then echo "::endgroup::"; fi; }
die() { echo "::error::$*"; exit 1; }
need_free_space() {  # <path> <additional bytes> <what>: those bytes plus the reserve, on path and its Windows host
  local path=$1 need=$2 what=$3 free_kb need_kb host_path
  [[ "$need" =~ ^[0-9]+$ ]] || die "cannot admit $what: its allocation '$need' is not a byte count"
  need_kb=$(( (need + RESERVE_BYTES + 1023) / 1024 ))
  free_kb=$(df -Pk "$path" | awk 'NR==2 {print $4}')
  [ "$free_kb" -ge "$need_kb" ] || die "only $(gib $((free_kb * 1024))) GiB free on $path; $what needs $(gib "$need") GiB plus the $(gib "$RESERVE_BYTES") GiB reserve"
  # ext4's virtual capacity does not include the Windows volume that hosts its
  # growing VHDX. Bytes already inside the VHDX are paid; new ones may grow it.
  host_path=${VECTORS_HOST_FREE_PATH:-}
  if [ -z "$host_path" ] && grep -qi microsoft /proc/sys/kernel/osrelease 2>/dev/null; then host_path=/mnt/c; fi
  if [ -n "$host_path" ]; then
    [ -d "$host_path" ] || die "Windows host storage path is unavailable: $host_path"
    free_kb=$(df -Pk "$host_path" | awk 'NR==2 {print $4}')
    [ "$free_kb" -ge "$need_kb" ] \
      || die "only $(gib $((free_kb * 1024))) GiB free on Windows host $host_path; $what needs $(gib "$need") GiB plus the $(gib "$RESERVE_BYTES") GiB reserve; retained work is preserved"
  fi
}
gib() { awk -v b="$1" 'BEGIN { printf "%.1f", b / 1073741824 }'; }
[ -z "${VECTORS_MIN_FREE_GB+set}" ] \
  || die "VECTORS_MIN_FREE_GB is retired: each allocation is admitted at its computed size plus VECTORS_CAPACITY_RESERVE_GIB"
RESERVE_BYTES=$(awk -v g="${VECTORS_CAPACITY_RESERVE_GIB:-2}" \
  'BEGIN { if (g !~ /^[0-9]+([.][0-9]+)?$/) exit 1; printf "%.0f", g * 1073741824 }') \
  || die "VECTORS_CAPACITY_RESERVE_GIB must be a nonnegative number of GiB, not '${VECTORS_CAPACITY_RESERVE_GIB:-}'"
asset_bytes() {  # <asset name>...: the summed sizes this release publishes for exactly those assets
  jq -er --args '[$ARGS.positional[] as $n | [.assets[] | select(.name == $n)]
    | if length == 1 and (.[0].size | type == "number" and . >= 0 and floor == .) then .[0].size
      else error("the release publishes no single sized asset \($n)") end] | add' "$@" < "$RELEASE_JSON"
}
keyed_layout() {  # <model.json>: "legacy" for a family the released application installs from the segment, "keyed" for one whose text recipe the engine's build-plan takes; else why not, on stderr
  local family_id out
  family_id=$(jq -r .family_id "$1")
  if grep -qxF -- "$family_id" "$BUNDLED_FAMILIES"; then echo legacy; return 0; fi
  # build-plan checks the identity's recipe before it opens anything: past it, the missing warehouse
  out=$("$BUILD_PLAN" --model "$1" --passage-quantization "$PASSAGE_QUANTIZATION" --seforim-db "$WORK/.none" \
    --library-version 1 --out "$WORK/.none" --warehouse "$WORK/.none" 2>&1) || true
  if [[ "$out" == *"could not open the warehouse"* ]]; then echo keyed; return 0; fi
  echo "$family_id: the engine at $SIDECAR_REV takes no such text recipe; it needs an engine update: $out" >&2
  return 1
}

onnx_runtime() {  # the venv's ONNX Runtime library, which embed-shard and the validator load
  local lib
  for lib in "$STATE"/venv/lib/python3*/site-packages/onnxruntime/capi/libonnxruntime.so.*; do
    [ -f "$lib" ] && { echo "$lib"; return 0; }
  done
  return 1
}

# ─── preflight ─────────────────────────────────────────────────────────────
group "preflight ($TAG, $MODE, ${NAMES[*]})"
# Resolve symlinks and missing suffixes before touching state or clearing scratch files.
# NUL output also preserves paths ending in a newline. The build runner uses GNU coreutils.
canonical() { IFS= read -r -d '' "$2" < <(realpath -m -z -- "$1") || die "could not resolve $1 (GNU realpath is required)"; }
contains() { [ "$1" = / ] || [ "$2" = "$1" ] || [[ "$2" = "$1/"* ]]; }
canonical "$WORK" work_path
canonical "$STATE" state_path
contains "$work_path" "$state_path" && die "--work $WORK contains the persistent state $STATE"
# Scratch may be a child of state (the default), but must be disjoint from everything kept
# across builds, including symlinked caches and custom tool paths outside state.
PERSISTENT=("$STATE/bin" "$STATE/venv" "$STATE/model-cache" "$STATE/warehouse"
  "$STATE/source-cache" "$STATE/plan-cache" "$STATE/input-cache" "$STATE/compiler-cache" "$STATE/metrics" "$STATE/qualifications"
  "$LEDGERS" "$LEDGERS.next" "$LEDGERS.prev" "$LEDGERS.migrating" "$KEYED_LEDGERS" "$KEYS" "$IVF_KEPT" "$STATE/.lock" "$CLI" "$EXPORT" "$VALIDATE" "$PY")
# gh and zstd may be command names, or overridden executable paths.
for tool in "$GH" "$ZSTD"; do case "$tool" in */*) PERSISTENT+=("$tool");; esac; done
for persistent in "${PERSISTENT[@]}"; do
  canonical "$persistent" persistent_path
  if contains "$work_path" "$persistent_path" || contains "$persistent_path" "$work_path"; then
    die "--work $WORK overlaps persistent path $persistent"
  fi
done
mkdir -p "$STATE"
exec 9>"$STATE/.lock"; flock -n 9 || die "another vector build or bootstrap holds $STATE/.lock"
[ -x "$CLI" ] || die "the sidecar CLI is not at $CLI — run bootstrap_runner.sh"
if [ -z "${OTZARIA_SEMANTIC_CLI:-}" ]; then
  [ "$(cat "$CLI.rev" 2>/dev/null)" = "$SIDECAR_REV" ] || die "$CLI is not the pinned sidecar $SIDECAR_REV — run bootstrap_runner.sh"
  grep -q -- '--features onnx-backend' "$CLI.build" 2>/dev/null \
    || die "$CLI was built with no inference backend, so its embed-shard cannot embed — run bootstrap_runner.sh"
fi
if [ -z "$NEW_ENGINE" ]; then
  [ -n "$PLUGIN_REV" ] || [ -n "${EXPORT_SEMANTIC_PLAN:-}" ] || die "export_semantic_plan v2 (plugin P5) is not pinned yet in pins.env: the release cannot be planned"
  [ -x "$EXPORT" ] || die "export_semantic_plan is not at $EXPORT — run bootstrap_runner.sh"
  [ -x "$VALIDATE" ] || die "validate_semantic_vectors is not at $VALIDATE — run bootstrap_runner.sh"
fi
if [ -n "$COMPLETE_NOTES" ]; then
  [ -x "$BUILD_INDEX" ] || die "build_semantic_index is not at $BUILD_INDEX — run bootstrap_runner.sh"
  if [ -z "${BUILD_SEMANTIC_INDEX:-}" ]; then
    [ "$(cat "$BUILD_INDEX.rev" 2>/dev/null)" = "$PLUGIN_REV" ] || die "the fresh index builder is not the pinned plugin $PLUGIN_REV"
  fi
fi
if [ -z "$NEW_ENGINE${EXPORT_SEMANTIC_PLAN:-}${VALIDATE_SEMANTIC_VECTORS:-}" ]; then
  for bin in "$EXPORT" "$VALIDATE"; do
    [ "$(cat "$bin.rev" 2>/dev/null)" = "$PLUGIN_REV" ] || die "$bin is not the pinned plugin $PLUGIN_REV — run bootstrap_runner.sh"
  done
  grep -qE -- '--features semantic( |$)' "$VALIDATE.build" 2>/dev/null \
    || die "$VALIDATE was built without --features semantic, so it cannot run G6 — run bootstrap_runner.sh"
fi
if [ -z "${OTZARIA_SEMANTIC_CLI:-}${EXPORT_SEMANTIC_PLAN:-}${VALIDATE_SEMANTIC_VECTORS:-}" ]; then
  "$CONTROL_PYTHON" "$HERE/dependency_patches.py" check-installed --state "$STATE" ${NEW_ENGINE:+--new-engine}
fi
for name in "${NAMES[@]}"; do
  [ -f "$STATE/bin/families/$name/model.json" ] || die "$STATE/bin/families/$name/model.json is missing — run bootstrap_runner.sh"
done
for name in "${NAMES[@]}"; do
  select_model_profile "$name" || die "no valid model profile for $name"
  if [ "${MODEL_REQUIRE_PRERELEASE:-false}" = true ] && [ "$PRERELEASE" != true ]; then
    die "$name requires prerelease=true; promote it separately after the full builds pass"
  fi
  if [ "${MODEL_REQUIRE_CACHE:-false}" = true ]; then
    for role in passage query; do
      if [ "$role" = passage ]; then checksum=$PASSAGE_PACKAGE_CHECKSUM; graph=$MODEL_GRAPH
      else checksum=$QUERY_PACKAGE_CHECKSUM; graph=$QUERY_GRAPH; fi
      "$PY" "$HERE/model_package.py" fetch --cache "$STATE/model-cache" --checksum "$checksum" \
        --graph "$graph" --cache-only >/dev/null || die "the $role package for $name needs a verified cache seed"
    done
  fi
done
select_model_profile ""
for tool in jq sha256sum split tar; do command -v "$tool" >/dev/null || die "$tool is required"; done
"$CONTROL_PYTHON" "$HERE/cache_retention.py" --state "$STATE" --current-work "$WORK" \
  --cache-gib "${VECTORS_CACHE_GIB:-24}" --work-gib "${VECTORS_RETAIN_WORK_GIB:-40}" \
  --report "$STATE/metrics/retention-$TAG-start.json" || die "could not safely account for retained work"
need_free_space "$STATE" 0 "the start of the build"
# The warehouse, or none yet: then the first family plans every text and its add creates it. A
# directory holding files but no warehouse.json is neither, and --create would empty it.
for name in "${NAMES[@]}"; do
  select_model_profile "$name"
  warehouse=$STATE/warehouse/$PASSAGE_QUANTIZATION-${PASSAGE_PACKAGE_CHECKSUM:0:8}
  if [ ! -f "$warehouse/warehouse.json" ] && [ -n "$(ls -A "$warehouse" 2>/dev/null)" ]; then
    die "$warehouse holds files but no warehouse.json: it is not a warehouse (move it aside to start a new one)"
  fi
done
select_model_profile ""
# The single ledger a build of one family kept in ledger/ itself moves under its family's
# identity, which its published manifest's name carries.
[ -e "$LEDGERS" ] || [ ! -d "$LEDGERS.migrating" ] || mv "$LEDGERS.migrating" "$LEDGERS"
# Recover interrupted, content-sealed swaps before selecting a predecessor.
for transaction in "$LEDGERS"/*.next "$LEDGERS"/*.prev "$KEYED_LEDGERS"/*.next "$KEYED_LEDGERS"/*.prev; do
  [ -d "$transaction" ] || continue
  current=${transaction%.next}; current=${current%.prev}
  [[ ${current##*/} =~ ^[0-9a-f]{8}$ ]] || continue
  [ -f "$transaction/transaction.json" ] || continue
  "$CONTROL_PYTHON" "$HERE/ledger_transaction.py" commit --ledger "$current" \
    || die "ledger transaction at $transaction needs recovery; all generations were preserved"
done
if [ -f "$LEDGERS/published.json" ]; then
  id8=$(jq -r '.manifest // empty' "$LEDGERS/published.json" | sed -En 's/^otzaria-vectors-([0-9a-f]{8})-v[0-9]+-(base|v[0-9]+)\.manifest\.json$/\1/p') \
    || die "$LEDGERS/published.json is unreadable: its family is unknown"
  [ -n "$id8" ] || die "$LEDGERS/published.json names no otzaria-vectors-<id8>-v<N>-base (or -v<M>-v<N>) manifest: its family is unknown"
  rm -rf "$LEDGERS.migrating"; mkdir "$LEDGERS.migrating"
  mv "$LEDGERS" "$LEDGERS.migrating/$id8"; mv "$LEDGERS.migrating" "$LEDGERS"
  echo "ledger: moved to $LEDGERS/$id8"
fi
# LIBRARY_VECTORS_KEYED, off unless true. On, a family the engine takes in the keyed layout publishes
# that layout in place of its segment, under a prefix of its own (KEYED_RELEASE_PREFIXES): a base and a
# <prefix>-delta-<tag>. It keeps here the key file and the IVF quantizer its next delta is made from.
LIBRARY_VECTORS_KEYED=${LIBRARY_VECTORS_KEYED:-false}
KEYED_PREFIXES=""
case "$LIBRARY_VECTORS_KEYED" in
  false) ;;
  true)
    [ -x "$BUILD_PLAN" ] && [ -x "$KEY_DELTA" ] && [ -f "$IVF_TOOLS/build_ivf.py" ] && [ -f "$BUNDLED_FAMILIES" ] \
      || die "LIBRARY_VECTORS_KEYED: build-plan, key-delta, the IVF tools or the bundled family list is missing — run bootstrap_runner.sh"
    for i in "${!NAMES[@]}"; do
      select_model_profile "${NAMES[$i]}"
      layout=$(keyed_layout "$STATE/bin/families/${NAMES[$i]}/model.json") || die "LIBRARY_VECTORS_KEYED: ${NAMES[$i]} has no layout the engine publishes"
      if [ "$layout" != keyed ]; then
        [ -z "$NEW_ENGINE" ] || die "${NAMES[$i]} is installed from its segment, and the application of $TAG reads the keyed layout alone"
        continue
      fi
      keyed_prefix=""
      for entry in ${KEYED_RELEASE_PREFIXES:-}; do [ "${entry%%=*}" != "${NAMES[$i]}" ] || keyed_prefix=${entry#*=}; done
      # An application that reads segments looks its sets up by the segment's prefix, and must never find this layout there
      [ -n "$keyed_prefix" ] && [ "$keyed_prefix" != "${PREFIXES[$i]}" ] \
        || die "LIBRARY_VECTORS_KEYED: KEYED_RELEASE_PREFIXES in pins.env names no release prefix of its own for ${NAMES[$i]}"
      [ "$PRERELEASE" = true ] || die "LIBRARY_VECTORS_KEYED: the keyed layout of ${NAMES[$i]} is published as a prerelease alone (LIBRARY_VECTORS_PRERELEASE=true)"
      PREFIXES[i]=$keyed_prefix
      KEYED_PREFIXES="$KEYED_PREFIXES $keyed_prefix"
      [[ " ${DELTA_PREFIXES:-} " == *" $keyed_prefix "* ]] || DELTA_PREFIXES="${DELTA_PREFIXES:+$DELTA_PREFIXES }$keyed_prefix"
    done
    select_model_profile ""
    # Going on would publish these families' segments under the names applications read, which nobody asked for
    [ -n "$KEYED_PREFIXES" ] || die "LIBRARY_VECTORS_KEYED: none of ${NAMES[*]} is a family the engine publishes in the keyed layout"
    echo "keyed layout: published for$KEYED_PREFIXES" ;;
  *) die "LIBRARY_VECTORS_KEYED must be true or false, not '$LIBRARY_VECTORS_KEYED'" ;;
esac
echo "gh: $({ "$GH" --version 2>/dev/null || echo unavailable; } | head -n1)"
if "$GH" auth status >/dev/null 2>&1; then GH_OK=1; else GH_OK=""; fi
if [ "$MODE" != dry-run ]; then
  [ -n "$GH_OK" ] || die "mode $MODE publishes through gh, and gh is not authenticated"
  "$CONTROL_PYTHON" "$HERE/release_transport.py" preflight --repo "$REPO" --gh "$GH"
  # Each release is tagged at the commit <tag> names (an annotated tag resolves to its commit)
  TARGET=$("$GH" api "repos/$REPO/commits/$TAG" --jq .sha) || die "could not resolve the commit of $TAG"
  echo "$TARGET" | grep -Eq '^[0-9a-f]{40}$' || die "$TAG resolves to '$TARGET', not a commit"
  echo "publish: ${PREFIXES[*]/%/-$TAG} at $TARGET, prerelease $PRERELEASE"
fi
if [[ " ${NAMES[*]} " == *" pardesqa491-windows-onnx "* ]] && [ ! -f "$RUN_CONTEXT" ] \
  && [ -d "$WORK" ] && [ -n "$(find "$WORK" -mindepth 1 -maxdepth 1 -print -quit)" ]; then
  [ -n "$RESUME" ] || die "retained compact Pardes work exists at $WORK; use --resume to verify and retain its atomic shards (refusing to erase it)"
fi
if [ -n "$COMPLETE_NOTES" ] && [ ! -f "$RUN_CONTEXT" ] && [ -d "$WORK" ] \
  && [ -n "$(find "$WORK" -mindepth 1 -maxdepth 1 -print -quit)" ]; then
  [ -n "$RESUME" ] || die "retained complete-notes work exists at $WORK; use --resume to verify and retain completed work (refusing to erase it)"
fi
LEGACY_RESUME=""
if [ -n "$RESUME" ] && [ ! -f "$RUN_CONTEXT" ] && [ -f "$WORK/library-release.json" ] \
  && { [ -n "$COMPLETE_NOTES" ] || { [ "${#NAMES[@]}" -eq 1 ] && [ "${NAMES[0]}" = pardesqa491-windows-onnx ]; }; }; then
  LEGACY_RESUME=1
  select_model_profile "${NAMES[0]}"
  recovery_helper=resume_compact.py; recovery_args=()
  if [ -n "$COMPLETE_NOTES" ]; then recovery_helper=resume_complete_notes.py; recovery_args=(--cli "$CLI"); fi
  "$PY" "$HERE/$recovery_helper" --work "$WORK" --tag "$TAG" \
    --model "$STATE/bin/families/${NAMES[0]}/model.json" --package "$PASSAGE_PACKAGE_CHECKSUM" \
    --window "${MODEL_EMBED_WINDOW:-$EMBED_WINDOW}" --warehouse "$STATE/warehouse/$PASSAGE_QUANTIZATION-${PASSAGE_PACKAGE_CHECKSUM:0:8}" \
    ${recovery_args[@]+"${recovery_args[@]}"}
  select_model_profile ""
else
  mkdir -p "$WORK/dl"
fi
mkdir -p "$JOURNAL"
context_files=()
while IFS= read -r -d '' source; do context_files+=(--file "$source"); done < <(
  find "$HERE" -maxdepth 1 -type f \( -name '*.py' -o -name '*.sh' -o -name '*.env' \) ! -name 'test_*' ! -name pins.env -print0 | sort -z)
[ ! -f "$HERE/patches/manifest.json" ] || context_files+=(--file "$HERE/patches/manifest.json")
[ ! -d "$HERE/model-pins" ] || context_files+=(--file "$HERE/model-pins")
tools=("$CLI" "$EXPORT" "$VALIDATE"); [ -z "${NEW_ENGINE:-}" ] || tools=("$CLI" "$BUILD_PLAN" "$KEY_DELTA")
for binary in "${tools[@]}"; do
  for suffix in rev build patches; do [ ! -f "$binary.$suffix" ] || context_files+=(--file "$binary.$suffix"); done
done
"$CONTROL_PYTHON" "$HERE/pipeline_state.py" context --out "$RUN_CONTEXT.next" \
  --value "tag=$TAG" --value "repository=$REPO" --value "sidecar=$SIDECAR_REV" --value "plugin=$PLUGIN_REV" \
  "${context_files[@]}" --file "$HERE/pins.env"
# Only literal G6 policy assignments are omitted from the build identity. Every
# other pin and implementation byte remains bound; full validation/publication
# still uses RUN_CONTEXT and must rerun when the validation policy changes.
BUILD_RUN_CONTEXT=$JOURNAL/build-run-context.json
"$CONTROL_PYTHON" "$HERE/pipeline_state.py" context --out "$BUILD_RUN_CONTEXT" \
  --value "tag=$TAG" --value "repository=$REPO" --value "sidecar=$SIDECAR_REV" --value "plugin=$PLUGIN_REV" \
  --value "build-pins=$("$CONTROL_PYTHON" "$HERE/build_pin_identity.py" "$HERE/pins.env")" \
  "${context_files[@]}"
BUILD_CONTEXT=$BUILD_RUN_CONTEXT
# Keep the old context for diagnosis. A changed implementation invalidates the
# receipts; it never grants permission to overwrite a committed shard/release.
mv "$RUN_CONTEXT.next" "$RUN_CONTEXT"
# The released application's semantic identity, as the index build recorded it in the stored
# index's provenance: a family's vectors are built, or skipped as published, only when they are
# what that application installs (released_app_identity.py). Families of FAMILY_CONFIGS must be
# bundled by it; an on-request family is built on request.
IDENTITY=("$EXPORT" --identity-only)   # prints the identity a family's vectors are built under
[ -z "$NEW_ENGINE" ] || IDENTITY=("$CONTROL_PYTHON" "$HERE/plan_identity.py")
released_identity() {  # <family> <identity file> <provenance>
  local required=--required recorded engine
  [[ " $ON_REQUEST_FAMILY_CONFIGS " != *"/$1:"* ]] || required=""
  recorded=$(jq -r 'if type == "object" then has("semanticModels") or has("channel") else error("not an object") end' "$3") \
    || die "the index provenance is not a JSON object"
  [ -n "$recorded" ] || die "the index provenance is empty"
  engine=$("$CONTROL_PYTHON" "$HERE/released_families.py" "$3" --engine) || die "the index of $TAG names no engine known here"
  [ "$engine" = "${OTZARIA_INDEX_ENGINE:-old}" ] \
    || die "the index of $TAG is the $engine engine's, and OTZARIA_INDEX_ENGINE is ${OTZARIA_INDEX_ENGINE:-old}"
  [ "$recorded$NEW_ENGINE" != false ] || return 0
  "$CONTROL_PYTHON" "$HERE/released_app_identity.py" --provenance "$3" --identity-file "$2" \
    --family "$1" ${required:+"$required"} ${INDEX_RUN:+--dry-run-index} || die "the vectors of $1 are not the released application's (above)"
}
family_completed() {  # <family> <release tag>: this work completed that release; the family's two layouts share the work
  [ -f "$WORK/$1/completed-$2.json" ] \
    || { [ -f "$WORK/$1/completed.json" ] && [ "$(jq -r '.values.tag // empty' "$WORK/$1/completed.json")" = "$2" ]; }
}
SKIP_FAMILIES=" "
UNGATED=()   # of a new engine's run: families whose published base keyed_gates.py has not seen
if [ "$MODE" != dry-run ]; then
  # The skip below is keyed on the released application's identity too, so its provenance
  # is read first (again, held to this release's assets, in stage 1).
  mkdir -p "$WORK/dl"
  "$GH" release download "$TAG" --repo "$REPO" --dir "$WORK/dl" \
    --pattern otzaria-library-index.provenance.json --clobber \
    || die "$TAG holds no stored index provenance: no vectors without the released index"
  # Authoritative recheck under STATE/.lock. Published bases are immutable; a
  # missing later family still proceeds. Retained unfinished local work repairs
  # its ledger/backup/delta even if its base is already visible.
  for i in "${!NAMES[@]}"; do
    name=${NAMES[$i]}; prefix=${PREFIXES[$i]}; codec=${CODECS[$i]}
    select_model_profile "$name"
    identity_file=$WORK/identity-$name.json
    "${IDENTITY[@]}" --model "$STATE/bin/families/$name/model.json" \
      --passage-quantization "$PASSAGE_QUANTIZATION" --codec "${codec:-$DEFAULT_CODEC}" > "$identity_file"
    released_identity "$name" "$identity_file" "$WORK/dl/otzaria-library-index.provenance.json"
    inspect_floors=()
    for entry in ${G6_FLOORS:-}; do
      [ "${entry%%=*}" != "$name" ] || { r=${entry#*=}; inspect_floors=(--min-recall-10 "${r%,*}" --min-recall-50 "${r#*,}"); }
    done
    "$CONTROL_PYTHON" "$HERE/release_transport.py" inspect --discard-incomplete --repo "$REPO" --gh "$GH" \
      --tag "$prefix-$TAG" --target "$TARGET" --identity-file "$identity_file" \
      --library-version "$VERSION" --library-release-tag "$TAG" --passage-package "$PASSAGE_PACKAGE_CHECKSUM" \
      --result "$WORK/published-$name.json" "${inspect_floors[@]}" > /dev/null
    if [ "$(jq -r .verified "$WORK/published-$name.json")" = true ] \
      && { family_completed "$name" "$prefix-$TAG" || [ ! -d "$WORK/$name/plan" ]; }; then
      SKIP_FAMILIES="$SKIP_FAMILIES$name "
      echo "published family $name: exact assets, identity and gates verified; skip computation"
    fi
    if [ -n "$NEW_ENGINE" ] && jq -e '.verified and (.keyed_gates | not)' "$WORK/published-$name.json" >/dev/null; then UNGATED+=("$i"); fi
  done
  select_model_profile ""
  remaining=0
  for name in "${NAMES[@]}"; do [[ "$SKIP_FAMILIES" == *" $name "* ]] || remaining=$((remaining + 1)); done
  [ "$((remaining + ${#UNGATED[@]}))" -gt 0 ] || { echo "all requested families already verified and published"; exit 0; }
fi
# A successful older invocation cannot authorize collecting new unfinished
# work in this same directory. Recreate this marker only after all work succeeds.
if [ -f "$WORK/run-completed.json" ]; then mv "$WORK/run-completed.json" "$WORK/last-completed.json"; fi
if [ -z "$LEGACY_RESUME" ]; then
fetch() {  # <asset name>: into $WORK/dl, through gh, or anonymously from the public release URL
  if [ -n "$GH_OK" ]; then
    "$GH" release download "$TAG" --repo "$REPO" --dir "$WORK/dl" --pattern "$1" --clobber
  else
    curl -fsSL --retry 5 --retry-delay 10 -o "$WORK/dl/$1" "https://github.com/$REPO/releases/download/$TAG/$1"
  fi
}
RELEASE_JSON=$WORK/library-release.json   # when <tag> was published, and its assets' digests
if [ -n "$GH_OK" ]; then
  "$GH" api "repos/$REPO/releases/tags/$TAG" > "$RELEASE_JSON" || die "could not read the release $TAG"
else
  curl -fsSL "https://api.github.com/repos/$REPO/releases/tags/$TAG" -o "$RELEASE_JSON" || die "could not read the release $TAG"
fi
CREATED=$(jq -r .published_at "$RELEASE_JSON")
echo "$CREATED" | grep -Eq '^[0-9]{4}-[0-9]{2}-[0-9]{2}T' || die "could not read when $TAG was published"
# The plan trusts the warehouse's index: bad data stops the build here, a bad index is rebuilt.
checked_warehouses=" "
for name in "${NAMES[@]}"; do
  select_model_profile "$name"
  warehouse=$STATE/warehouse/$PASSAGE_QUANTIZATION-${PASSAGE_PACKAGE_CHECKSUM:0:8}
  [[ "$checked_warehouses" != *" $warehouse "* ]] || continue
  checked_warehouses="$checked_warehouses$warehouse "
  if [ -f "$warehouse/warehouse.json" ]; then
    checked=$(measure warehouse-verify "$CLI" warehouse-verify --warehouse "$warehouse" --repair 2>&1) \
      || die "warehouse-verify --repair, before the plan: $checked"
    echo "$checked"
  fi
done
select_model_profile ""
endgroup

# ─── 1 index ───────────────────────────────────────────────────────────────
group "1 index: the search index of $TAG"
ARCHIVE=otzaria-library-index.tar.zst
if [ -n "$INDEX_RUN" ]; then
  "$CONTROL_PYTHON" "$HERE/dry_run_provenance.py" --repo "$REPO" --run-id "$INDEX_RUN" --tag "$TAG" --gh "$GH" \
    --out "$WORK/dl/otzaria-library-index.provenance.json" || die "the index dry run $INDEX_RUN cannot be read"
else
  fetch otzaria-library-index.provenance.json
fi
manifest="$WORK/dl/$ARCHIVE.manifest.json"
provenance="$WORK/dl/otzaria-library-index.provenance.json"
prov() { jq -r "$1 // empty" "$provenance"; }
# Whole when it fits one asset; parts and a manifest only above that.
if [ -n "$NEW_ENGINE" ]; then
  manifest=""; archive_sha=""   # no tool here opens that engine's index
elif jq -e --arg n "$ARCHIVE" 'any(.assets[]; .name == $n)' "$RELEASE_JSON" >/dev/null; then
  manifest=""
  archive_sha=$(prov .indexArchiveSha256)
  echo "$archive_sha" | grep -Eqx '[0-9a-f]{64}' || die "the index provenance states no sha256 of $ARCHIVE"
else
  fetch "$ARCHIVE.manifest.json"
  archive_sha=$(jq -r '.sha256 // empty' "$manifest")
  echo "$archive_sha" | grep -Eqx '[0-9a-f]{64}' || die "the index manifest states no sha256 of its archive"
  [ "$(jq -r '.archive // empty' "$manifest")" = "$ARCHIVE" ] || die "the index manifest does not describe $ARCHIVE"
fi
# Before the archive download: the provenance names this release, the archive and
# this release's full DB (its digest, or its split manifest's sha256). A missing field fails.
[ "$(prov .schemaVersion)" = 1 ] || die "the index provenance is not a schema 1 provenance"
[ "$(prov .libraryReleaseTag)" = "$TAG" ] \
  || die "the index provenance names release '$(prov .libraryReleaseTag)': this index is another release's, not $TAG's"
[ -n "$NEW_ENGINE" ] || { [ "$(prov .indexArchive)" = "$ARCHIVE" ] && [ "$(prov .indexArchiveSha256)" = "$archive_sha" ]; } \
  || die "the index provenance names archive '$(prov .indexArchive)' sha256 '$(prov .indexArchiveSha256)', not the manifest's $ARCHIVE $archive_sha"
db=$(jq -c "$FULL_DB_ASSET_JQ" "$RELEASE_JSON")
db_name=$(printf '%s' "$db" | jq -r '.name // empty')
[ -n "$db_name" ] || die "$TAG carries no full DB, so the index provenance's database cannot be checked"
if [ -n "$(printf '%s' "$db" | jq -r '.manifest // empty')" ]; then
  fetch "$db_name.manifest.json"
  db_sha=$(jq -r '.sha256 // empty' "$WORK/dl/$db_name.manifest.json")
else
  db_sha=$(printf '%s' "$db" | jq -r '.digest // empty'); db_sha=${db_sha#sha256:}
fi
echo "$db_sha" | grep -Eqx '[0-9a-f]{64}' || die "$TAG publishes no sha256 of $db_name, so the index provenance's database cannot be checked"
[ "$(prov .seforimDbZstSha256)" = "$db_sha" ] \
  || die "the index provenance names database sha256 '$(prov .seforimDbZstSha256)', not $db_name's $db_sha: this index was built from another database"
# The released index only (build-library-index.yml), and families the released application installs.
for i in "${!NAMES[@]}"; do
  [ -n "$NEW_ENGINE" ] || jq -e 'has("semanticModels") or has("channel")' "$provenance" >/dev/null || break
  name=${NAMES[$i]}; codec=${CODECS[$i]}
  select_model_profile "$name"
  "${IDENTITY[@]}" --model "$STATE/bin/families/$name/model.json" \
    --passage-quantization "$PASSAGE_QUANTIZATION" --codec "${codec:-$DEFAULT_CODEC}" > "$WORK/released-identity-$name.json"
  released_identity "$name" "$WORK/released-identity-$name.json" "$provenance"
done
select_model_profile ""
"$CONTROL_PYTHON" "$HERE/pipeline_state.py" context --out "$WORK/input-identity.json" \
  --value "tag=$TAG" --value "index=$archive_sha" --value "database=$db_sha" --value "created=$CREATED" --file "$provenance"
input_stage_contexts
INDEX=$WORK/index/index; DB=$WORK/seforim.db
input_outputs=(--output "$DB"); [ -n "$NEW_ENGINE" ] || input_outputs=(--output "$INDEX" --output "$DB")
# What a restore killed midway, or a crash between the moves below, left behind. Nothing reads it
# back, no other run holds STATE/.lock, and restore refuses every later run while it is there.
discard_input "$WORK/handoff"
if stage_hit inputs --input "$WORK/input-identity.json"; then
  echo "input: retained index and database content verified"
elif [ -z "$NEW_ENGINE" ] && "$CONTROL_PYTHON" "$HERE/input_handoff.py" restore --cache "$STATE/input-cache" --tag "$TAG" \
    --provenance "$provenance" --out "$WORK/handoff"; then
  discard_input "$WORK/index"; discard_input "$DB"
  mv "$WORK/handoff/index" "$WORK/index"; mv "$WORK/handoff/seforim.db" "$DB"; rmdir "$WORK/handoff"
  stage_seal inputs --input "$WORK/input-identity.json" "${input_outputs[@]}"
else
discard_input "$WORK/index"; discard_input "$DB"
# Each download is admitted with what it expands to: the parts are deleted after expansion.
index_bytes=$(prov .indexUncompressedBytes); db_bytes=$(prov .seforimDbUncompressedBytes)
[[ "$index_bytes" =~ ^[0-9]+$ ]] && [[ "$db_bytes" =~ ^[0-9]+$ ]] \
  || die "the index provenance states no indexUncompressedBytes/seforimDbUncompressedBytes: the input download cannot be admitted"
if [ -z "$NEW_ENGINE" ]; then
# The parts' paths in an array, never split on whitespace: --state and --work may hold any character.
parts=()
if [ -z "$manifest" ]; then
  parts=("$WORK/dl/$ARCHIVE")
  index_zst=$(asset_bytes "$ARCHIVE") || die "the release publishes no size of $ARCHIVE"
  need_free_space "$WORK" "$((index_zst + index_bytes))" "the download of $TAG's index"
  fetch "$ARCHIVE"
else
  while IFS= read -r part; do
    echo "$part" | grep -Eqx 'otzaria-library-index\.tar\.zst\.part-[0-9]+' || die "the index manifest names an unexpected part '$part'"
    parts+=("$WORK/dl/$part")
  done < <(jq -r '.parts[].name' "$manifest")
  [ "${#parts[@]}" -gt 0 ] || die "the index manifest lists no parts"
  index_zst=$(asset_bytes "${parts[@]##*/}") || die "the release publishes no size of every index part"
  need_free_space "$WORK" "$((index_zst + index_bytes))" "the download of $TAG's index"
  for part in "${parts[@]}"; do fetch "${part##*/}"; done
fi
unpack_args=(); for part in "${parts[@]}"; do unpack_args+=(--input "$part"); done
[ -z "$manifest" ] || unpack_args+=(--manifest "$manifest")
measure index-expand "$CONTROL_PYTHON" "$HERE/artifact_io.py" unpack "${unpack_args[@]}" --sha256 "$archive_sha" --tar --zstd "$ZSTD" --out "$WORK/index"
rm -f "${parts[@]}"
INDEX=$WORK/index/index
[ -f "$INDEX/meta.json" ] || die "the archive holds no index/meta.json"
echo "index: $(du -sh "$INDEX" | cut -f1), $(jq -r .searchEngineVersion "$WORK/dl/otzaria-library-index.provenance.json") engine"
fi
# The DB the provenance named, held to that digest: the planner and the validator read official
# books' line text from it (index schema 5), as the application does.
DB=$WORK/seforim.db
db_manifest=""
# The archive the release build kept on this machine: input_cache.py hands out only these bytes.
if timeout --kill-after=5 180 "$CONTROL_PYTHON" "$HERE/../input_cache.py" lookup --sha256 "$db_sha" --dest "$WORK/dl/$db_name"; then
  db_parts=("$WORK/dl/$db_name")
  need_free_space "$WORK" "$db_bytes" "the expansion of $TAG's database"
elif [ -n "$(printf '%s' "$db" | jq -r '.manifest // empty')" ]; then
  db_manifest="$WORK/dl/$db_name.manifest.json"
  db_parts=()
  while IFS= read -r part; do
    case "$part" in "$db_name".part-*) ;; *) die "$db_name.manifest.json names an unexpected part '$part'" ;; esac
    echo "${part#"$db_name".part-}" | grep -Eqx '[0-9]+' || die "$db_name.manifest.json names an unexpected part '$part'"
    db_parts+=("$WORK/dl/$part")
  done < <(jq -r '.parts[].name' "$db_manifest")
  [ "${#db_parts[@]}" -gt 0 ] || die "$db_name.manifest.json lists no parts"
  db_zst=$(asset_bytes "${db_parts[@]##*/}") || die "the release publishes no size of every $db_name part"
  need_free_space "$WORK" "$((db_zst + db_bytes))" "the download of $TAG's database"
  for part in "${db_parts[@]}"; do fetch "${part##*/}"; done
else
  db_parts=("$WORK/dl/$db_name")
  db_zst=$(asset_bytes "$db_name") || die "the release publishes no size of $db_name"
  need_free_space "$WORK" "$((db_zst + db_bytes))" "the download of $TAG's database"
  fetch "$db_name"
fi
unpack_args=(); for part in "${db_parts[@]}"; do unpack_args+=(--input "$part"); done
[ -z "$db_manifest" ] || unpack_args+=(--manifest "$db_manifest")
measure database-expand "$CONTROL_PYTHON" "$HERE/artifact_io.py" unpack "${unpack_args[@]}" --sha256 "$db_sha" --zstd "$ZSTD" --out "$DB" || die "could not expand $db_name"
rm -f "${db_parts[@]}"
[ -s "$DB" ] || die "$db_name expanded to nothing"
echo "database: $db_name, $(du -sh "$DB" | cut -f1)"
stage_seal inputs --input "$WORK/input-identity.json" "${input_outputs[@]}"
fi
if [ -n "$COMPLETE_NOTES" ]; then
  # The released index supplies canonical book metadata/order only. Its old note
  # provenance cannot certify recipe 4: reconstruct all line text from this DB.
  "$BUILD_INDEX" --source-index "$INDEX" --seforim-db "$DB" \
    --out "$WORK/complete-notes-index" --library-version "$VERSION" \
    | tee "$WORK/complete-notes-index.log"
  INDEX=$WORK/complete-notes-index
  jq -e '.semantic_projection_version == 1' "$INDEX/otzaria_index_meta.json" >/dev/null \
    || die "the rebuilt candidate index lacks semantic note provenance"
fi
endgroup

else
  RELEASE_JSON=$WORK/library-release.json
  CREATED=$(jq -r .published_at "$RELEASE_JSON")
  INDEX=$WORK/index/index; DB=$WORK/seforim.db
  [ -z "$COMPLETE_NOTES" ] || INDEX=$WORK/complete-notes-index
  echo "resume: retained database, index and verified plan; no download or replanning"
  "$CONTROL_PYTHON" "$HERE/pipeline_state.py" context --out "$WORK/input-identity.json" --value "tag=$TAG" \
    --file "$WORK/dl/otzaria-library-index.provenance.json" --file "$INDEX" --file "$DB"
  endgroup
fi
source_catalog

no_delta() { echo "::warning::$RELEASE_TAG is published as a base alone, with no delta: $*"; }

family_of() {  # <ledger dir> <prefix>: the library version of the family's release it was published with, or nothing
  jq -r --arg p "$2-" '.published // "" | select(startswith($p)) | ltrimstr($p)
    | select(test("^v[0-9]+-[0-9]{14}$")) | ltrimstr("v") | split("-")[0]' "$1/published.json" 2>/dev/null || true
}

family_ledger() {  # <prefix>: FOUND, the ledger the family's newest publish persisted here, or ""
  local dir v best=-1
  FOUND=""
  for dir in "$LEDGERS"/*/; do
    dir=${dir%/}
    [[ ${dir##*/} =~ ^[0-9a-f]{8}$ ]] || continue
    v=$(family_of "$dir" "$1")
    if [ -n "$v" ] && [ "$v" -gt "$best" ]; then FOUND=$dir; best=$v; fi
  done
}

same_threshold() {  # <a> <b>: both none, or the same number
  if [ -z "$1" ] || [ -z "$2" ]; then [ -z "$1$2" ]; return; fi
  awk -v a="$1" -v b="$2" 'BEGIN { exit !(a + 0 == b + 0) }'
}

restore_ledger() {  # <prefix> <library tag>: the ledger backed up with that release, into $LEDGERS, and its rotation
  local d=$FW/restore archive id8 r incremental=()
  rm -rf "$d"; mkdir -p "$d/x"
  if "$GH" release download "$LEDGER_BACKUPS-$2" --repo "$REPO" --dir "$d" --pattern "$1-*.ledger-manifest.json" >/dev/null 2>&1; then
    incremental=("$d/$1-"*.ledger-manifest.json)
    [ "${#incremental[@]}" -eq 1 ] && [ -f "${incremental[0]}" ] || return 1
    id8=${incremental[0]%.ledger-manifest.json}; id8=${id8##*-}
    [[ $id8 =~ ^[0-9a-f]{8}$ ]] && [ ! -e "$LEDGERS/$id8" ] || return 1
    measure ledger-restore "$CONTROL_PYTHON" "$HERE/ledger_backup.py" restore --manifest "${incremental[0]}" \
      --repository "$REPO" --gh "$GH" --zstd "$ZSTD" --out "$d/x/$id8" --result "$d/restore-result.json" || return 1
    # New backups keep the base state stable while a best-effort delta changes
    # published.json. A restored runner can safely start from that exact base.
    [ -f "$d/x/$id8/published.json" ] || cp "$d/x/$id8/base-state.json" "$d/x/$id8/published.json" || return 1
    cp "${incremental[0]}" "$d/x/$id8/backup-manifest.json" || return 1
  else
  # Compatibility with pre-incremental backups; never require migration first.
  "$GH" release download "$LEDGER_BACKUPS-$2" --repo "$REPO" --dir "$d" --pattern "$1.ledger-*.tar.zst" >/dev/null 2>&1 || return 1
  archive=("$d"/*.tar.zst)
  [ "${#archive[@]}" -eq 1 ] && [ -f "${archive[0]}" ] || return 1
  id8=${archive[0]##*.ledger-}; id8=${id8%%-*}
  [[ $id8 =~ ^[0-9a-f]{8}$ ]] && [ ! -e "$LEDGERS/$id8" ] || return 1
  "$ZSTD" -dc < "${archive[0]}" > "$d/ledger.tar" || return 1
  # Only <id8>/ and the regular files directly in it: no link, device, or path out of the ledger.
  tar -tvf "$d/ledger.tar" > "$d/listing" && tar -tf "$d/ledger.tar" > "$d/names" || return 1
  grep -qv '^[-d]' "$d/listing" && return 1
  grep -Evxq "$id8/?|$id8/[^/]+" "$d/names" && return 1
  tar -xf "$d/ledger.tar" -C "$d/x" --no-same-owner --no-same-permissions || return 1
  fi
  mkdir -p "$LEDGERS" && mv "$d/x/$id8" "$LEDGERS/$id8" || return 1
  echo "ledger: restored $LEDGERS/$id8 from $LEDGER_BACKUPS-$2"
  # The rotation this runner had fitted, when the backup holds one for this warehouse
  if [ ! -f "$ROTATION_KEPT" ] \
    && "$GH" release download "$LEDGER_BACKUPS-$2" --repo "$REPO" --dir "$d" --pattern "$1.rotation-$ROTATION_KEY-*.bin" >/dev/null 2>&1; then
    for r in "$d/$1.rotation-$ROTATION_KEY-"*.bin; do
      [ "$(sha256sum < "$r" | cut -c1-16)" = "$(basename "$r" .bin | sed 's/.*-//')" ] || continue
      mkdir -p "${ROTATION_KEPT%/*}" && cp "$r" "$ROTATION_KEPT" && echo "rotation: restored $ROTATION_KEPT"
    done
  fi
  rm -rf "$d"
}

previous_base() {  # PREV_RELEASE: the assembled base of $PREV_TAG, kept beside its ledger or downloaded
  local d=$FW/previous manifest sha parts=() f
  if [ "$(jq -r '"\(.kind)-\(.toLibraryVersion)"' "$PREV/release/release.json" 2>/dev/null)" = "base-$PV" ] \
    && [ -f "$PREV/release/segment.oxv" ]; then
    PREV_RELEASE=$PREV/release; return 0
  fi
  manifest=$(jq -r '.manifest // empty' "$PREV/published.json"); sha=$(jq -r '.manifest_sha256 // empty' "$PREV/published.json")
  rm -rf "$d"; mkdir -p "$d"
  # As a device installs it: the manifest held to the digest published with it, then its files.
  "$GH" release download "$PREV_TAG" --repo "$REPO" --dir "$d" --pattern "$manifest" || return 1
  [ "$(sha256sum < "$d/$manifest" | cut -d' ' -f1)" = "$sha" ] || return 1
  # Its parts (at most capacity.compression_bound of the segment) and the segment exist together.
  local segment_bytes
  segment_bytes=$(jq -er '.segment.size | select(type == "number" and . >= 0 and floor == .)' "$d/$manifest") \
    || die "$PREV_TAG's manifest states no segment size: its base download cannot be admitted"
  need_free_space "$FW" "$(( segment_bytes + segment_bytes + (segment_bytes + 127) / 128 + 16 * 1048576 ))" "the base of $PREV_TAG"
  while IFS= read -r f; do
    echo "$f" | grep -Eqx 'otzaria-vectors-[0-9a-f]{8}-v[0-9]+-base\.oxv\.zst(\.part-[0-9]+)?' || return 1
    "$GH" release download "$PREV_TAG" --repo "$REPO" --dir "$d" --pattern "$f" || return 1
    parts+=("$d/$f")
  done < <(jq -r '.files[].file' "$d/$manifest")
  [ "${#parts[@]}" -gt 0 ] || return 1
  jq -r '.files[] | "\(.sha256)  \(.file)"' "$d/$manifest" | (cd "$d" && sha256sum -c --quiet -) || return 1
  cat "${parts[@]}" | "$ZSTD" -dc > "$d/segment.oxv" || return 1
  rm -f "${parts[@]}"
  [ "$(sha256sum < "$d/segment.oxv" | cut -d' ' -f1)" = "$(jq -r .segment.sha256 "$d/$manifest")" ] || return 1
  mv "$d/$manifest" "$d/release.json"
  PREV_RELEASE=$d
}

# PREV, PV, PREV_TAG and PREV_RELEASE of the chain a delta extends, and CHAIN, the releases a
# device that chained onto it holds; or none of them, and why. Returns 0 either way: an
# unexpected failure stops the build.
previous_chain() {  # <prefix> <codec> <alias threshold>
  local prefix=$1 tags latest pv ledger i
  tags=$("$CONTROL_PYTHON" "$HERE/release_transport.py" tags --repo "$REPO" --gh "$GH") \
    || { no_delta "the published releases could not be listed"; return 0; }
  latest=$(printf '%s\n' "$tags" | awk -v p="$prefix-" 'index($0, p) == 1 { print substr($0, length(p) + 1) }' \
    | { grep -Ex 'v[0-9]+-[0-9]{14}' || true; } | { grep -vxF "$TAG" || true; } | sort -V | tail -n1)
  [ -n "$latest" ] || { no_delta "no $prefix release is published yet"; return 0; }
  family_ledger "$prefix"
  if [ -z "$FOUND" ]; then
    restore_ledger "$prefix" "$latest" || { no_delta "no ledger of $prefix here, and none backed up in $LEDGER_BACKUPS-$latest"; return 0; }
    family_ledger "$prefix"
  fi
  ledger=$FOUND
  pub() { jq -r "$1 // empty" "$ledger/published.json"; }
  [ "$(pub .published)" = "$prefix-$latest" ] \
    || { no_delta "the ledger here is $(pub .published)'s, and the release published last is $prefix-$latest"; return 0; }
  pv=${latest#v}; pv=${pv%%-*}
  [ "$pv" -lt "$VERSION" ] || { no_delta "$prefix-$latest is not of a version before $VERSION"; return 0; }
  [ "$(jq -r '.library_version // empty' "$ledger/ledger-v$pv.manifest.json" 2>/dev/null)" = "$pv" ] \
    || { no_delta "$ledger holds no ledger of v$pv"; return 0; }
  [ "$(jq -r '.passage_package.checksum // empty' "$ledger/ledger-v$pv.manifest.json")" = "$PASSAGE_PACKAGE_CHECKSUM" ] \
    || { no_delta "the ledger's passages were embedded with another package"; return 0; }
  [ "$(pub .codec)" = "$2" ] || { no_delta "the ledger is in codec '$(pub .codec)', and this family's is $2"; return 0; }
  same_threshold "$(pub .alias_threshold)" "$3" \
    || { no_delta "the ledger shares short lines' vectors at '$(pub .alias_threshold)', and this family at '$3'"; return 0; }
  [ -n "$(pub .plan_identity_sha256)" ] || { no_delta "the ledger records no identity"; return 0; }
  PREV=$ledger; PV=$pv; PREV_TAG=$prefix-$latest
  if ! previous_base; then
    PREV=""; no_delta "the base of $PREV_TAG could not be had to validate the delta on"; return 0
  fi
  # A device that installed an older base and the deltas after it: the chain kept beside the ledger
  CHAIN=(); CHAIN_FROM=""
  if [ -f "$PREV/chain/base/release.json" ]; then
    CHAIN=("$PREV/chain/base"); i=1; CHAIN_FROM=$(jq -r .toLibraryVersion "$PREV/chain/base/release.json")
    while [ -f "$PREV/chain/delta-$i/release.json" ]; do CHAIN+=("$PREV/chain/delta-$i"); i=$((i + 1)); done
  fi
  echo "a delta from $PREV_TAG: ledger $PREV, its base $PREV_RELEASE${CHAIN[0]:+, and a chain of ${#CHAIN[@]} release(s) before it}"
}

epoch_rotation() {  # <name>: ROTATION, the rot192-i8i4 epoch a new base of the family starts, and ROTATION_FITTED
  local entry pinned="" printed
  for entry in ${ROTATIONS:-}; do [ "${entry%%=*}" != "$1" ] || pinned=${entry#*=}; done
  ROTATION_FITTED=""
  if [ -n "$pinned" ]; then
    ROTATION=$HERE/rotation/$1.bin
    [ "$(sha256sum < "$ROTATION" | cut -d' ' -f1)" = "$pinned" ] || die "$ROTATION is not the rotation ROTATIONS pins ($pinned)"
  elif [ -f "$ROTATION_KEPT" ]; then
    ROTATION=$ROTATION_KEPT; ROTATION_FITTED=1
    echo "rotation: the one fitted here before on this warehouse, $ROTATION"
  else
    ROTATION=$FW/rotation.bin; ROTATION_FITTED=1
    if stage_hit rotation --input "$PLAN/plan-manifest.json"; then
      echo "rotation: retained fitted epoch verified, $ROTATION"
      return 0
    fi
    preserve_output "$ROTATION"
    preserve_output "$FW/fit-rotation.log"
    measure fit-rotation "$CLI" fit-rotation --warehouse "$WAREHOUSE" --out "$ROTATION" | tee "$FW/fit-rotation.log"
    printed=$(sed -n 's/^Epoch SHA-256: *\([0-9a-f]\{64\}\)$/\1/p' "$FW/fit-rotation.log")
    [ -n "$printed" ] || die "fit-rotation printed no epoch SHA-256"
    [ "$(sha256sum < "$ROTATION" | cut -d' ' -f1)" = "$printed" ] || die "fit-rotation wrote no rotation that hashes to the epoch it printed"
    stage_seal rotation --input "$PLAN/plan-manifest.json" --output "$ROTATION" --output "$FW/fit-rotation.log"
  fi
}

make_plan() {  # $FW/plan, split against the warehouse and, with one, against $PREV
  # The plugin's export_semantic_plan (PLUGIN_REV): the recipe comes from the model's
  # chunking_identity, PDF lines are left out, and keys are recomputed from the text of a
  # schema 4 index (held to its chunkKey column on schema 5).
  # For the new engine, the engine's own build-plan, from the database alone.
  local planner=("$BUILD_PLAN") planner_options=(--threads "$VECTOR_THREADS")
  if [ -z "$NEW_ENGINE" ]; then
    planner=("$EXPORT" --index "$INDEX")
    planner_options=(--plan-cache "$STATE/plan-cache" --source-cache "$STATE/source-cache" --source-catalog "$SOURCE_CATALOG"
      --source-catalog-sha256 "$SOURCE_CATALOG_SHA" --metrics "$FW/plan-metrics.json")
  fi
  local split=(--warehouse "$WAREHOUSE")
  if [ -n "$FRESH" ]; then split=(); echo "no warehouse yet at $WAREHOUSE: every text is planned"; fi
  [ -z "$PREV" ] || split+=(--previous-ledger "$PREV")
  if [ -z "$LEGACY_RESUME" ] && ! { stage_hit plan --input "$WORK/input-identity.json" --input "$FW/previous-decision.json" \
      && "$CONTROL_PYTHON" "$HERE/pipeline_state.py" warehouse-extends --baseline "$FW/plan-warehouse.json" --current "$WAREHOUSE/warehouse.json"; }; then
    # A codec/validator change does not invalidate passage embeddings. Keep the
    # old embedding identity across failed replans and compare the exact new
    # text/model/package contract before deciding whether to archive its shards.
    if [ ! -f "$FW/shards-plan-manifest.json" ] && [ -f "$FW/plan/embed-manifest.json" ]; then
      cp "$FW/plan/embed-manifest.json" "$FW/shards-plan-manifest.json"
    fi
    [ ! -d "$FW/plan" ] || preserve_output "$FW/plan"
    if [ -f "$WAREHOUSE/warehouse.json" ]; then cp "$WAREHOUSE/warehouse.json" "$FW/plan-warehouse.json"
    else echo '{"empty":true}' > "$FW/plan-warehouse.json"; fi
    measure plan "${planner[@]}" --seforim-db "$DB" --library-version "$VERSION" --release-tag "$TAG" \
      --model "$FAMILY" --passage-quantization "$PASSAGE_QUANTIZATION" "${planner_options[@]}" \
      ${split[@]+"${split[@]}"} --created-at "$CREATED" --out "$FW/plan" | tee "$FW/plan.log"
    if [ -f "$FW/shards-plan-manifest.json" ]; then
      local old_embedding new_embedding
      old_embedding=$(jq -cS '{model,passage_package,records,plan_sha256}' "$FW/shards-plan-manifest.json")
      new_embedding=$(jq -cS '{model,passage_package,records,plan_sha256}' "$FW/plan/embed-manifest.json")
      if [ "$old_embedding" != "$new_embedding" ]; then
        preserve_output "$FW/shards"; mkdir -p "$FW/shards"
        rm "$FW/shards-plan-manifest.json"
      else echo "plan change preserves the exact embedding identity; retain and reverify existing shards"; fi
    fi
    PLAN_NEW=1
  elif [ -n "$LEGACY_RESUME" ]; then
    echo '{"empty":true}' > "$FW/plan-warehouse.json"
    PLAN_NEW=1
  fi
  PLAN=${RETAINED_PLAN:-$FW/plan}
  jq -e '.format == "otzaria-vector-plan" and .version == 1' "$PLAN/plan-manifest.json" >/dev/null || die "the plan is not an otzaria-vector-plan version 1"
  [ "$(jq -r .library_release_tag "$PLAN/plan-manifest.json")" = "$TAG" ] || die "the plan was made for another release"
  [ "$(jq -r .parity.mismatches "$PLAN/plan-manifest.json")" = 0 ] || die "the planner's key parity (G2) failed"
  [ "$(jq -r .passage_package.checksum "$PLAN/embed-manifest.json")" = "$PASSAGE_PACKAGE_CHECKSUM" ] || die "the plan names another passage package"
  [ -z "$PREV" ] || [ "$(jq -r '.previous.library_version // empty' "$PLAN/plan-manifest.json")" = "$PV" ] \
    || die "the plan is not split against the ledger of v$PV"
  PLAN_IDENTITY=$(jq -cS .identity "$PLAN/plan-manifest.json" | sha256sum | cut -d' ' -f1)
  if [ -n "$NEW_ENGINE" ]; then
    "${IDENTITY[@]}" --model "$FAMILY" --passage-quantization "$PASSAGE_QUANTIZATION" > "$FW/identity.json"
    [ "$(jq -cS .identity "$FW/identity.json" | sha256sum | cut -d' ' -f1)" = "$PLAN_IDENTITY" ] \
      || die "build-plan wrote another identity than plan_identity.py, which was held to the released application"
    echo "G2 does not apply: that engine's index holds no key to hold the plan to"
  fi
  TO_EMBED=$(jq -r .records "$PLAN/embed-manifest.json")
  jq -c .counts "$PLAN/plan-manifest.json"
  echo "to embed: $TO_EMBED"
}

release_files() {  # <release dir> <log>: STEM, DATA and MANIFEST_SHA of its published files, in $FW/files
  local rel=$1/release.json size f
  STEM=$(jq -r '"otzaria-vectors-\(.identityDigest[0:8])-" + if .kind == "delta"
    then "v\(.fromLibraryVersion)-v\(.toLibraryVersion)" else "v\(.toLibraryVersion)-base" end' "$rel")
  echo "$STEM" | grep -Eqx 'otzaria-vectors-[0-9a-f]{8}-v[0-9]+-(base|v[0-9]+)' || die "$rel states no identity digest or versions"
  local package_stage=package-${1##*/}
  if ! stage_hit "$package_stage" --input "$rel"; then
    for f in "$FW/files/$STEM.oxv.zst"* "$FW/files/$STEM.manifest.json"; do preserve_output "$f"; done
    capacity package
    measure "$package_stage" "$CONTROL_PYTHON" "$HERE/artifact_io.py" pack --source "$1/segment.oxv" \
      --out "$FW/files/$STEM.oxv.zst" --limit "$PART_SIZE" --zstd "$ZSTD" \
      --threads "${VECTORS_COMPRESS_THREADS:-2}" --level "${VECTORS_COMPRESS_LEVEL:-10}" \
      --receipt "$FW/$package_stage.json"
  fi
  DATA=()
  while IFS= read -r -d '' f; do DATA+=("$f"); done < <(find "$FW/files" -maxdepth 1 -name "$STEM.oxv.zst*" -print0 | sort -z)
  local file_args=()
  for f in "${DATA[@]}"; do file_args+=(--files "$f"); done
  if [ ! -f "$FW/files/$STEM.manifest.json" ]; then
    measure release-files "$CLI" release-files --release "$rel" --compression zstd "${file_args[@]}" --out "$FW/files/$STEM.manifest.json" | tee "$FW/$2"
    MANIFEST_SHA=$(sed -n 's/^Manifest SHA-256 \([0-9a-f]\{64\}\)$/\1/p' "$FW/$2" | tail -n1)
    [ -n "$MANIFEST_SHA" ] || die "release-files printed no manifest SHA-256"
    [ "$(sha256sum < "$FW/files/$STEM.manifest.json" | cut -d' ' -f1)" = "$MANIFEST_SHA" ] || die "the manifest written is not the one release-files names"
    local outputs=(--output "$FW/files/$STEM.manifest.json")
    for f in "${DATA[@]}"; do outputs+=(--output "$f"); done
    stage_seal "$package_stage" --input "$rel" "${outputs[@]}"
  else MANIFEST_SHA=$(sha256sum < "$FW/files/$STEM.manifest.json" | cut -d' ' -f1); fi
  echo "manifest $STEM.manifest.json sha256 $MANIFEST_SHA; data: ${#DATA[@]} file(s)"
}

publish() {  # <release tag> <title> <notes file> <prerelease> <file>...: a draft first, published once it holds exactly the files
  local tag=$1 title=$2 notes=$3 prerelease=$4 f files=()
  shift 4
  for f in "$@"; do files+=(--file "$f"); done
  measure publish "$CONTROL_PYTHON" "$HERE/release_transport.py" publish --recover-empty-draft --repo "$REPO" --gh "$GH" \
    --tag "$tag" --title "$title" --target "$TARGET" --prerelease "$prerelease" --notes "$notes" \
    --receipt "$FW/publication-$tag.json" --metrics "$METRICS" "${files[@]}"
}
publish_failed() { echo "::${PUBLISH_LEVEL:-error}::$*"; exit 1; }

prune_family_ledgers() {  # <prefix> <ledger kept>: the family's ledgers of earlier epochs go
  local dir
  for dir in "$LEDGERS"/*/; do
    dir=${dir%/}
    [[ ${dir##*/} =~ ^[0-9a-f]{8}$ ]] || continue
    [ "$dir" != "$2" ] || continue
    if [ -n "$(family_of "$dir" "$1")" ]; then rm -rf "$dir"; echo "ledger: $dir, an earlier epoch of $1, removed"; fi
  done
}

chain_quantizer() {  # chain, the releases of the chain this delta extends, and kept, the index whose quantizer it has: its base's, the first of the device's chain, or the last retrain's since that base, of version newest
  local from q m
  chain=("${CHAIN[@]+${CHAIN[@]}}")
  [ "${#chain[@]}" -gt 0 ] && [ -n "${chain[0]}" ] || chain=("$PREV_RELEASE")
  from=$(jq -r .toLibraryVersion "${chain[0]}/release.json")
  kept=$IVF_KEPT/$name/v$from.ivf.faiss; newest=-1
  for q in "$IVF_KEPT/$name"/*.quantizer.ivf.json; do
    [ -f "$q" ] || continue
    m=$(jq -r .segment.to_library_version "$q")
    if [ "$m" -ge "$from" ] && [ "$m" -le "$PV" ] && [ "$m" -gt "$newest" ]; then newest=$m; kept=${q%.json}.faiss; fi
  done
}

release_keyed() {  # the keyed layout of the release (and delta) in $FW/keyed/files: the IVF index's parts and manifest, the key file and key delta; built and checked, not published yet
  local dir=$FW/keyed keys=$WORK/keys/${SIDECAR_REV:0:8}/v$VERSION.olk kept="" previous="" best=0 v f
  for f in "$KEYS"/v*.olk; do
    v=${f##*/v}; v=${v%.olk}
    if [[ "$v" =~ ^[0-9]+$ ]] && [ "$v" -lt "$VERSION" ] && [ "$v" -gt "$best" ]; then best=$v; previous=$f; fi
  done
  if [ ! -f "$keys" ] || ! "$KEY_DELTA" verify "$keys"; then
    mkdir -p "${keys%/*}"
    measure keys "$BUILD_PLAN" --keys-only --seforim-db "$DB" --library-version "$VERSION" --keys "$keys.next" \
      ${previous:+--previous-keys "$previous"}
    "$KEY_DELTA" verify "$keys.next"
    mv "$keys.next" "$keys"
  fi
  # A published keyed release is never rebuilt: a new build would differ (createdAt) from what devices hold
  if [ -f "$FW/publication-$RELEASE_TAG.json" ] && [ "$(jq -r .published "$FW/publication-$RELEASE_TAG.json")" = true ] \
     && [ -f "$dir/files/$STEM.manifest.json" ]; then
    echo "keyed: $RELEASE_TAG is published; its keyed layout is kept as built"
    return 0
  fi
  local chain=() newest
  [ -z "$DELTA" ] || chain_quantizer
  # An upload cut off midway left a draft of exactly these files, and a second build would differ from it
  local built=(--input "$FW/release/release.json" --input "$keys") outputs
  if [ -n "$DELTA" ]; then
    built+=(--input "$FW/delta/release.json")
    for f in "$kept" "$IVF_KEPT/$name/v$PV.ivf.faiss" "$KEYS/v$PV.olk" "$KEYS/v$PV.oka"; do [ ! -f "$f" ] || built+=(--input "$f"); done
  fi
  if stage_hit keyed "${built[@]}"; then return 0; fi
  rm -rf "$dir"
  # At most a device set (a segment, gone before the IVF), then the IVF index and its parts
  need_free_space "$FW" "$((2 * $(stat -c %s "$FW/release/segment.oxv")))" "the keyed layout of $RELEASE_TAG"
  mkdir -p "$dir/base" "$dir/files"
  ln -f "$keys" "$dir/files/keys.olk"
  key_extras "$dir/files/keys.oka" "$FW/release"   # a device that installs the base alone
  ln -f "$FW/release/segment.oxv" "$FW/release/release.json" "$dir/base/"
  # While a chain is open, its bases and deltas share the chain's quantizer (the engine installs a
  # delta only on its set's quantizer), so a device on any base of the chain takes the next delta.
  # When the chain's lists ask for a retrain, it ships in this delta and this base takes its quantizer.
  # A fresh quantizer starts a new chain: the family's first keyed base, or a new epoch.
  local on_chain=""
  if [ -n "$DELTA" ] && [ -f "$kept" ] && [ -f "$IVF_KEPT/$name/v$PV.ivf.faiss" ] && [ -f "$KEYS/v$PV.olk" ] && [ -f "$KEYS/v$PV.oka" ]; then
    mkdir "$dir/delta"
    ln -f "$FW/delta/segment.oxv" "$FW/delta/release.json" "$dir/delta/"
    measure ivf-delta "$PY" "$IVF_TOOLS/build_ivf.py" --segment "$dir/delta/segment.oxv" --warehouse "$WAREHOUSE" \
      --base-index "$kept" --threads "$VECTOR_THREADS"
    on_chain=$kept
    "$CLI" release-ivf --release "$dir/delta/release.json" --index "$dir/delta/segment.ivf.faiss" --out "$dir/delta/release.ivf.json"
    "$PY" "$HERE/ivf_check.py" "$dir/delta/segment.ivf.faiss" | tee "$dir/delta/check.json"
    keyed_files "$dir/delta" "$DELTA_STEM"
    "$KEY_DELTA" delta "$KEYS/v$PV.olk" "$keys" "$dir/files/keys.kdelta"
    "$KEY_DELTA" apply "$KEYS/v$PV.olk" "$dir/files/keys.kdelta" "$dir/applied.olk"   # as a device applies it
    cmp -s "$dir/applied.olk" "$keys" || die "the key delta from v$PV does not rebuild the key file of v$VERSION"
    rm -f "$dir/applied.olk"
    # From the extras every device of v$PV holds (its base's, kept here) to this base's: a device that
    # takes the delta holds what one that installs the base does, and the next delta applies to both
    "$KEY_DELTA" extras-delta "$KEYS/v$PV.oka" "$dir/files/keys.oka" "$dir/files/keys.okadelta"
    # The lists of v$PV's whole set on the chain's quantizer (a retrain's quantizer holds no vectors), then this delta's
    "$PY" "$IVF_TOOLS/retrain_ivf.py" check "$IVF_KEPT/$name/v$PV.ivf.faiss" "$dir/delta/segment.ivf.faiss" | tee "$dir/balance.json"
    if retrain_asked; then
      # The retrain of v$VERSION ships in its delta; this base, and the chain's later deltas, take its quantizer
      local segments=() r
      for r in "${chain[@]}" "$FW/delta"; do segments+=("$r/segment.oxv"); done
      measure ivf-retrain "$PY" "$IVF_TOOLS/retrain_ivf.py" release --segments "${segments[@]}" --keys "$keys" \
        --extras "$dir/files/keys.oka" --index "$kept" --warehouse "$WAREHOUSE" --out-dir "$dir/retrain" \
        --threads "$VECTOR_THREADS" --created-at "$CREATED"
      "$PY" "$HERE/ivf_check.py" --retrain "$dir/retrain" --keys "$keys" | tee "$dir/retrain/check.json"
      r=$(find "$dir/retrain" -maxdepth 1 -name '*.retrain.json' -printf '%f\n')
      [ -n "$r" ] && [ "$(echo "$r" | wc -l)" -eq 1 ] || die "the retrain of v$VERSION wrote no single manifest"
      r=${r%.retrain.json}
      for f in retrain.json centroids.f32 assign.u16; do ln -f "$dir/retrain/$r.$f" "$dir/files/$r.$f"; done
      on_chain=$dir/retrain/$r.quantizer.ivf.faiss
      echo "keyed: the chain's lists ask for a retrain; $r ships in the delta of v$VERSION"
    fi
  fi
  if [ -n "$on_chain" ]; then
    measure ivf-base "$PY" "$IVF_TOOLS/build_ivf.py" --segment "$dir/base/segment.oxv" --warehouse "$WAREHOUSE" \
      --base-index "$on_chain" --threads "$VECTOR_THREADS"
  else
    measure ivf-base "$PY" "$IVF_TOOLS/build_ivf.py" --segment "$dir/base/segment.oxv" --warehouse "$WAREHOUSE" \
      --no-residual --threads "$VECTOR_THREADS"
  fi
  "$CLI" release-ivf --release "$dir/base/release.json" --index "$dir/base/segment.ivf.faiss" --out "$dir/base/release.ivf.json"
  "$PY" "$HERE/ivf_check.py" "$dir/base/segment.ivf.faiss" | tee "$dir/base/check.json"
  keyed_files "$dir/base" "$STEM"
  [ -n "$on_chain" ] || "$PY" "$IVF_TOOLS/retrain_ivf.py" check "$dir/base/segment.ivf.faiss" | tee "$dir/balance.json"
  # A dry run makes a retrain release of the base, to check the tool
  if [ "$MODE" = dry-run ]; then
    measure ivf-retrain "$PY" "$IVF_TOOLS/retrain_ivf.py" release --segments "$dir/base/segment.oxv" --keys "$keys" \
      --extras "$dir/files/keys.oka" --index "$dir/base/segment.ivf.faiss" --warehouse "$WAREHOUSE" --out-dir "$dir/retrain" \
      --threads "$VECTOR_THREADS" --created-at "$CREATED"
    "$PY" "$HERE/ivf_check.py" --retrain "$dir/retrain" --keys "$keys" | tee "$dir/retrain/check.json"
  fi
  outputs=(--output "$dir/files" --output "$dir/base/segment.ivf.faiss" --output "$dir/base/segment.ivf.json")
  [ ! -d "$dir/retrain" ] || outputs+=(--output "$dir/retrain")
  stage_seal keyed "${built[@]}" "${outputs[@]}"
  echo "keyed: segment $(stat -c %s "$FW/release/segment.oxv") B kept on the server; index $(stat -c %s "$dir/base/segment.ivf.faiss") B;" \
    "published: $(cd "$dir/files" && find . -maxdepth 1 -type f -printf '%f %s B, ' | sort)"
}

key_extras() {  # <out> <release dir>...: the key extras of the set a device holds after installing the releases, oldest first; VERSION its library version
  local set=$FW/keyed/set
  rm -rf "$set"
  "$KEY_DELTA" simulate-device "$set" "${@:2}"
  "$KEY_DELTA" extras --set "$set" --version "$VERSION" --out "$1"
  rm -rf "$set"
}

keep_file() {  # <built file> <kept file>: a second name for the finished file, or a copy on another filesystem
  [ ! "$1" -ef "$2" ] || return 0   # a resumed run: mv refuses two names of one file
  ln -f "$1" "$2.next" 2>/dev/null || cp --reflink=auto "$1" "$2.next"
  mv -f "$2.next" "$2"
}

keyed_assets() {  # <stem> <base|delta>: a keyed release's assets in upload order, the manifest last (the engine's release_assets.rs)
  local manifest=$FW/keyed/files/$1.manifest.json f
  [ -f "$manifest" ] || { echo "no keyed manifest $1.manifest.json" >&2; return 1; }
  jq -r '.files[].file' "$manifest" | while IFS= read -r f; do echo "$FW/keyed/files/$f"; done
  if jq -e '.ivf.rotation' "$manifest" >/dev/null; then echo "$FW/keyed/files/$1.ivf.rot"; fi
  if [ "$2" = base ]; then printf '%s\n' "$FW/keyed/files/keys.olk" "$FW/keyed/files/keys.oka"
  else printf '%s\n' "$FW/keyed/files/keys.kdelta" "$FW/keyed/files/keys.okadelta"; keyed_retrain; fi
  echo "$manifest"
}
keyed_upload() {  # <base|delta> <stem> <release dir>: KEYED_UPLOAD, the keyed release's assets, its gate reports before the manifest
  local f all=()
  while IFS= read -r f; do all+=("$f"); done < <(keyed_assets "$2" "$1")
  for f in "${all[@]}"; do [ -f "$f" ] || die "the keyed $1 of $name lacks ${f##*/}"; done
  KEYED_UPLOAD=("${all[@]:0:${#all[@]}-1}" "$3/gates.json" "$3/validation.json")
  [ ! -f "$3/validation-chain.json" ] || KEYED_UPLOAD+=("$3/validation-chain.json")
  KEYED_UPLOAD+=("${all[-1]}")
}
keyed_notes() {  # <base|delta>: the key files' SHA-256, which no manifest lists
  local f
  if [ "$1" = base ]; then set -- keys.olk keys.oka
  else set -- keys.kdelta keys.okadelta; while IFS= read -r f; do set -- "$@" "${f##*/}"; done < <(keyed_retrain); fi
  for f in "$@"; do echo; echo "\`$f\`, SHA-256 \`$(sha256sum < "$FW/keyed/files/$f" | cut -d' ' -f1)\`"; done
}
keyed_bytes() { jq '[.files[].size] | add' "$1"; }   # <keyed manifest>: what a device downloads
retrain_asked() { jq -e .retrain "$dir/balance.json" >/dev/null; }   # the chain's lists, after this delta
keyed_retrain() {  # the retrain files a delta carries, in upload order
  local m
  for m in "$FW/keyed/files"/*.retrain.json; do
    [ -f "$m" ] || continue
    printf '%s\n' "$m" "${m%.retrain.json}.centroids.f32" "${m%.retrain.json}.assign.u16"
  done
}
keyed_delta_check() {  # the keyed delta extends this base's identity; a device takes it only at most half the base's download
  local base=$FW/keyed/files/$STEM.manifest.json delta=$FW/keyed/files/$DELTA_STEM.manifest.json
  [ "$(jq -r .identityDigest "$delta")" = "$(jq -r .identityDigest "$base")" ] \
    || die "the keyed delta of $name names another identity than its base"
  local bytes f
  bytes=$(keyed_bytes "$delta")
  while IFS= read -r f; do bytes=$((bytes + $(stat -c %s "$f"))); done < <(keyed_retrain)   # a retrain downloads with it
  echo "keyed: the delta downloads $bytes B, the base $(keyed_bytes "$base") B"
  [ $((2 * bytes)) -le "$(keyed_bytes "$base")" ] \
    || echo "::warning::the keyed delta of $name is past half its base's download: devices take the base"
}
prune_keyed_state() {  # key files and quantizers no later delta extends: all but this version's and its chain base's
  local keep=" $VERSION " f v
  [ ! -f "$LEDGER/chain/base/release.json" ] || keep="$keep$(jq -r .toLibraryVersion "$LEDGER/chain/base/release.json") "
  for f in "$KEYS"/v*.olk "$KEYS"/v*.oka; do
    [ -f "$f" ] || continue; v=${f##*/v}; v=${v%.*}
    [ "$v" = "$VERSION" ] || rm -f "$f"   # the next key delta is made from this version's
  done
  for f in "$IVF_KEPT/$name"/v*.ivf.faiss "$IVF_KEPT/$name"/v*.ivf.json; do
    [ -f "$f" ] || continue; v=${f##*/v}; v=${v%%.*}
    [[ "$keep" == *" $v "* ]] || rm -f "$f"
  done
  # a retrain's quantizer stays while its chain is open: made at or after the chain's base
  local from=$VERSION
  [ ! -f "$LEDGER/chain/base/release.json" ] || from=$(jq -r .toLibraryVersion "$LEDGER/chain/base/release.json")
  for f in "$IVF_KEPT/$name"/*.quantizer.ivf.json; do
    [ -f "$f" ] || continue
    [ "$(jq -r .segment.to_library_version "$f")" -ge "$from" ] || rm -f "$f" "${f%.json}.faiss"
  done
}


keyed_files() {  # <dir> <stem>: the IVF index in <dir>, compressed and split as <stem>.ivf.faiss.zst*, and the manifest listing them
  local parts=() f
  "$CONTROL_PYTHON" "$HERE/artifact_io.py" pack --source "$1/segment.ivf.faiss" --out "$FW/keyed/files/$2.ivf.faiss.zst" \
    --limit "$PART_SIZE" --zstd "$ZSTD" --threads "${VECTORS_COMPRESS_THREADS:-2}" --level "${VECTORS_COMPRESS_LEVEL:-10}" \
    --receipt "$1/pack.json"
  while IFS= read -r -d '' f; do parts+=(--files "$f"); done < <(find "$FW/keyed/files" -maxdepth 1 -name "$2.ivf.faiss.zst*" -print0 | sort -z)
  "$CLI" release-files --release "$1/release.ivf.json" --compression zstd "${parts[@]}" --out "$FW/keyed/files/$2.manifest.json"
}

build_family() {  # <name> <release prefix> <codec, or ""> <alias threshold, or "">: steps 2 to 7 of one family, in a subshell of its own
  local name=$1 prefix=$2 codec=$3 threshold=$4
  local STAGE_SCOPE=$name
  local VECTOR_THREADS=$VECTOR_THREADS
  if [ -n "${PUBLISH_PID:-}" ] && [ "$VECTOR_THREADS" -ge 4 ]; then VECTOR_THREADS=$((VECTOR_THREADS - 2)); fi
  export OTZARIA_VECTOR_THREADS=$VECTOR_THREADS RAYON_NUM_THREADS=$VECTOR_THREADS OMP_NUM_THREADS=$VECTOR_THREADS MKL_NUM_THREADS=$VECTOR_THREADS
  select_model_profile "$name"
  local WAREHOUSE=$STATE/warehouse/$PASSAGE_QUANTIZATION-${PASSAGE_PACKAGE_CHECKSUM:0:8}
  local CACHE_POLICY=()
  [ "${MODEL_REQUIRE_CACHE:-false}" != true ] || CACHE_POLICY=(--cache-only)
  local FAMILY=$STATE/bin/families/$name/model.json FW=$WORK/$name RELEASE_TAG=$prefix-$TAG FRESH="" anchor completed_tag layout_name=segment
  # A fitted rotation is the family's in either layout
  local ROTATIONS_KEPT=$LEDGERS/rotations LEDGERS=$LEDGERS
  if keyed_family "$prefix"; then layout_name=keyed; LEDGERS=$KEYED_LEDGERS; fi
  # A new attempt owns its completion evidence. An older success must not make
  # later failed or partially prepared work eligible for whole-run collection.
  # The evidence of the family's other layout stays its own.
  if [ -f "$FW/completed.json" ]; then
    completed_tag=$(jq -r '.values.tag // empty' "$FW/completed.json")
    if [ -n "$completed_tag" ] && [ "$completed_tag" != "$RELEASE_TAG" ]; then mv "$FW/completed.json" "$FW/completed-$completed_tag.json"
    else mv "$FW/completed.json" "$FW/last-completed.json"; fi
  fi
  rm -f "$FW/completed-$RELEASE_TAG.json"
  local TOKEN_AUDIT=() CPU_AUDIT=() RETAINED_PLAN="" COMPLETE_RECOVERY="" PLAN_NEW=""
  local PILOT_CONFIG="" PILOT_ROTATION="" QPKG=""
  if [ -n "$RESUME" ] && [ "$name" = meivin-qa491-complete-notes-onnx ]; then
    COMPLETE_RECOVERY=1; RETAINED_PLAN=$FW/plan
    # A failed assembly remains available byte-for-byte. Every recovery gets
    # its own fresh i8 output directory and reports.
    FW=$(mktemp -d "$FW/recovery-i8.XXXXXXXX")
    echo "recovery output: $FW; retained plan/shards and original release are read-only"
  fi
  if [ "$name" = meivin-qa491-complete-notes-onnx ]; then
    TOKEN_AUDIT=(--audit-tokens)
    CPU_AUDIT=(--allow-truncation)
  fi
  anchor=${FAMILY_CONFIGS%% *}; anchor=${anchor%%:*}; anchor=${anchor##*/}
  need_free_space "$WORK" 0 "family $name"   # its downloads, snapshot and stages admit their own bytes
  mkdir -p "$FW/shards" "$FW/files"
  export TMPDIR="$FW"   # every family temporary uses its admitted WORK volume
  local CONTEXT=$FW/context.json BUILD_CONTEXT=$FW/build-context.json
  "$CONTROL_PYTHON" "$HERE/pipeline_state.py" context --out "$CONTEXT" \
    --file "$RUN_CONTEXT" --file "$WORK/input-identity.json" --file "$FAMILY" \
    --value "mode=$MODE" --value "codec=$codec" --value "alias=$threshold" --value "floors=${G6_FLOORS:-}" \
    --value "queries=${G6_QUERIES:-}" --value "query-batch=${VECTORS_QUERY_BATCH:-8}" \
    --value "passage=$PASSAGE_PACKAGE_CHECKSUM" --value "query=$QUERY_PACKAGE_CHECKSUM" --value "layout=$layout_name"
  "$CONTROL_PYTHON" "$HERE/pipeline_state.py" context --out "$BUILD_CONTEXT" \
    --file "$BUILD_RUN_CONTEXT" --file "$WORK/input-identity.json" --file "$FAMILY" \
    --value "mode=$MODE" --value "codec=$codec" --value "alias=$threshold" \
    --value "passage=$PASSAGE_PACKAGE_CHECKSUM" --value "query=$QUERY_PACKAGE_CHECKSUM"
  PREV=""; PV=""; PREV_TAG=""; PREV_RELEASE=""; PREVIOUS=(); CHAIN=(); ROTATION=""; ROTATION_FITTED=""
  # A fitted rotation is the warehouse's: another warehouse fits its own.
  ROTATION_KEY=$name.${WAREHOUSE##*/}; ROTATION_KEPT=$ROTATIONS_KEPT/$ROTATION_KEY.bin

  # ─── 2 plan ──────────────────────────────────────────────────────────────
  group "2 plan ($name)"
  [ -f "$WAREHOUSE/warehouse.json" ] || FRESH=1
  if ! restore_previous_decision; then
    if delta_family "$prefix"; then previous_chain "$prefix" "${codec:-$DEFAULT_CODEC}" "$threshold"; fi
    if [ -n "$PREV" ]; then
      measure identity "${IDENTITY[@]}" --model "$FAMILY" --passage-quantization "$PASSAGE_QUANTIZATION" > "$FW/identity.json"
      PLAN_IDENTITY=$(jq -cS .identity "$FW/identity.json" | sha256sum | cut -d' ' -f1)
      if [ "$PLAN_IDENTITY" != "$(jq -r '.plan_identity_sha256 // empty' "$PREV/published.json")" ]; then
        no_delta "the identity preflight requires a new epoch; export the plan once"
        PREV=""; PV=""; PREV_RELEASE=""; CHAIN=()
      fi
    fi
    freeze_previous
  fi
  make_plan
  measure estimate "$CLI" estimate --plan "$PLAN" --codec "${codec:-$DEFAULT_CODEC}" \
    ${threshold:+--alias-threshold "$threshold"} --max-base-bytes "${VECTORS_MAX_BASE_BYTES:-4000000000}" \
    --report "$FW/estimate.json" > "$FW/estimate-stdout.json" || die "the base cannot fit its published size budget; no embedding started"
  if [ "${PLAN_NEW:-}" = 1 ]; then
    stage_seal plan --input "$WORK/input-identity.json" --input "$FW/previous-decision.json" \
      --output "$PLAN" --output "$FW/plan-warehouse.json"
  fi
  # Step 6 builds the keyed layout when it is published, and checks it in a dry run; a publishing run
  # with LIBRARY_VECTORS_KEYED off spends neither the time nor the disk. Decided here, so that its
  # bytes, beside the release and package it follows, are admitted before any work
  KEYED_BUILD=""
  if [ "$MODE" != dry-run ] && ! keyed_family "$prefix"; then
    :
  elif [ -x "$BUILD_PLAN" ] && [ -x "$KEY_DELTA" ] && [ -f "$IVF_TOOLS/build_ivf.py" ] && [ -f "$BUNDLED_FAMILIES" ]; then
    set +e; layout=$(keyed_layout "$FAMILY"); layout_status=$?; set -e
    [ "$layout_status" -eq 0 ] || die "$name: no layout the engine publishes (above)"
    [ "$layout" != keyed ] || KEYED_BUILD=1
  else
    echo "::warning::build-plan, key-delta, the IVF tools or the bundled family list is missing — run bootstrap_runner.sh; no keyed layout for $RELEASE_TAG"
  fi
  # A resume that kept its verified release has paid for it: what it still builds is admitted where
  # it is built (package, step 6), not charged again here
  BASE_HELD=""; DELTA_HELD=""
  if stage_hit assemble-base --input "$PLAN/plan-manifest.json"; then BASE_HELD=1; fi
  if [ -n "$PREV" ] && stage_hit assemble-delta --input "$PLAN/plan-manifest.json"; then DELTA_HELD=1; fi
  [ -z "$KEYED_BUILD" ] || [ -n "$BASE_HELD" ] || capacity keyed
  endgroup

  # ─── 3 embed + 4 warehouse ───────────────────────────────────────────────
  group "3 embed ($name): $TO_EMBED text(s) the warehouse lacks"
  EMBEDDED_BY="none: every vector came from the warehouse"
  if [ -n "$COMPLETE_RECOVERY" ]; then
    EMBEDDED_BY="retained verified GPU shards, imported warehouse; no inference or re-import"
    echo "recovery: all $TO_EMBED pending-plan vectors were already imported and verified; skipping embedding and warehouse-add"
    endgroup
  elif [ "$TO_EMBED" -eq 0 ]; then
    [ -z "$FRESH" ] || die "the plan has no text to embed and there is no warehouse: nothing to assemble a release from"
    echo "every text of the plan has its vector in the warehouse already"
    endgroup
  else
    # Only unpaid cold work receives the complete remaining-run forecast.
    # Resumes already occupy disk and use the stage/remaining-shard checks.
    if [ -z "$(find "$FW/shards" -mindepth 1 -maxdepth 1 -print -quit)" ]; then capacity preflight; fi
    prepare_retrieval_pilot
    local CPU_PROCESSES=$CPU_PROCESSES CPU_THREADS=$CPU_THREADS
    [ "$CPU_THREADS" -le "$VECTOR_THREADS" ] || CPU_THREADS=$VECTOR_THREADS
    [ "$((CPU_PROCESSES * CPU_THREADS))" -le "$VECTOR_THREADS" ] || CPU_PROCESSES=$((VECTOR_THREADS / CPU_THREADS))
    measure backend-policy "$PY" "$HERE/worker_policy.py" --plan "$PLAN" --model-kind "${MODEL_WORKER_KIND:-meivin}" \
      --profile "$STATE/benchmarks/worker-${MODEL_WORKER_KIND:-meivin}.json" --cpu-limit "$CPU_EMBED_MAX" > "$FW/backend-policy.json"
    backend=$(jq -r .backend "$FW/backend-policy.json")
    # A model without a certified GPU implementation uses the exact ONNX reference.
    [ "${MODEL_DEVICE:-cuda}" != cpu ] || backend=cpu
    EMBED_REUSED=""
    if stage_hit embed --input "$PLAN/embed-manifest.json" && [ -z "$PILOT_CONFIG" ]; then
      EMBEDDED_BY="retained digest-verified shards"
      EMBED_REUSED=1
    elif [ "$backend" = cpu ] && [ "${MODEL_WORKER_KIND:-meivin}" = meivin ] \
      && [ "$(jq -r .measured "$FW/backend-policy.json")" != true ] \
      && [ -z "$PILOT_CONFIG" ] \
      && [ -z "$(find "$FW/shards" -mindepth 1 -maxdepth 1 -print -quit)" ]; then
      capacity embed
      # Few texts: ONNX Runtime with the fp32 package on this CPU, the reference itself, which needs
      # no parity certificate (the GPU worker's could not sample 1,000 texts from fewer than 959).
      PKG=$(measure passage-package "$PY" "$HERE/model_package.py" fetch --cache "$STATE/model-cache" --checksum "$PASSAGE_PACKAGE_CHECKSUM" \
        --graph "$MODEL_GRAPH" --remote-graph "${MODEL_REMOTE_GRAPH:-}" --repo "$MODEL_REPO" --revision "$MODEL_REVISION" --token-env OTZARIA_HF_TOKEN ${CACHE_POLICY[@]+"${CACHE_POLICY[@]}"}) \
        || die "could not fetch the passage package $PASSAGE_PACKAGE_CHECKSUM"
      ORT=$(onnx_runtime) || die "the venv holds no ONNX Runtime library for embed-shard — run bootstrap_runner.sh"
      echo "on the CPU: embed-shard in $CPU_PROCESSES process(es) of $CPU_THREADS thread(s), ONNX Runtime $ORT"
      EMBEDDED_BY="otzaria-semantic-search embed-shard (onnxruntime, cpu)"
      measure embed env OTZARIA_ONNX_RUNTIME="$ORT" "$CLI" embed-shard --plan "$PLAN" --model-file "$PKG/$MODEL_GRAPH" \
        --processes "$CPU_PROCESSES" --threads "$CPU_THREADS" ${CPU_AUDIT[@]+"${CPU_AUDIT[@]}"} --out "$FW/shards/cpu"
    else
      if [ "$backend" = cpu ]; then
        EMBEDDED_BY="seforim exact ONNX Runtime CPU worker"
      else
        EMBEDDED_BY="seforim-gpu-worker 1.1"
      fi
      active_embed_window=${MODEL_EMBED_WINDOW:-$EMBED_WINDOW}
      active_embed_window=${VECTORS_SHARD_RECORDS:-$active_embed_window}
      active_pilot_records=${VECTORS_PILOT_RECORDS:-1024}
      [ -z "$PILOT_CONFIG" ] || active_pilot_records=1024
      # Before each shard: that window's share of the estimate's shard bytes, as the embed admission charges it.
      shard_bytes=$(jq -nr --slurpfile estimate "$FW/estimate.json" --argjson window "$active_embed_window" '$estimate[0]
        | if (.shard_bytes | type) == "number" and (.vectors_to_embed | type) == "number" and .vectors_to_embed > 0
          then (.shard_bytes * ([$window, .vectors_to_embed] | min) / .vectors_to_embed | ceil) + 4096
          else error("the estimate sizes no shard") end') || die "the estimate of $name sizes no shard: embedding cannot be admitted"
      shard_free_gib=$(( (shard_bytes + RESERVE_BYTES + 1073741823) / 1073741824 ))
      echo "shard space: each shard needs $(gib "$shard_bytes") GiB plus the $(gib "$RESERVE_BYTES") GiB reserve ($shard_free_gib GiB free, rounded up)"
      shard_space=(--space-path "$WORK" --min-free-gb "$shard_free_gib")
      work_host=${VECTORS_WORK_HOST_FREE_PATH:-${VECTORS_HOST_FREE_PATH:-}}
      [ -z "$work_host" ] || shard_space+=(--host-path "$work_host" --host-min-free-gb "$shard_free_gib")
      measure shard-recovery "$PY" "$HERE/shard_jobs.py" --plan "$PLAN" --shards "$FW/shards" \
        --window "$active_embed_window" --pilot-records "$active_pilot_records" --out "$FW/shard-jobs.json" "${shard_space[@]}"
      if [ "$(jq '.jobs | length' "$FW/shard-jobs.json")" -gt 0 ] || [ -n "$PILOT_CONFIG" ]; then
        remaining_shard_bytes=$(jq -nr --slurpfile estimate "$FW/estimate.json" --slurpfile jobs "$FW/shard-jobs.json" \
          '($estimate[0].shard_bytes * (1 - $jobs[0].completed_records / $estimate[0].vectors_to_embed) | ceil) + ($jobs[0].jobs | length) * 4096')
        capacity embed "$remaining_shard_bytes"
        worker_args=(--device cuda --cpu-procs "$CPU_PROCESSES" --cpu-threads "$CPU_THREADS" \
          --chunk "${MODEL_WRITE_CHUNK:-65536}" --model-kind "${MODEL_WORKER_KIND:-meivin}" \
          --token-budget "${MODEL_TOKEN_BUDGET:-32768}" --max-batch "${MODEL_MAX_BATCH:-1024}" \
          --prefetch-chunks "${VECTORS_PREFETCH_CHUNKS:-0}" --timings-json "$FW/worker-metrics.json")
        if [ "$backend" = cpu ]; then
          worker_args+=(--device cpu)
          [ "${MODEL_WORKER_KIND:-meivin}" = pardesqa491 ] || worker_args+=(--exact-cpu)
        fi
        [ -z "${VECTORS_CPU_MEMORY_MIB:-}" ] || worker_args+=(--cpu-memory-mib "$VECTORS_CPU_MEMORY_MIB")
        if [ "$backend" = gpu ] && [ "$MODEL_WORKER_KIND" = daasp256 ]; then
          # Qualify on this GPU against the pinned passage graph, starting with v41 FP32.
          worker_args+=(--mode fp32 --autotune)
        elif [ "${VECTORS_GPU_AUTOTUNE:-false}" = true ]; then
          worker_args+=(--autotune)
        fi
        [ "${VECTORS_GPU_SDPA:-false}" != true ] || worker_args+=(--try-sdpa)
        [ -z "$PILOT_CONFIG" ] || worker_args+=(--retrieval-pilot-config "$PILOT_CONFIG")
        # A qualified benchmark's exact configuration, restricted to worker
        # arguments. No shell fragment is ever executed from a JSON profile.
        while IFS= read -r -d '' value; do worker_args+=("$value"); done < <(
          "$CONTROL_PYTHON" - "$FW/backend-policy.json" <<'PY'
import json,sys
row=json.load(open(sys.argv[1]))
allowed={'cpu_procs','cpu_threads','mode','token_budget','max_batch','chunk','prefetch_chunks','cpu_memory_mib'}
if row.get('measured'):
    for key,value in row['configuration'].items():
        if key not in allowed: raise SystemExit('unsupported measured worker parameter')
        for token in ('--'+key.replace('_','-'),str(value)):
            sys.stdout.buffer.write(token.encode()+b'\0')
PY
        )
        measure embed "$PY" "$HERE/embed_worker.py" "${worker_args[@]}" --plan "$PLAN" --shard-jobs "$FW/shard-jobs.json" \
          --cache "$STATE/model-cache" \
          --repo "$MODEL_REPO" --revision "$MODEL_REVISION" --graph "$MODEL_GRAPH" --remote-graph "${MODEL_REMOTE_GRAPH:-}" --token-env OTZARIA_HF_TOKEN ${CACHE_POLICY[@]+"${CACHE_POLICY[@]}"} ${TOKEN_AUDIT[@]+"${TOKEN_AUDIT[@]}"}
      fi
    fi
    [ -n "$EMBED_REUSED" ] || stage_seal embed --input "$PLAN/embed-manifest.json" --output "$FW/shards"
    endgroup
    group "4 warehouse ($name): add the shards, held to the plan"
    capacity warehouse
    CREATE=()
    [ -z "$FRESH" ] || CREATE=(--create --model "$FAMILY" --passage-quantization "$PASSAGE_QUANTIZATION")
    # Re-import after a crash is key-idempotent. A fully held import performs
    # no data/index rewrite in the patched sidecar.
    if ! stage_hit warehouse --input "$PLAN/embed-manifest.json" --input "$WAREHOUSE/warehouse.json"; then
      measure warehouse "$CLI" warehouse-add --warehouse "$WAREHOUSE" ${CREATE[@]+"${CREATE[@]}"} --plan "$PLAN" --shards "$FW/shards"
      cp "$WAREHOUSE/warehouse.json" "$FW/warehouse-import.json"
      stage_seal warehouse --input "$PLAN/embed-manifest.json" --input "$WAREHOUSE/warehouse.json" --output "$FW/warehouse-import.json"
    fi
    endgroup
  fi

  # ─── 5 assemble + gates ──────────────────────────────────────────────────
  group "5 assemble ($name), then the gates"
  if [ -z "$BASE_HELD" ] || { [ -n "$PREV" ] && [ -z "$DELTA_HELD" ]; }; then capacity assemble; fi
  BUILT_BY=$(jq -cn --arg repo "$REPO" --arg run "${GITHUB_RUN_ID:-manual}" --arg sha "${GITHUB_SHA:-$(git -C "$HERE" rev-parse HEAD 2>/dev/null || echo unknown)}" \
    --arg sidecar "$SIDECAR_REV" --arg plugin "$PLUGIN_REV" --arg worker "$EMBEDDED_BY" \
    '{repository: $repo, workflow: "build-library-vectors", runId: $run, commit: $sha, sidecar: $sidecar, plugin: $plugin, worker: $worker}
      | if $plugin == "" then del(.plugin) else . end')
  DELTA=""
  if [ -n "$PREV" ]; then
    PREVIOUS=(--previous "$PREV" --previous-version "$PV")
    # Every check of the chain passed, so an assembly that fails says the ledger itself is not
    # this chain's: nothing is published until someone looks at it.
    VERIFIED=0
    if [ -z "$DELTA_HELD" ]; then
      preserve_output "$FW/delta"
      measure assemble-delta "$CLI" assemble --kind delta --verify --plan "$PLAN" --warehouse "$WAREHOUSE" "${PREVIOUS[@]}" --out "$FW/delta" \
        --created-at "$CREATED" --built-by "$BUILT_BY" || VERIFIED=$?
      [ "$VERIFIED" -ne 0 ] || checkpoint_release assemble-delta "$FW/delta"
    fi
    if [ "$VERIFIED" -eq 0 ]; then
      DELTA=1
    elif [ "$VERIFIED" -eq 2 ] && jq -e '[.gates[] | select(.passed != true) | .gate] == ["G7"]' "$FW/delta/gates.json" >/dev/null 2>&1; then
      no_delta "the delta is past G7's share of its base"
    else
      no_delta "a gate of the delta failed (assemble --verify exited $VERIFIED)"
    fi
    # Either way the base keeps the chain's epoch, so a device that holds it needs no new base.
    [ -n "$DELTA" ] || echo "failed delta and its gate report retained in $FW/delta"
  fi
  if [ -n "$PREV" ]; then
    BASE_EPOCH=(--keep-epoch "${PREVIOUS[@]}")   # the chain's epoch, which its devices hold
  else
    BASE_EPOCH=()
    [ -z "$codec" ] || BASE_EPOCH=(--codec "$codec")
    if [ "$codec" = rot192-i8i4 ]; then epoch_rotation "$name"; BASE_EPOCH+=(--rotation "$ROTATION"); fi
  fi
  # A delta takes its chain's threshold; a base is given it (previous_chain held it to the chain's).
  [ -z "$threshold" ] || BASE_EPOCH+=(--alias-threshold "$threshold")
  if [ -z "$BASE_HELD" ]; then
    preserve_output "$FW/release"
    measure assemble-base "$CLI" assemble --kind base --verify --plan "$PLAN" --warehouse "$WAREHOUSE" ${BASE_EPOCH[@]+"${BASE_EPOCH[@]}"} --out "$FW/release" \
      --created-at "$CREATED" --built-by "$BUILT_BY" \
      || { echo "::error::base assembly/gate failed; nothing is published"; return 2; }
    checkpoint_release assemble-base "$FW/release"
  fi
  [ -z "$NEW_ENGINE" ] || jq -e --slurpfile held "$WORK/released-identity-$name.json" \
    '{identity, identityDigest} == ($held[0] | {identity, identityDigest})' "$FW/release/release.json" >/dev/null \
    || die "the base of $name was assembled under another identity than plan_identity.py's, which was held to the released application"
  endgroup

  group "5 validate the release ($name) on its index: G3 coverage, G4 resolution, G6 retrieval"
  [ -n "$QPKG" ] || QPKG=$(query_package) || die "could not fetch the query package $QUERY_PACKAGE_CHECKSUM"
  if [ -n "$NEW_ENGINE" ]; then
    echo "the gates check the keyed layout, once step 6 has built it"
  else
    ORT=$(onnx_runtime) || die "the venv holds no ONNX Runtime library for the validator — run bootstrap_runner.sh"
    validate_candidates
    record_profile_qualification
  fi
  endgroup

  # ─── 6 files ─────────────────────────────────────────────────────────────
  group "6 the published files ($name)"
  ID8=$(jq -r '.identityDigest[0:8]' "$FW/release/release.json")
  echo "$ID8" | grep -Eqx '[0-9a-f]{8}' || die "release.json states no identity digest"
  if [ -n "$DELTA" ]; then
    release_files "$FW/delta" delta-files.log
    DELTA_STEM=$STEM; DELTA_DATA=("${DATA[@]}"); DELTA_SHA=$MANIFEST_SHA
  fi
  release_files "$FW/release" release-files.log
  # The keyed layout, as step 2 decided and admitted it
  if [ -n "$KEYED_BUILD" ]; then
    set +e; ( set -e; release_keyed ); keyed_status=$?; set -e
    [ "$keyed_status" -eq 0 ] || die "the keyed layout of $RELEASE_TAG failed"
    if keyed_family "$prefix" && [ -n "$DELTA" ] && [ ! -f "$FW/keyed/files/$DELTA_STEM.manifest.json" ]; then
      # No key file or quantizer of the chain kept here, or a retrain starts a new chain: devices take the base
      echo "::warning::$prefix: no keyed delta from v$PV (no key file or quantizer of its chain kept in $STATE, or a new chain); $RELEASE_TAG is published as a base alone"
      DELTA=""
    fi
    [ -z "$NEW_ENGINE" ] || validate_keyed
  fi
  endgroup

  if [ "$MODE" = dry-run ]; then
    [ -n "$NEW_ENGINE" ] || ! keyed_family "$prefix" || ( . "$HERE/compare_new_engine.sh" ) || echo "comparison with the new engine: stopped (exit $?)"
    # Receipts and atomic shards remain available for a no-op rerun or inspection.
    echo "dry run: built and verified $STEM ($name); nothing published, the ledger is not persisted; $(du -sh "$FW" | cut -f1) kept in $FW"
    return 0
  fi

  # Handoff only immutable, fully checked artifacts. The parent may overlap this
  # publisher with the next family's compute, but publishes families in order.
  local capsule_args=() key value
  for key in name prefix codec threshold FAMILY FW RELEASE_TAG anchor STEM MANIFEST_SHA ID8 DELTA DELTA_STEM DELTA_SHA PLAN_IDENTITY PV PREV PREV_TAG PREV_RELEASE CHAIN_FROM ROTATION_FITTED ROTATION ROTATION_KEPT ROTATION_KEY PASSAGE_PACKAGE_CHECKSUM CONTEXT LEDGER_BYTES; do
    capsule_args+=(--value "$key=${!key-}")
  done
  for value in "${DATA[@]}"; do capsule_args+=(--data "$value"); done
  for value in "${DELTA_DATA[@]+${DELTA_DATA[@]}}"; do [ -z "$value" ] || capsule_args+=(--delta-data "$value"); done
  for value in "${CHAIN[@]+${CHAIN[@]}}"; do [ -z "$value" ] || capsule_args+=(--chain "$value"); done
  "$CONTROL_PYTHON" "$HERE/publication_context.py" write --file "$FW/publication-context.json" "${capsule_args[@]}"
  local prepared_outputs=(--output "$FW/publication-context.json" --output "$FW/release")
  for value in "${DATA[@]}" "$FW/files/$STEM.manifest.json"; do prepared_outputs+=(--output "$value"); done
  if [ -n "$DELTA" ]; then
    prepared_outputs+=(--output "$FW/delta" --output "$FW/files/$DELTA_STEM.manifest.json")
    for value in "${DELTA_DATA[@]}"; do prepared_outputs+=(--output "$value"); done
  fi
  [ -z "$PREV" ] || prepared_outputs+=(--output "$PREV")
  [ -z "$ROTATION" ] || prepared_outputs+=(--output "$ROTATION")
  if keyed_family "$prefix"; then
    prepared_outputs+=(--output "$FW/keyed/files" --output "$FW/keyed/base/segment.ivf.faiss" --output "$FW/keyed/base/segment.ivf.json")
    [ ! -d "$FW/keyed/retrain" ] || prepared_outputs+=(--output "$FW/keyed/retrain")
  fi
  stage_seal prepared --input "$CONTEXT" "${prepared_outputs[@]}"
  jq -n --arg capsule "$FW/publication-context.json" '{capsule:$capsule}' > "$WORK/ready-$name.json"
}

publish_family() {  # <typed JSON handoff>, runs in its own child under STATE/.lock
  local capsule=$1 name prefix codec threshold FAMILY FW RELEASE_TAG anchor STEM MANIFEST_SHA ID8 DELTA DELTA_STEM DELTA_SHA PLAN_IDENTITY PV PREV PREV_TAG PREV_RELEASE CHAIN_FROM ROTATION_FITTED ROTATION ROTATION_KEPT ROTATION_KEY PASSAGE_PACKAGE_CHECKSUM CONTEXT LEDGER_BYTES key value
  local -a DATA=() DELTA_DATA=() CHAIN=()
  "$CONTROL_PYTHON" "$HERE/publication_context.py" check --file "$capsule" --work "$WORK" --state "$STATE" --source-root "$HERE"
  while IFS= read -r -d '' key && IFS= read -r -d '' value; do printf -v "$key" '%s' "$value"; done < <(
    "$CONTROL_PYTHON" "$HERE/publication_context.py" values --file "$capsule" --work "$WORK" --state "$STATE" --source-root "$HERE")
  for key in DATA DELTA_DATA CHAIN; do
    while IFS= read -r -d '' value; do
      case "$key" in DATA) DATA+=("$value");; DELTA_DATA) DELTA_DATA+=("$value");; CHAIN) CHAIN+=("$value");; esac
    done < <("$CONTROL_PYTHON" "$HERE/publication_context.py" array --name "$key" --file "$capsule" --work "$WORK" --state "$STATE" --source-root "$HERE")
  done
  local STAGE_SCOPE=$name BACKGROUND_STATUS="" PENDING_UPLOAD_BYTES=0 validator="validate_semantic_vectors on the release index"
  [ -z "$NEW_ENGINE" ] || validator="keyed_gates.py on the installed index"
  export TMPDIR="$FW"   # includes one-at-a-time remote digest fallback downloads
  [ "$RELEASE_TAG" = "$prefix-$TAG" ] || die "publisher context names another library release"
  select_model_profile "$name"
  stage_hit prepared --input "$CONTEXT" || die "prepared publication inputs changed; retained work must be revalidated"
  # In the keyed layout: its IVF parts and key files in place of the segment, the gate reports kept
  local keyed="" keyed_manifest=$FW/keyed/files/$STEM.manifest.json keyed_kept=1 admit='.budgets.work_bytes' LEDGERS=$LEDGERS
  if keyed_family "$prefix"; then
    [ -f "$keyed_manifest" ] || die "$name publishes the keyed layout, and $RELEASE_TAG has none"
    keyed=1; LEDGERS=$KEYED_LEDGERS
    admit='.budgets.work_bytes + .budgets.state_bytes'   # its ledger too, before anything is public
  fi
  publication_budget "$capsule"
  capacity publication "$(jq -r "$admit" "$FW/capacity-publication-forecast.json")"

  # ─── 7 publish the base, persist and back up the ledger, then the delta ──
  group "7 publish $RELEASE_TAG"
  base_upload_bytes=$(for value in "${DATA[@]}"; do stat -c %s "$value"; done | awk '{s+=$1} END {print s+0}')
  "$CONTROL_PYTHON" "$HERE/publication_policy.py" --release-manifest "$FW/release/release.json" \
    --base-bytes "$base_upload_bytes" --output "$FW/publication-policy.json"
  existing=$WORK/published-$name.json
  if [ -f "$existing" ] && [ "$(jq -r .verified "$existing")" = true ]; then
    # Repair an old/interrupted local ledger without modifying a published base.
    # Metadata alone is insufficient: require the exact uncompressed segment.
    [ "$(sha256sum < "$FW/release/segment.oxv" | cut -d' ' -f1)" = "$(jq -r .segment_sha256 "$existing")" ] \
      && [ "$(stat -c %s "$FW/release/segment.oxv")" = "$(jq -r .segment_size "$existing")" ] \
      && jq -e --slurpfile expected "$existing" '.identity == $expected[0].identity and .identityDigest == $expected[0].identityDigest' "$FW/release/release.json" >/dev/null \
      || die "existing published base differs from the rebuilt segment; preserved both identities, refusing to replace it"
    STEM=$(jq -r '.manifest | sub("\\.manifest\\.json$"; "")' "$existing")
    MANIFEST_SHA=$(jq -r .manifest_sha256 "$existing")
    if [ -n "$keyed" ] && [ "$(sha256sum < "$keyed_manifest" | cut -d' ' -f1)" != "$MANIFEST_SHA" ]; then
      # The segment is the published one, the index around it is not: devices hold another quantizer
      keyed_kept=""; DELTA=""
      echo "::warning::$RELEASE_TAG is published with another build of its keyed layout; no delta is published or made from this one: the family's next release is a base alone"
    fi
  fi
  notes="$FW/notes.md"
  {
    echo "Semantic vectors for library release $TAG (base)."
    echo
    if [ -n "$keyed" ]; then
      echo "The keyed layout (an IVF index beside a key file, no segment), for the application versions that read it. Earlier versions do not look for this release and cannot install it."
      echo
    fi
    if [ "$name" != "$anchor" ]; then
      echo "Family: \`$name\`, chunking identity \`$(jq -r .chunking_identity "$FAMILY")\`."
      echo
    fi
    # keyed_gates.py reads keys and not text: it counts no characters
    if [ -z "$NEW_ENGINE" ] && [ "$(jq -r .chunking_version "$STATE/bin/families/$name/chunking.json")" = 2 ]; then
      jq -er '.gates[] | select(.gate == "G3") | .metrics |
        select([.standaloneTextChars, .windowedStandaloneChars, .unwindowedStandaloneChars, .partiallyWindowedStandaloneLines, .unwindowedStandaloneLines, .borrowedContextLines] |
          all(type == "number" and . >= 0)) |
        "Standalone source text: \(.windowedStandaloneChars) / \(.standaloneTextChars) normalized standalone characters inside emitted window spans; \(.unwindowedStandaloneChars) outside, \(.partiallyWindowedStandaloneLines) partially windowed standalone lines, \(.unwindowedStandaloneLines) standalone lines with no window; \(.borrowedContextLines) context-borrowing lines excluded."' \
        "$FW/release/validation.json"
      echo "G3 certifies coverage of the windows this bounded recipe emits. It does not certify complete source text coverage or semantic recall; character counts cover standalone lines only, exclude short lines which borrow neighbour context, and duplicate window suppression can make the span count conservative."
      echo
    fi
    echo "Manifest: \`$STEM.manifest.json\`, SHA-256 \`$([ -z "$keyed" ] && echo "$MANIFEST_SHA" || sha256sum < "$keyed_manifest" | cut -d' ' -f1)\` — check it before trusting the files it lists."
    echo
    echo "Gates: \`gates.json\` (assemble --verify) and \`validation.json\` ($validator: G3, G4, G6)."
    [ -z "$keyed" ] || keyed_notes base
  } > "$notes"
  if [ -f "$existing" ] && [ "$(jq -r .verified "$existing")" = true ]; then
    cp "$existing" "$FW/publication-$RELEASE_TAG.json.next"
    mv "$FW/publication-$RELEASE_TAG.json.next" "$FW/publication-$RELEASE_TAG.json"
    echo "published base matches exactly; repair local state without another upload"
  elif [ -n "$keyed" ]; then
    keyed_upload base "$STEM" "$FW/release"
    publish "$RELEASE_TAG" "Library vectors $TAG (keyed layout)" "$notes" "$PRERELEASE" "${KEYED_UPLOAD[@]}"
  else
    publish "$RELEASE_TAG" "Library vectors $TAG" "$notes" "$PRERELEASE" "${DATA[@]}" "$FW/release/gates.json" \
      "$FW/release/validation.json" "$FW/files/$STEM.manifest.json"   # data first, the manifest last
  fi
  endgroup

  group "persist the ledger of $TAG ($name)"
  LEDGER=$LEDGERS/$ID8
  next="$LEDGER.next"
  if ! stage_hit persist --input "$FW/publication-$RELEASE_TAG.json"; then
  LEDGER_BYTES=$(du -sb "$FW/release" | cut -f1)
  capacity persist "$(jq -r '.budgets.state_bytes' "$FW/capacity-publication-forecast.json")"
  # A valid sealed .next survives either rename boundary. An incomplete .next
  # is retained and rebuilt from the immutable prepared release.
  if [ -f "$next/transaction.json" ]; then
    "$CONTROL_PYTHON" "$HERE/ledger_transaction.py" commit --ledger "$LEDGER"
  fi
  preserve_output "$next"; mkdir -p "$next"
  # The base's ledger, in the epoch the delta kept: the next delta is planned against it.
  cp --reflink=auto "$FW"/release/ledger-v"$VERSION".* "$FW"/release/pairs-v"$VERSION".bin "$next/"   # keys, pairs, manifest
  # Windowed ledgers also retain each parent's occurrence metadata for the next delta.
  # The anchor family's older ledger remains byte-compatible and has no such file.
  if [ -f "$FW/release/occurrences-v$VERSION.bin" ]; then
    cp --reflink=auto "$FW/release/occurrences-v$VERSION.bin" "$next/"
  fi
  if [[ " ${DELTA_PREFIXES:-} " == *" $prefix "* ]]; then
    # The base the next delta is validated on, installed first, as a device holds it
    mkdir "$next/release"
    cp --reflink=auto "$FW/release/segment.oxv" "$FW/release/release.json" "$next/release/"
  fi
  if [ -n "$DELTA" ]; then
    # The chain a device that installs this delta holds, for the next delta's validation: the
    # chain this one extended, or the base it was made from; it counts only once the delta is published.
    pending=$next/chain.pending
    if [ "${#CHAIN[@]}" -gt 0 ] && [ "${#CHAIN[@]}" -lt "$MAX_CHAIN" ]; then
      cp -a --reflink=auto "$PREV/chain" "$pending"; steps=${#CHAIN[@]}
    else
      mkdir "$pending"; cp -a --reflink=auto "$PREV_RELEASE" "$pending/base"; steps=1
    fi
    mkdir "$pending/delta-$steps"
    cp --reflink=auto "$FW/delta/segment.oxv" "$FW/delta/release.json" "$pending/delta-$steps/"
  fi
  ledger_sha=$MANIFEST_SHA   # the manifest the release carries: in the keyed layout, the keyed one
  [ -z "$keyed" ] || ledger_sha=$(jq -r --arg m "$STEM.manifest.json" '.assets[$m].sha256' "$FW/publication-$RELEASE_TAG.json")
  jq -n --arg tag "$TAG" --arg release "$RELEASE_TAG" --arg manifest "$STEM.manifest.json" --arg sha "$ledger_sha" \
    --arg family "$name" --arg codec "${codec:-$DEFAULT_CODEC}" --arg package "$PASSAGE_PACKAGE_CHECKSUM" \
    --arg identity "$PLAN_IDENTITY" --argjson to "$VERSION" --arg threshold "$threshold" \
    --arg epoch "$(jq -r '.codec.params_sha256 // empty' "$FW/release/ledger-v$VERSION.manifest.json")" \
    '{published: $release, library_release_tag: $tag, manifest: $manifest, manifest_sha256: $sha, family: $family,
      to: $to, base_tag: $release, codec: $codec, alias_threshold: $threshold, epoch_sha256: $epoch,
      passage_package: $package, plan_identity_sha256: $identity, kind: "base", from: null, deltas_since_base: 0}' > "$next/published.json"
  cp "$next/published.json" "$next/base-state.json"
  "$CONTROL_PYTHON" "$HERE/ledger_transaction.py" seal --next "$next" --publication "$FW/publication-$RELEASE_TAG.json"
  "$CONTROL_PYTHON" "$HERE/ledger_transaction.py" commit --ledger "$LEDGER"
  persist_outputs=(--output "$LEDGER/base-state.json")
  for f in "$LEDGER"/ledger-v* "$LEDGER"/pairs-v* "$LEDGER"/occurrences-v*; do
    [ ! -f "$f" ] || persist_outputs+=(--output "$f")
  done
  [ ! -d "$LEDGER/release" ] || persist_outputs+=(--output "$LEDGER/release")
  stage_seal persist --input "$FW/publication-$RELEASE_TAG.json" "${persist_outputs[@]}"
  fi
  if [ -n "$ROTATION_FITTED" ] && [ "$ROTATION" != "$ROTATION_KEPT" ]; then
    mkdir -p "${ROTATION_KEPT%/*}"; cp "$ROTATION" "$ROTATION_KEPT.next"; mv "$ROTATION_KEPT.next" "$ROTATION_KEPT"
    echo "rotation: kept in $ROTATION_KEPT, epoch $(sha256sum < "$ROTATION_KEPT" | cut -d' ' -f1)"
  fi
  echo "published $RELEASE_TAG; ledger v$VERSION persisted in $LEDGER"
  if [ -n "$keyed" ] && [ -n "$keyed_kept" ]; then
    # What the family's next keyed delta is made from: this base's key file and quantizer
    mkdir -p "$KEYS" "$IVF_KEPT/$name"
    for f in "$FW/keyed/files/keys.olk:$KEYS/v$VERSION.olk" "$FW/keyed/files/keys.oka:$KEYS/v$VERSION.oka" \
             "$FW/keyed/base/segment.ivf.faiss:$IVF_KEPT/$name/v$VERSION.ivf.faiss" "$FW/keyed/base/segment.ivf.json:$IVF_KEPT/$name/v$VERSION.ivf.json"; do
      keep_file "${f%%:*}" "${f#*:}"
    done
    for f in "$FW/keyed/retrain"/*.quantizer.ivf.faiss; do   # a retrain's: the chain's quantizer from here on
      [ -f "$f" ] || continue
      for q in "$f" "${f%.faiss}.json"; do keep_file "$q" "$IVF_KEPT/$name/${q##*/}"; done
    done
    echo "keyed: kept the key file and quantizer of v$VERSION in $STATE"
  fi
  endgroup

  if [ -n "$keyed" ]; then
    # A delta also needs the key file and quantizer kept here, which no backup holds; without them the family
    # publishes a base alone, so the shared ledger release is left as it is
    echo "keyed: the ledger of $RELEASE_TAG stays on this machine, not in $LEDGER_BACKUPS-$TAG"
  elif [[ " ${DELTA_PREFIXES:-} " == *" $prefix "* ]]; then
    group "back the ledger of $TAG ($name) up in $LEDGER_BACKUPS-$TAG"
    # Not an application's asset: named outside otzaria-vectors-*, in a prerelease of its own.
    LEDGER_BYTES=$(find "$LEDGER" -maxdepth 1 -type f -printf '%s\n' | awk '{s += $1} END {print s+0}')
    backup_result=$FW/backup-result.json
    if ! stage_hit backup-files --input "$LEDGER/base-state.json"; then
      capacity backup
      preserve_output "$FW/ledger-backup"
      previous_backup=()
      [ -z "$PREV" ] || [ ! -f "$PREV/backup-manifest.json" ] || previous_backup=(--previous-manifest "$PREV/backup-manifest.json")
      measure backup-files "$CONTROL_PYTHON" "$HERE/ledger_backup.py" create --source "$LEDGER" --out "$FW/ledger-backup" \
        --repository "$REPO" --tag "$LEDGER_BACKUPS-$TAG" --name "$prefix-$ID8" --result "$backup_result" \
        --gh "$GH" --zstd "$ZSTD" --exclude-dir release --exclude-dir chain --exclude-dir chain.pending \
        --exclude-file transaction.json --exclude-file backup-manifest.json --exclude-file published.json \
        "${previous_backup[@]}"
      stage_seal backup-files --input "$LEDGER/base-state.json" --output "$backup_result" --output "$FW/ledger-backup"
    fi
    uploads=()
    while IFS= read -r -d '' f; do uploads+=("$f"); done < <(
      "$CONTROL_PYTHON" -c 'import json,sys; [sys.stdout.buffer.write(x.encode()+b"\0") for x in json.load(open(sys.argv[1]))["new_assets"]]' "$backup_result")
    if [ -f "$ROTATION_KEPT" ]; then
      # The rotation fitted on this warehouse, to restore, or to commit as rotation/<family>.bin and pin in ROTATIONS
      rotation_sha=$(sha256sum < "$ROTATION_KEPT" | cut -d' ' -f1)
      cp "$ROTATION_KEPT" "$FW/files/$prefix.rotation-$ROTATION_KEY-${rotation_sha:0:16}.bin"
      uploads+=("$FW/files/$prefix.rotation-$ROTATION_KEY-${rotation_sha:0:16}.bin")
    fi
    backup_manifest=$(jq -r .manifest "$backup_result")
    uploads+=("$backup_manifest")
    echo "Verified incremental build ledgers for $TAG. Retain all releases in each manifest's retention_dependencies. Not an application asset." > "$FW/ledger-notes.md"
    backup_args=(); for f in "${uploads[@]}"; do backup_args+=(--file "$f"); done
    measure backup-upload "$CONTROL_PYTHON" "$HERE/release_transport.py" backup --repo "$REPO" --gh "$GH" \
      --tag "$LEDGER_BACKUPS-$TAG" --target "$TARGET" --title "Library vectors ledger $TAG" --prerelease true \
      --notes "$FW/ledger-notes.md" --receipt "$FW/backup-publication.json" --metrics "$METRICS" "${backup_args[@]}"
    cp "$backup_manifest" "$LEDGER/backup-manifest.json.next"
    mv "$LEDGER/backup-manifest.json.next" "$LEDGER/backup-manifest.json"
    endgroup
  fi

  if [ -n "$DELTA" ]; then
    group "7 publish $prefix-delta-$TAG"
    {
      echo "Semantic vectors for library release $TAG: a delta from v$PV, on the vectors of $PREV_TAG."
      echo
      echo "Family: \`$name\`, chunking identity \`$(jq -r .chunking_identity "$FAMILY")\`."
      echo
      echo "Manifest: \`$DELTA_STEM.manifest.json\`, SHA-256 \`$([ -z "$keyed" ] && echo "$DELTA_SHA" || sha256sum < "$FW/keyed/files/$DELTA_STEM.manifest.json" | cut -d' ' -f1)\` — check it before trusting the files it lists."
      echo
      echo "Gates: \`gates.json\` (assemble --verify) and \`validation.json\` ($validator, the delta installed after the base of $PREV_TAG: G3, G4, G6)."
      [ ! -f "$FW/delta/validation-chain.json" ] \
        || echo "\`validation-chain.json\`: the same, installed at the end of a chain of $((${#CHAIN[@]} + 1)) releases from the base of v$CHAIN_FROM."
      [ -z "$keyed" ] || keyed_notes delta
    } > "$FW/delta-notes.md"
    delta_files=("${DELTA_DATA[@]}" "$FW/delta/gates.json" "$FW/delta/validation.json")
    [ ! -f "$FW/delta/validation-chain.json" ] || delta_files+=("$FW/delta/validation-chain.json")
    # Always a prerelease: a delta is never a release of the library's history. The base is
    # published and the chain persisted already, so a delta that fails to publish costs devices
    # a base download, and nothing else.
    if [ -n "$keyed" ]; then
      keyed_delta_check
      keyed_upload delta "$DELTA_STEM" "$FW/delta"
      delta_files=("${KEYED_UPLOAD[@]}")
    else
      delta_files+=("$FW/files/$DELTA_STEM.manifest.json")
    fi
    set +e
    ( set -e; PUBLISH_LEVEL=warning
      publish "$prefix-delta-$TAG" "Library vectors delta $TAG" "$FW/delta-notes.md" true "${delta_files[@]}" )
    published=$?
    set -e
    if [ "$published" -eq 0 ]; then
      if [ -d "$LEDGER/chain.pending" ]; then
        preserve_output "$LEDGER/chain"
        mv "$LEDGER/chain.pending" "$LEDGER/chain"
      fi
      [ -d "$LEDGER/chain" ] || die "published delta has no persisted verified chain; retained work needs recovery"
      delta_ledger_sha=$DELTA_SHA
      [ -z "$keyed" ] || delta_ledger_sha=$(jq -r --arg m "$DELTA_STEM.manifest.json" '.assets[$m].sha256' "$FW/publication-$prefix-delta-$TAG.json")
      jq --arg tag "$prefix-delta-$TAG" --arg manifest "$DELTA_STEM.manifest.json" --arg sha "$delta_ledger_sha" --argjson from "$PV" \
        --slurpfile ledger "$FW/delta/ledger-v$VERSION.manifest.json" \
        '. + {kind: "delta", from: $from, delta_tag: $tag, delta_manifest: $manifest, delta_manifest_sha256: $sha,
              deltas_since_base: $ledger[0].deltas_since_base}' "$LEDGER/published.json" > "$LEDGER/published.json.next"
      mv "$LEDGER/published.json.next" "$LEDGER/published.json"
      echo "published $prefix-delta-$TAG"
    else
      echo "::warning::$prefix-delta-$TAG remains resumable; base $RELEASE_TAG is published. Draft and pending chain are retained."
      return 1
    fi
    endgroup
  fi
  prune_family_ledgers "$prefix" "$LEDGER"
  [ -z "$keyed" ] || prune_keyed_state
  "$CONTROL_PYTHON" "$HERE/ledger_transaction.py" seal --next "$LEDGER" --publication "$FW/publication-$RELEASE_TAG.json"
  "$CONTROL_PYTHON" "$HERE/pipeline_state.py" context --out "$FW/completed.json" \
    --value "tag=$RELEASE_TAG" --value "manifest=$MANIFEST_SHA" --file "$CONTEXT" --file "$LEDGER/published.json"
}

PUBLISHED=(); PUBLISH_PID=""; PUBLISH_NAME=""; BACKGROUND_STATUS=""; PENDING_UPLOAD_BYTES=0
finish_publisher() {
  [ -n "$PUBLISH_PID" ] || return 0
  local result=0
  wait "$PUBLISH_PID" || result=$?
  PUBLISH_PID=""
  if [ "$result" -ne 0 ]; then
    echo "::error::publisher for $PUBLISH_NAME stopped (exit $result); all prepared work and drafts are retained"
    return 1
  fi
  PUBLISHED+=("$PUBLISH_NAME")
  BACKGROUND_STATUS=""; PENDING_UPLOAD_BYTES=0
}
stop_pipeline() {
  trap - INT TERM EXIT
  "$CONTROL_PYTHON" "$HERE/process_control.py" --root "$$" || true
  echo "::warning::pipeline interrupted; committed checkpoints and publication intents are retained"
  exit 130
}
trap stop_pipeline INT TERM
# A failed family's publisher is waited for below. Any other exit stops outstanding work before
# releasing the inherited global lock; no publisher survives the job that owns it.
trap 'status=$?; if [ -n "${PUBLISH_PID:-}" ]; then "$CONTROL_PYTHON" "$HERE/process_control.py" --root "$$" || true; fi; exit "$status"' EXIT
for i in ${UNGATED[@]+"${UNGATED[@]}"}; do ( gate_published "${NAMES[$i]}" "${PREFIXES[$i]}" ); done
for i in "${!NAMES[@]}"; do
  if [[ "$SKIP_FAMILIES" == *" ${NAMES[$i]} "* ]]; then
    PUBLISHED+=("${PREFIXES[$i]}-$TAG")
    continue
  fi
  set +e
  ( set -e; build_family "${NAMES[$i]}" "${PREFIXES[$i]}" "${CODECS[$i]}" "${THRESHOLDS[$i]}" )
  rc=$?
  set -e
  if [ "$rc" -ne 0 ]; then
    # The preceding family's upload is sound: killing it leaves a cut-off draft that blocks its
    # release (run 50507120965). release_transport.py bounds each transfer; INT/TERM still stop it.
    if [ -n "$PUBLISH_PID" ]; then
      echo "the family ${NAMES[$i]} failed (exit $rc); waiting for the publication of $PUBLISH_NAME, already running"
      finish_publisher || true   # it reports its own failure; the family's status stays the run's
    fi
    [ "${#PUBLISHED[@]}" -eq 0 ] || echo "::error::the family ${NAMES[$i]} failed; ${PUBLISHED[*]} stay published — retry it alone with --family ${NAMES[$i]}"
    exit "$rc"
  fi
  if [ "$MODE" != dry-run ]; then
    # Earlier publication must finish before the next publication starts.
    # Its upload may overlap only the immutable next family's computation.
    finish_publisher
    capsule=$(jq -r .capsule "$WORK/ready-${NAMES[$i]}.json")
    "$CONTROL_PYTHON" "$HERE/publication_context.py" check --file "$capsule" --work "$WORK" --state "$STATE" --source-root "$HERE"
    publisher_work=$(jq -r .body.values.FW "$capsule")
    publication_budget "$capsule"
    PUBLISH_NAME=${PREFIXES[$i]}-$TAG
    BACKGROUND_STATUS=$publisher_work/publisher-status.json
    rm -f "$BACKGROUND_STATUS"
    ( set +e
      ( set -e; publish_family "$capsule" )
      result=$?
      jq -n --argjson status "$result" '{exit_code:$status}' > "$BACKGROUND_STATUS.next"
      mv "$BACKGROUND_STATUS.next" "$BACKGROUND_STATUS"
      exit "$result"
    ) &
    PUBLISH_PID=$!
    # Reserve two CPU threads for compression/I/O. A small machine, an
    # explicit opt-out or insufficient headroom falls back to serial work.
    if [ "${VECTORS_OVERLAP_UPLOADS:-true}" != true ] || [ "$VECTOR_THREADS" -lt 4 ]; then
      finish_publisher
    else
      PENDING_UPLOAD_BYTES=$(jq -r '.budgets.work_bytes + .budgets.state_bytes' "$publisher_work/capacity-publication-forecast.json")
    fi
  fi
done
finish_publisher
trap - EXIT INT TERM
# A finished dry run marks its tree too, so it is collected like a completed run once
# another tree is current; until now no dry-run tree was ever collectable.
"$CONTROL_PYTHON" - "$HERE" "$WORK/run-completed.json" "$TAG" "$MODE" "${NAMES[@]}" <<'PY'
import sys,time
from pathlib import Path
sys.path.insert(0,sys.argv[1])
from cache_retention import mark_complete, mark_dry_run
import json
mark = mark_dry_run if sys.argv[4] == "dry-run" else mark_complete
print(json.dumps(mark(Path(sys.argv[2]).parent,sys.argv[3],sys.argv[5:])))
PY
"$CONTROL_PYTHON" "$HERE/cache_retention.py" --state "$STATE" --current-work "$WORK" \
  --cache-gib "${VECTORS_CACHE_GIB:-24}" --work-gib "${VECTORS_RETAIN_WORK_GIB:-40}" \
  --report "$STATE/metrics/retention-$TAG-complete.json"
echo "verified work and checkpoints kept: $WORK"
