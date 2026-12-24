#!/usr/bin/env bash
# Sourced after the driver's paths are set. Every reuse is digest checked, under
# STATE/.lock. No shell source is loaded from a checkpoint or a remote response.
CONTROL_PYTHON=${VECTORS_CONTROL_PYTHON:-python3}
METRICS=${VECTORS_METRICS:-$STATE/metrics/$TAG.jsonl}
JOURNAL=$WORK/checkpoints
RUN_CONTEXT=$JOURNAL/run-context.json
CONTEXT=$RUN_CONTEXT

# The monitor records labels/device IDs only. Separate mounted work/state and
# physical WSL volumes remain visible without leaking filesystem paths.
if [ -z "${VECTORS_RESOURCE_PATHS+x}" ]; then
  VECTORS_RESOURCE_PATHS=$("$CONTROL_PYTHON" - "$STATE" "$WORK" <<'PY'
import json, os, sys
from pathlib import Path
paths = {"state": sys.argv[1], "work": sys.argv[2]}
for label, variable in (("host", "VECTORS_HOST_FREE_PATH"), ("work_host", "VECTORS_WORK_HOST_FREE_PATH"), ("state_host", "VECTORS_STATE_HOST_FREE_PATH")):
    if os.environ.get(variable):
        paths[label] = os.environ[variable]
try:
    if "microsoft" in Path("/proc/sys/kernel/osrelease").read_text().lower() and not any(label.endswith("host") for label in paths):
        paths["host"] = "/mnt/c"
except OSError:
    pass
print(json.dumps(paths))
PY
  )
  export VECTORS_RESOURCE_PATHS
fi

measure() {  # <phase> <program> [arguments...]
  local phase=$1; shift
  if [ -n "${BACKGROUND_STATUS:-}" ] && [ -f "$BACKGROUND_STATUS" ]; then
    [ "$(jq -r .exit_code "$BACKGROUND_STATUS")" = 0 ] || {
      echo "::error::the preceding family publisher failed; stop before $phase"; return 1;
    }
  fi
  "$CONTROL_PYTHON" "$HERE/pipeline_state.py" measure --name "${STAGE_SCOPE:-input}:$phase" --report "$METRICS" -- "$@"
}

stage_context() {  # Build receipts survive validation-only policy changes.
  case "$1" in
    inputs) printf '%s\n' "${INPUTS_CONTEXT:-${BUILD_CONTEXT:-$CONTEXT}}" ;;
    source-catalog) printf '%s\n' "${CATALOG_CONTEXT:-${BUILD_CONTEXT:-$CONTEXT}}" ;;
    previous-*|plan|rotation|assemble-base|assemble-delta)
      printf '%s\n' "${BUILD_CONTEXT:-$CONTEXT}" ;;
    *) printf '%s\n' "$CONTEXT" ;;
  esac
}

input_stage_contexts() {  # INPUTS_CONTEXT and CATALOG_CONTEXT: what decides these two stages' output, no other code.
  # BUILD_CONTEXT hashes every script, so any commit unpacked ~7 GB again and read it all for the
  # catalog. The index and the database are the archives input-identity.json (each stage's --input)
  # pins by SHA-256, as the driver's input section and these modules unpack or copy them. The
  # catalog is a function of those bytes and the exporter alone: its cache is only written. Reuse
  # still rehashes every output. What cannot be named here keeps BUILD_CONTEXT.
  local section suffix producer=()
  INPUTS_CONTEXT=""; CATALOG_CONTEXT=""
  section=$(sed -n '/^# ─── 1 index /,/^source_catalog$/p' "$HERE/build_library_vectors.sh") || return 0
  [ "${section##*$'\n'}" = source_catalog ] || return 0
  if "$CONTROL_PYTHON" "$HERE/pipeline_state.py" context --out "$JOURNAL/inputs-context.json" \
    --value "driver-section=$(printf '%s' "$section" | sha256sum | cut -d' ' -f1)" \
    --file "$HERE/artifact_io.py" --file "$HERE/input_handoff.py" --file "$HERE/capacity.py" --file "$HERE/pipeline_state.py"; then
    INPUTS_CONTEXT=$JOURNAL/inputs-context.json
  else
    return 0
  fi
  # A complete-notes catalog is of an index this run rebuilt, not the released one; the new engine has none
  [ -z "${COMPLETE_NOTES:-}${NEW_ENGINE:-}" ] || return 0
  for suffix in rev build patches; do [ ! -f "$EXPORT.$suffix" ] || producer+=(--file "$EXPORT.$suffix"); done
  if "$CONTROL_PYTHON" "$HERE/pipeline_state.py" context --out "$JOURNAL/catalog-context.json" \
    --value "sidecar=$SIDECAR_REV" --value "plugin=$PLUGIN_REV" --file "$INPUTS_CONTEXT" --file "$EXPORT" "${producer[@]}" \
    --file "$HERE/performance_runtime.sh" --file "$HERE/dependency_patches.py" --file "$HERE/patches/manifest.json"; then
    CATALOG_CONTEXT=$JOURNAL/catalog-context.json
  fi
}

stage_hit() {  # <stage> [--input path...]; verifies saved inputs AND outputs
  local stage=$1; shift
  if "$CONTROL_PYTHON" "$HERE/pipeline_state.py" check --journal "$JOURNAL" --name "${STAGE_SCOPE:-input}:$stage" --context "$(stage_context "$stage")" "$@"; then
    echo "checkpoint: ${STAGE_SCOPE:-input}:$stage verified; reuse"
    "$CONTROL_PYTHON" "$HERE/pipeline_state.py" event --report "$METRICS" --name "${STAGE_SCOPE:-input}:$stage" --kind cache_hit
    return 0
  fi
  return 1
}

stage_seal() {  # <stage> --input path... --output path...
  local stage=$1; shift
  "$CONTROL_PYTHON" "$HERE/pipeline_state.py" seal --journal "$JOURNAL" --name "${STAGE_SCOPE:-input}:$stage" --context "$(stage_context "$stage")" "$@"
}

discard_input() {  # A digest-pinned input about to be replaced: input-cache or its release holds it.
  # Retaining these moved a 2.55 GB index and a 4.44 GB DB into retained.* on every
  # rerun (runs 50698568734..50739021845); they diagnose nothing the digest does not.
  local path=$1
  [ -e "$path" ] || [ -L "$path" ] || return 0
  rm -rf -- "$path"
  echo "discarded replaced input $path"
}

preserve_output() {  # Uncommitted/stale results stay available for diagnosis.
  local path=$1 dest
  [ -e "$path" ] || return 0
  dest=$(mktemp -d "$WORK/retained.XXXXXXXX")
  mv -- "$path" "$dest/"
  echo "retained stale/incomplete output in $dest"
}

capacity() {  # <stage> [known remaining bytes], after estimate.json exists
  [ -f "$FW/estimate.json" ] || return 0
  local stage=$1 extra=() allocation_path=$WORK host_path=${VECTORS_WORK_HOST_FREE_PATH:-${VECTORS_HOST_FREE_PATH:-}}
  case "$1" in
    warehouse) allocation_path=$WAREHOUSE; host_path=${VECTORS_STATE_HOST_FREE_PATH:-${VECTORS_HOST_FREE_PATH:-}} ;;
    persist) allocation_path=$LEDGERS; host_path=${VECTORS_STATE_HOST_FREE_PATH:-${VECTORS_HOST_FREE_PATH:-}} ;;
    preflight) host_path=${VECTORS_HOST_FREE_PATH:-} ;;
  esac
  [ -z "$host_path" ] || extra+=(--host-path "$host_path")
  [ $# -lt 2 ] || extra+=(--bytes "$2")
  if [ "$stage" = preflight ]; then
    local previous_bytes=0
    [ -z "${PREV:-}" ] || previous_bytes=$(du -sb "$PREV" | cut -f1)
    extra+=(--work-path "$WORK" --state-path "$STATE" --warehouse-path "$WAREHOUSE" --known-chain-bytes "$previous_bytes")
    [ -z "${KEYED_BUILD:-}" ] || extra+=(--keyed)   # step 6's keyed layout, in the forecast
    [ -z "${VECTORS_WORK_HOST_FREE_PATH:-}" ] || extra+=(--work-host-path "$VECTORS_WORK_HOST_FREE_PATH")
    [ -z "${VECTORS_STATE_HOST_FREE_PATH:-}" ] || extra+=(--state-host-path "$VECTORS_STATE_HOST_FREE_PATH")
  fi
  if measure "capacity-$1" "$CONTROL_PYTHON" "$HERE/capacity.py" --estimate "$FW/estimate.json" \
    --stage "$1" --path "$allocation_path" --reserve-gib "${VECTORS_CAPACITY_RESERVE_GIB:-2}" \
    --backup-bytes "${LEDGER_BYTES:-0}" --pending-upload-bytes "${PENDING_UPLOAD_BYTES:-0}" \
    --report "$FW/capacity-$1.json" "${extra[@]}"; then return 0; fi
  if [ "${PENDING_UPLOAD_BYTES:-0}" -gt 0 ] && [ -n "${BACKGROUND_STATUS:-}" ]; then
    echo "capacity: serialize $1 until the preceding publisher releases its reserved storage"
    while [ ! -f "$BACKGROUND_STATUS" ]; do
      kill -0 "$PUBLISH_PID" 2>/dev/null || { echo "::error::publisher exited without status"; return 1; }
      sleep 1
    done
    [ "$(jq -r .exit_code "$BACKGROUND_STATUS")" = 0 ] || return 1
    PENDING_UPLOAD_BYTES=0
    capacity "$@"
  else return 2; fi
}

checkpoint_release() {  # <stage> <release dir>: mutable validation files are separate stages.
  local stage=$1 dir=$2 f outputs=()
  for f in "$dir"/release.json "$dir"/segment.oxv "$dir"/gates.json \
    "$dir"/ledger-v* "$dir"/pairs-v* "$dir"/occurrences-v*; do
    [ ! -f "$f" ] || outputs+=(--output "$f")
  done
  stage_seal "$stage" --input "$PLAN/plan-manifest.json" "${outputs[@]}"
}

publication_budget() {  # <typed capsule>; actual immutable file sizes, including retained chains
  "$CONTROL_PYTHON" - "$HERE" "$1" "$WORK" "$STATE" "${DELTA_PREFIXES:-}" "$MAX_CHAIN" "${KEYED_PREFIXES:-}" <<'PY'
import sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from publication_context import read
from capacity import publication_budgets
from pipeline_state import atomic_json
body = read(Path(sys.argv[2]), Path(sys.argv[3]), Path(sys.argv[4]), Path(sys.argv[1]))
v, arrays = body["values"], body["arrays"]
work = Path(v["FW"])
assets = [Path(p) for p in arrays["DATA"] + arrays["DELTA_DATA"]]
assets += [work / "release" / name for name in ("gates.json", "validation.json")]
assets.append(work / "files" / (v["STEM"] + ".manifest.json"))
if v["DELTA"]:
    assets += [work / "delta" / name for name in ("gates.json", "validation.json")]
    assets.append(work / "files" / (v["DELTA_STEM"] + ".manifest.json"))
    if (work / "delta/validation-chain.json").is_file(): assets.append(work / "delta/validation-chain.json")
rotation = next((Path(p) for p in (v["ROTATION"], v["ROTATION_KEPT"]) if p and Path(p).is_file()), None)
keyed = v["prefix"] in sys.argv[7].split()
if keyed: assets += [p for p in (work / "keyed/files").iterdir() if p.is_file()]
budget = publication_budgets(work / "release", keep_base=v["prefix"] in sys.argv[5].split(), backup=not keyed,
    previous_release=Path(v["PREV_RELEASE"]) if v["PREV_RELEASE"] else None,
    previous_chain=Path(v["PREV"]) / "chain" if v["PREV"] else None,
    delta=work / "delta" if v["DELTA"] else None, chain_count=len(arrays["CHAIN"]),
    chain_limit=int(sys.argv[6]), rotation=rotation, upload_assets=assets)
atomic_json(work / "capacity-publication-forecast.json", {
    "format": "otzaria-vector-capacity-v1", "stage": "publication-forecast", "budgets": budget})
PY
}

freeze_previous() {
  local decision=$FW/previous-decision.json old=$PREV original_release=$PREV_RELEASE
  if [ -n "$PREV" ]; then
    local snapshot_bytes
    snapshot_bytes=$(du -sb "$PREV" | cut -f1)
    if [[ "$original_release" != "$PREV/"* ]]; then snapshot_bytes=$((snapshot_bytes + $(du -sb "$original_release" | cut -f1))); fi
    measure snapshot-capacity "$CONTROL_PYTHON" "$HERE/capacity.py" --bytes "$snapshot_bytes" \
      --stage snapshot --path "$WORK" --reserve-gib "${VECTORS_CAPACITY_RESERVE_GIB:-2}" --report "$FW/capacity-snapshot.json"
    preserve_output "$FW/previous-ledger"
    mkdir -p "$FW/previous-ledger"
    measure previous-snapshot cp -a --reflink=auto -- "$PREV/." "$FW/previous-ledger/"
    PREV=$FW/previous-ledger
    if [[ "$original_release" == "$old/"* ]]; then
      PREV_RELEASE=$PREV/${original_release#"$old/"}
    else
      measure previous-base-snapshot cp -a --reflink=auto -- "$original_release" "$PREV/previous-base"
      PREV_RELEASE=$PREV/previous-base
    fi
    local i
    for i in "${!CHAIN[@]}"; do CHAIN[$i]=$PREV/${CHAIN[$i]#"$old/"}; done
  fi
  local chain_json
  chain_json=$(printf '%s\0' "${CHAIN[@]+${CHAIN[@]}}" | "$CONTROL_PYTHON" -c 'import json,sys; print(json.dumps([x for x in sys.stdin.buffer.read().decode().split("\0") if x]))')
  jq -n --arg prev "$PREV" --arg version "$PV" --arg tag "$PREV_TAG" --arg release "$PREV_RELEASE" \
    --arg from "${CHAIN_FROM:-}" --argjson chain "$chain_json" \
    '{previous:$prev,version:$version,tag:$tag,release:$release,chain:$chain,chain_from:$from}' > "$decision"
  local outputs=(--output "$decision")
  [ -z "$PREV" ] || outputs+=(--output "$PREV")
  stage_seal "previous-$layout_name" "${outputs[@]}"
}

restore_previous_decision() {
  stage_hit "previous-$layout_name" || return 1
  local decision=$FW/previous-decision.json
  PREV=$(jq -r .previous "$decision"); PV=$(jq -r .version "$decision")
  PREV_TAG=$(jq -r .tag "$decision"); PREV_RELEASE=$(jq -r .release "$decision")
  CHAIN_FROM=$(jq -r .chain_from "$decision"); CHAIN=()
  # JSON-to-NUL decoding preserves all filesystem path characters.
  while IFS= read -r -d '' item; do CHAIN+=("$item"); done < <(
    "$CONTROL_PYTHON" -c 'import json,sys; [sys.stdout.buffer.write(x.encode()+b"\0") for x in json.load(open(sys.argv[1]))["chain"]]' "$decision")
}

source_catalog() {  # A producer catalog is independent of the plan/validator caches.
  [ -z "${NEW_ENGINE:-}" ] || return 0   # the old engine's planner and validator read it
  SOURCE_CATALOG=$WORK/source-catalog.json
  if ! stage_hit source-catalog --input "$WORK/input-identity.json"; then
    preserve_output "$SOURCE_CATALOG"
    local provenance=$WORK/dl/otzaria-library-index.provenance.json source_name source_sha patchset
    source_name=$(jq -r '.sourceCatalogAsset // empty' "$provenance")
    source_sha=$(jq -r '.sourceCatalogSha256 // empty' "$provenance")
    patchset=$("$CONTROL_PYTHON" "$HERE/dependency_patches.py" identity)
    if [ -z "${LEGACY_RESUME:-}" ] && [ "$source_name" = otzaria-library-index.source-catalog.json ] \
      && [ "$(jq -r '.sourceCatalogPatchset // empty' "$provenance")" = "$patchset" ]; then
      echo "$source_sha" | grep -Eqx '[0-9a-f]{64}' || die "producer catalog has no authenticated digest"
      fetch "$source_name"
      [ "$(sha256sum < "$WORK/dl/$source_name" | cut -d' ' -f1)" = "$source_sha" ] || die "producer source catalog digest mismatch"
      cp "$WORK/dl/$source_name" "$SOURCE_CATALOG"
    else
      measure source-catalog "$EXPORT" --index "$INDEX" --seforim-db "$DB" \
        --source-catalog-out "$SOURCE_CATALOG" --source-cache "$STATE/source-cache" \
        --metrics "$WORK/source-catalog-metrics.json" > "$WORK/source-catalog-result.json"
    fi
    stage_seal source-catalog --input "$WORK/input-identity.json" --output "$SOURCE_CATALOG"
  fi
  SOURCE_CATALOG_SHA=$(sha256sum < "$SOURCE_CATALOG" | cut -d' ' -f1)
}

profile_context() {
  # Stable across library tags, but never across model/code/codec changes.
  # Only full independent validation can certify this profile for later runs.
  local entry pinned="" rotation_sha="unfitted"
  PILOT_ROTATION=""
  if [ "${codec:-$DEFAULT_CODEC}" = rot192-i8i4 ] && [ -n "${PREV:-}" ]; then
    # --keep-epoch takes the previous ledger's parameters even if a newer
    # rotation was pinned meanwhile. Qualify exactly that retained epoch.
    PILOT_ROTATION=$FW/profile-previous-rotation.bin
    "$CONTROL_PYTHON" - "$PREV/ledger-v$PV.manifest.json" "$PREV_RELEASE/release.json" "$PILOT_ROTATION" <<'PY'
import hashlib, json, os, re, sys, tempfile
from pathlib import Path
ledger, release, output = map(Path, sys.argv[1:])
try:
    if ledger.stat().st_size > 64 * 1024 ** 2:
        raise ValueError("retained rotation metadata exceeds the qualification bound")
    codec = json.loads(ledger.read_text())["codec"]
    encoded, expected = codec["params"], codec["params_sha256"]
    if not isinstance(encoded, str) or re.fullmatch(r"(?:[0-9a-f]{2})+", encoded) is None:
        raise ValueError("retained codec parameters are not canonical hex")
    data = bytes.fromhex(encoded)
    if hashlib.sha256(data).hexdigest() != expected or expected != json.loads(release.read_text())["codecParamsSha256"]:
        raise ValueError("retained rotation differs from its ledger/release epoch")
    if not output.is_file() or output.read_bytes() != data:
        fd, temporary = tempfile.mkstemp(prefix="profile-rotation-", dir=output.parent)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(data); stream.flush(); os.fsync(stream.fileno())
            os.replace(temporary, output)
        finally:
            if os.path.exists(temporary): os.unlink(temporary)
except (OSError, ValueError, KeyError, TypeError) as error:
    raise SystemExit(f"cannot bind retained rotation qualification: {error}")
PY
    [ "$?" -eq 0 ] || return 2
    rotation_sha=$(sha256sum < "$PILOT_ROTATION" | cut -d' ' -f1)
  elif [ "${codec:-$DEFAULT_CODEC}" != rot192-i8i4 ]; then
    rotation_sha="none"
  else
    for entry in ${ROTATIONS:-}; do [ "${entry%%=*}" != "$name" ] || pinned=${entry#*=}; done
  fi
  if [ -n "$pinned" ]; then
    PILOT_ROTATION=$HERE/rotation/$name.bin
    [ "$(sha256sum < "$PILOT_ROTATION" | cut -d' ' -f1)" = "$pinned" ] || die "pilot rotation differs from its pin"
  elif [ "${codec:-$DEFAULT_CODEC}" = rot192-i8i4 ] && [ -z "$PILOT_ROTATION" ]; then
    if [ -n "${ROTATION:-}" ] && [ -f "$ROTATION" ]; then PILOT_ROTATION=$ROTATION
    elif [ -f "$ROTATION_KEPT" ]; then PILOT_ROTATION=$ROTATION_KEPT; fi
  fi
  [ -z "$PILOT_ROTATION" ] || rotation_sha=$(sha256sum < "$PILOT_ROTATION" | cut -d' ' -f1)
  "$CONTROL_PYTHON" "$HERE/pipeline_state.py" context --out "$FW/profile-context.json" \
    "${context_files[@]}" --file "$HERE/pins.env" --file "$FAMILY" --value "codec=${codec:-$DEFAULT_CODEC}" \
    --value "alias=$threshold" --value "rotation=$rotation_sha" --value "floors=${G6_FLOORS:-}" \
    --value "passage=$PASSAGE_PACKAGE_CHECKSUM" --value "query=$QUERY_PACKAGE_CHECKSUM"
}

query_package() {  # the family's query model, fetched and verified: its directory
  measure query-package "$PY" "$HERE/model_package.py" fetch --cache "$STATE/model-cache" --checksum "$QUERY_PACKAGE_CHECKSUM" \
    --graph "$QUERY_GRAPH" --remote-graph "${QUERY_REMOTE_GRAPH:-}" --repo "$MODEL_REPO" --revision "$MODEL_REVISION" --token-env OTZARIA_HF_TOKEN ${CACHE_POLICY[@]+"${CACHE_POLICY[@]}"}
}

prepare_retrieval_pilot() {
  PILOT_CONFIG=""
  if [ -n "${NEW_ENGINE:-}" ]; then
    echo "retrieval pilot: not run for the new engine; G6 decides on the finished layout"
    return 0
  fi
  case "${VECTORS_RETRIEVAL_PILOT:-auto}" in
    auto|true) ;;
    false) return 0 ;;
    *) die "VECTORS_RETRIEVAL_PILOT must be auto, true or false" ;;
  esac
  profile_context
  if [ "${VECTORS_RETRIEVAL_PILOT:-auto}" = auto ]; then
    local JOURNAL=$STATE/qualifications CONTEXT=$FW/profile-context.json
    if stage_hit qualified-profile; then return 0; fi
  fi
  local applicability
  applicability=$("$PY" "$HERE/retrieval_pilot.py" --check-plan "$PLAN") || die "could not establish retrieval pilot applicability"
  printf '%s\n' "$applicability" > "$FW/retrieval-pilot-applicability.json"
  if [ "$(printf '%s' "$applicability" | jq -r '.applicable')" = false ]; then
    echo "retrieval pilot: not applicable; no pending key has a native first-window anchor; full G3/G4/G6 remain required"
    return 0
  fi
  local r10=0.98 r50=0.99 entry values
  [ "${codec:-$DEFAULT_CODEC}" != rot192-i8i4 ] || r50=0.98
  for entry in ${G6_FLOORS:-}; do
    if [ "${entry%%=*}" = "$name" ]; then values=${entry#*=}; r10=${values%,*}; r50=${values#*,}; fi
  done
  QPKG=$(query_package) || die "could not verify the pilot query package"
  ORT=$(onnx_runtime) || die "the venv holds no ONNX Runtime library for the retrieval pilot"
  PILOT_CONFIG=$FW/retrieval-pilot-config.json
  jq -n --arg plan "$PLAN" --arg out "$FW/retrieval-pilot" --arg index "$INDEX" --arg db "$DB" \
    --arg identity "$FAMILY" --arg query "$QPKG/$QUERY_GRAPH" --arg cli "$CLI" --arg validator "$VALIDATE" \
    --arg context "$FW/profile-context.json" --arg codec "${codec:-$DEFAULT_CODEC}" --arg rotation "$PILOT_ROTATION" --arg runtime "$ORT" \
    --argjson r10 "$r10" --argjson r50 "$r50" --argjson threads "$((VECTOR_THREADS < 8 ? VECTOR_THREADS : 8))" \
    '{version:1,plan:$plan,out:$out,index:$index,seforim_db:$db,model_identity:$identity,query_model:$query,
      sidecar:$cli,validator:$validator,context:$context,codec:$codec,onnx_runtime:$runtime,
      min_recall_10:$r10,min_recall_50:$r50,threads:$threads,sample_queries:32,max_keys:1024}
      + (if $rotation != "" then {rotation:$rotation} elif $codec == "rot192-i8i4" then {allow_sample_rotation:true} else {} end)' > "$PILOT_CONFIG"
  echo "retrieval pilot: qualify this model/codec profile after the first bounded committed shard; full library gates remain required"
}

record_profile_qualification() {
  if ! profile_context; then
    echo "profile qualification not cached: the tested rotation could not be bound; full validation remains authoritative for this release"
    return 0
  fi
  if [ "${codec:-$DEFAULT_CODEC}" = rot192-i8i4 ] \
    && { [ -z "$PILOT_ROTATION" ] || [ "$(sha256sum < "$PILOT_ROTATION" | cut -d' ' -f1)" != "$(jq -r '.codecParamsSha256 // empty' "$FW/release/release.json")" ]; }; then
    echo "profile qualification not cached: full validation used a different rotation epoch"
    return 0
  fi
  local JOURNAL=$STATE/qualifications CONTEXT=$FW/profile-context.json
  local evidence=$STATE/qualifications/evidence/$name.json
  "$CONTROL_PYTHON" - "$HERE" "$FW/release/validation.json" "$evidence" <<'PY'
import json, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from pipeline_state import atomic_json
report = json.loads(Path(sys.argv[2]).read_text())
if (report.get("tool") != "validate_semantic_vectors" or type(report.get("reportVersion")) is not int
        or report.get("reportVersion") != 1 or report.get("skipped") != [] or report.get("passed") is not True):
    raise SystemExit("an unsuccessful full validation cannot qualify a profile")
gates = report.get("gates", [])
if (not isinstance(gates, list) or len(gates) != 3 or any(not isinstance(g, dict) for g in gates)
        or any(len([g for g in gates if g.get("gate") == name and g.get("status") == "passed"]) != 1 for name in ("G3", "G4", "G6"))):
    raise SystemExit("full G3/G4/G6 must pass before qualifying a profile")
atomic_json(Path(sys.argv[3]), report)
PY
  stage_seal qualified-profile --output "$evidence"
}

validate_candidates() {  # Independent topology reports; shared source/query preparation.
  local candidates=$FW/candidates.json aggregate=$FW/validation-all.json floors=() entry r rc=0
  for entry in ${G6_FLOORS:-}; do
    [ "${entry%%=*}" != "$name" ] || { r=${entry#*=}; floors=(--min-recall-10 "${r%,*}" --min-recall-50 "${r#*,}"); }
  done
  for entry in ${G6_QUERIES:-}; do
    [ "${entry%%=*}" != "$name" ] || floors+=(--sample-queries "${entry#*=}")
  done
  local args=(--arg base "$FW/release" --arg report "$FW/release/validation.json")
  jq -n "${args[@]}" '{version:1,candidates:[{name:"base",releases:[$base],report:$report}]}' > "$candidates"
  if [ -n "$DELTA" ]; then
    jq --arg previous "$PREV_RELEASE" --arg delta "$FW/delta" --arg report "$FW/delta/validation.json" \
      '.candidates += [{name:"delta",releases:[$previous,$delta],report:$report}]' "$candidates" > "$candidates.next"
    mv "$candidates.next" "$candidates"
    if [ "${#CHAIN[@]}" -gt 0 ]; then
      local chain_json
      chain_json=$(printf '%s\0' "${CHAIN[@]}" | "$CONTROL_PYTHON" -c 'import json,sys; print(json.dumps(sys.stdin.buffer.read().decode().split("\0")[:-1]))')
      jq --argjson chain "$chain_json" --arg delta "$FW/delta" --arg report "$FW/delta/validation-chain.json" \
        '.candidates += [{name:"chain",releases:($chain+[$delta]),report:$report}]' "$candidates" > "$candidates.next"
      mv "$candidates.next" "$candidates"
    fi
  fi
  local validation_inputs=(--input "$candidates" --input "$PLAN/plan-manifest.json" --input "$FAMILY" --input "$FW/release/gates.json")
  while IFS= read -r -d '' r; do validation_inputs+=(--input "$r/release.json"); done < <(
    "$CONTROL_PYTHON" -c 'import json,sys; [sys.stdout.buffer.write(x.encode()+b"\0") for x in sorted({r for c in json.load(open(sys.argv[1]))["candidates"] for r in c["releases"]})]' "$candidates")
  if ! stage_hit validation "${validation_inputs[@]}"; then
    # Never let a validator startup error inherit a stale passing report.
    preserve_output "$aggregate"
    while IFS= read -r -d '' r; do preserve_output "$r"; done < <(
      "$CONTROL_PYTHON" -c 'import json,sys; [sys.stdout.buffer.write(c["report"].encode()+b"\0") for c in json.load(open(sys.argv[1]))["candidates"]]' "$candidates")
    # A failed candidate must not hide a successfully checked independent base.
    measure validation env TMPDIR="$FW" "$VALIDATE" --index "$INDEX" --seforim-db "$DB" \
      --candidates "$candidates" --plan "$PLAN" --warehouse "$WAREHOUSE" \
      --model "$QPKG/$QUERY_GRAPH" --model-identity "$FAMILY" --onnx-runtime "$ORT" \
      --threads "$VECTOR_THREADS" --query-batch "${VECTORS_QUERY_BATCH:-8}" \
      --source-catalog "$SOURCE_CATALOG" --source-catalog-sha256 "$SOURCE_CATALOG_SHA" \
      --source-cache "$STATE/source-cache" --report "$aggregate" \
      --metrics "$FW/validation-metrics.json" "${floors[@]}" || rc=$?
    jq -e '.passed == true' "$FW/release/validation.json" >/dev/null \
      || { echo "::error::base validation failed (exit $rc); nothing is published"; return 2; }
    local outputs=(--output "$aggregate" --output "$FW/release/validation.json")
    for r in "$FW/delta/validation.json" "$FW/delta/validation-chain.json"; do
      [ ! -f "$r" ] || outputs+=(--output "$r")
    done
    stage_seal validation "${validation_inputs[@]}" "${outputs[@]}"
  fi
  jq -c '{passed, candidates}' "$aggregate"
  if [ -n "$DELTA" ] && ! jq -e '.passed == true' "$FW/delta/validation.json" >/dev/null; then
    no_delta "the independently validated delta failed"; DELTA=""
  fi
  if [ -n "$DELTA" ] && [ "${#CHAIN[@]}" -gt 0 ] \
    && ! jq -e '.passed == true' "$FW/delta/validation-chain.json" >/dev/null; then
    no_delta "the independently validated chain failed"; DELTA=""
  fi
  report_recall
}

report_recall() {  # G6's numbers, to the log and the job summary
  local r recall
  for r in "$FW/release/validation.json" "$FW/delta/validation.json" "$FW/delta/validation-chain.json"; do
    [ -f "$r" ] || continue
    recall=$(jq -r '.gates[] | select(.gate=="G6") | .metrics | "recall@10 \(.recallAt10), recall@50 \(.recallAt50), \(.queries) queries"' "$r")
    echo "$name (${r##*/}): $recall"
    [ -z "${GITHUB_STEP_SUMMARY:-}" ] || printf '\n- `%s`, %s: %s\n' "$name" "${r#"$FW/"}" "$recall" >> "$GITHUB_STEP_SUMMARY"
  done
}

keyed_gates() {  # <report> <retrain, or ""> <manifest> <index>...: the releases as a device installs them, oldest first; the key files are beside the last one's manifest
  local report=$1 files=${*: -2:1} options=() entry r
  [ -z "$2" ] || options=(--retrain "$2")
  shift 2
  while [ $# -gt 0 ]; do options+=(--release "$1" "$2"); shift 2; done
  [[ "$report" != "$FW/delta/"* ]] || options+=(--extras-delta "$KEYS/v$PV.oka" "${files%/*}/keys.okadelta")
  for entry in ${G6_FLOORS:-}; do
    [ "${entry%%=*}" != "$name" ] || { r=${entry#*=}; options+=(--min-recall-10 "${r%,*}" --min-recall-50 "${r#*,}"); }
  done
  for entry in ${G6_QUERIES:-}; do
    [ "${entry%%=*}" != "$name" ] || options+=(--sample-queries "${entry#*=}")
  done
  measure keyed-gates "$PY" "$HERE/keyed_gates.py" "${options[@]}" --keys "${files%/*}/keys.olk" --extras "${files%/*}/keys.oka" \
    --plan "$PLAN" --seforim-db "$DB" --warehouse "$WAREHOUSE" --query-model "$QPKG/$QUERY_GRAPH" --model-identity "$FAMILY" \
    --ivf-tools "$IVF_TOOLS" --key-delta "$KEY_DELTA" --zstd "$ZSTD" --threads "$VECTOR_THREADS" --work "$FW/keyed/gates" --report "$report"
}

gate_published() {  # <family> <release prefix>: the published base only the old engine's tool checked, through keyed_gates; the report joins the release, whose files stay as they are
  local name=$1 prefix=$2 STAGE_SCOPE=$1-published RELEASE_TAG=$2-$TAG FW=$WORK/$1/published held=$WORK/published-$1.json f
  local PREV="" PV="" FRESH="" LEGACY_RESUME="" CACHE_POLICY=() names=() parts=()
  select_model_profile "$name"
  local WAREHOUSE=$STATE/warehouse/$PASSAGE_QUANTIZATION-${PASSAGE_PACKAGE_CHECKSUM:0:8} FAMILY=$STATE/bin/families/$name/model.json
  [ "${MODEL_REQUIRE_CACHE:-false}" != true ] || CACHE_POLICY=(--cache-only)
  group "gate the published $RELEASE_TAG, which only the old engine's tool checked"
  need_free_space "$WORK" 0 "the plan of $RELEASE_TAG"
  rm -rf "$FW"; mkdir -p "$FW/files"
  export TMPDIR=$FW
  [ -f "$WAREHOUSE/warehouse.json" ] || FRESH=1
  make_plan
  [ "$TO_EMBED" -eq 0 ] || die "$RELEASE_TAG is published and the new engine's gates have not seen it; the warehouse lacks $TO_EMBED text(s) to measure it against"
  need_free_space "$FW" "$(jq '[.assets[].size] | add' "$held")" "the published files of $RELEASE_TAG"
  while IFS= read -r f; do names+=(--pattern "$f"); done < <(jq -r '.assets | keys[]' "$held")
  measure published-files "$GH" release download "$RELEASE_TAG" --repo "$REPO" --dir "$FW/files" "${names[@]}"
  jq -r '.assets | to_entries[] | "\(.value.sha256)  \(.key)"' "$held" | (cd "$FW/files" && sha256sum -c --quiet -) \
    || die "the files downloaded of $RELEASE_TAG are not the published ones"
  local manifest index=$FW/segment.ivf.faiss
  manifest=$FW/files/$(jq -r .manifest "$held")
  need_free_space "$FW" "$(($(jq .ivf.index.size "$manifest") + 2 * $(stat -c %s "$FW/files/keys.olk")))" "the index and the key directory of $RELEASE_TAG"
  while IFS= read -r f; do parts+=("$FW/files/$f"); done < <(jq -r '.files[].file' "$manifest")
  cat "${parts[@]}" | "$ZSTD" -dc > "$index"
  [ "$(sha256sum < "$index" | cut -d' ' -f1)" = "$(jq -r .ivf.index.sha256 "$manifest")" ] || die "the index of $RELEASE_TAG is not the one its manifest names"
  local QPKG
  QPKG=$(query_package) || die "could not fetch the query package $QUERY_PACKAGE_CHECKSUM"
  keyed_gates "$FW/validation-keyed.json" "" "$manifest" "$index" \
    || die "$RELEASE_TAG is published and did not pass the gates of the new engine (exit $?): its files stay as they are, and the run stops here"
  # Over a report whose upload was cut off; no other file of the release is touched
  measure publish "$GH" release upload "$RELEASE_TAG" "$FW/validation-keyed.json" --repo "$REPO" --clobber
  echo "$RELEASE_TAG: its published files passed; the report is added to it as validation-keyed.json"
  ! "$GH" release view "$prefix-delta-$TAG" --repo "$REPO" >/dev/null 2>&1 \
    || echo "::warning::$prefix-delta-$TAG was checked by the old engine's tool alone, and is not gated here"
  rm -rf "$FW"
  endgroup
}

installed_release() {  # <release dir> <dir>: adds to INSTALLED the manifest and index a device of the delta's chain holds it by, on the chain's quantizer
  local version index
  version=$(jq -r .toLibraryVersion "$1/release.json"); index=$IVF_KEPT/$name/v$version.ivf.faiss
  mkdir -p "$2"
  if [ "$(jq -r .kind "$1/release.json")" != base ] || [ ! -f "$index" ] || [ "$version" -lt "$newest" ]; then
    # No index of an earlier delta is kept, and an older base's is on the quantizer of before the last retrain
    need_free_space "$FW" "$(stat -c %s "$1/segment.oxv")" "the index of v$version, to check the chain"
    ln -f "$1/segment.oxv" "$1/release.json" "$2/"
    measure ivf-installed "$PY" "$IVF_TOOLS/build_ivf.py" --segment "$2/segment.oxv" --warehouse "$WAREHOUSE" \
      --base-index "$kept" --threads "$VECTOR_THREADS"
    index=$2/segment.ivf.faiss
  fi
  "$CLI" release-ivf --release "$1/release.json" --index "$index" --out "$2/release.ivf.json"
  INSTALLED+=("$2/release.ivf.json" "$index")
}

validate_keyed_delta() {  # the delta after the base of $PREV_TAG, then at the end of the device's chain; status is not 0 when a gate failed
  local dir=$FW/keyed/installed chain=() kept="" newest="" retrain r INSTALLED=()
  local delta=("$FW/keyed/files/$DELTA_STEM.manifest.json" "$FW/keyed/delta/segment.ivf.faiss")
  rm -rf "$dir"   # a killed run's: build_ivf.py writes over no index
  chain_quantizer
  retrain=$(keyed_retrain | sed -n 1p)
  # A retrain writes every code of the set anew
  [ -z "$retrain" ] || need_free_space "$FW" "$((2 * $(stat -c %s "$FW/keyed/base/segment.ivf.faiss")))" "the retrain of $prefix-delta-$TAG"
  installed_release "$PREV_RELEASE" "$dir/previous"
  keyed_gates "$FW/delta/validation.json" "$retrain" "${INSTALLED[@]}" "${delta[@]}" || status=$?
  if [ "$status" -eq 0 ] && [ "${#CHAIN[@]}" -gt 0 ]; then
    INSTALLED=()
    for r in "${!CHAIN[@]}"; do installed_release "${CHAIN[$r]}" "$dir/chain-$r"; done
    keyed_gates "$FW/delta/validation-chain.json" "$retrain" "${INSTALLED[@]}" "${delta[@]}" || status=$?
  fi
  rm -rf "$dir"
  # Only a verdict costs the delta: no space, or a tool that failed, stops the run
  [ "$status" -eq 0 ] || cat "$FW"/delta/validation*.json | jq -se 'any(.passed | not)' >/dev/null \
    || die "the gates of the delta ended without a verdict (exit $status); nothing is published"
}

validate_keyed() {  # G3, G4 and G6 of the keyed layout step 6 built, as devices install it
  local files=$FW/keyed/files reports=("$FW/release/validation.json" "$FW/delta/validation.json" "$FW/delta/validation-chain.json") outputs=() r status=0
  local inputs=(--input "$files" --input "$PLAN/plan-manifest.json" --input "$FAMILY")
  if ! stage_hit validation "${inputs[@]}"; then
    for r in "${reports[@]}"; do preserve_output "$r"; done
    need_free_space "$FW" "$((2 * $(stat -c %s "$files/keys.olk")))" "the key directory of $RELEASE_TAG"
    keyed_gates "${reports[0]}" "" "$files/$STEM.manifest.json" "$FW/keyed/base/segment.ivf.faiss" \
      || { echo "::error::base validation failed; nothing is published"; return 2; }
    [ -z "$DELTA" ] || validate_keyed_delta
    if [ "$status" -eq 0 ]; then
      for r in "${reports[@]}"; do [ ! -f "$r" ] || outputs+=(--output "$r"); done
      stage_seal validation "${inputs[@]}" "${outputs[@]}"
    else
      no_delta "the delta, installed as a device installs it, did not pass its gates"; DELTA=""
    fi
  fi
  report_recall
}
