# shellcheck shell=bash disable=SC2154
# Report only, sourced in a subshell by a keyed dry run of an old-engine release: the plan and the G6
# recall of the new engine's path beside this run's own. Goes with its call site once that path publishes.
compare=$FW/compare-new-engine
rm -rf "$compare"; mkdir -p "$compare"
trap 'rm -rf "$compare/plan"' EXIT
# Another plan, the key directory, and the segment as the old validator installs it
bytes=$(( $(du -sb "$PLAN" | cut -f1) + 2 * $(stat -c %s "$FW/keyed/files/keys.olk") + $(stat -c %s "$FW/release/segment.oxv") ))
if ! space=$(need_free_space "$FW" "$bytes" "the comparison with the new engine"); then
  echo "comparison with the new engine: skipped, ${space#::error::}"; exit 0
fi

measure compare-plan "$BUILD_PLAN" --seforim-db "$DB" --library-version "$VERSION" --release-tag "$TAG" --model "$FAMILY" \
  --passage-quantization "$PASSAGE_QUANTIZATION" --warehouse "$WAREHOUSE" ${PREV:+--previous-ledger "$PREV"} \
  --created-at "$CREATED" --threads "$VECTOR_THREADS" --out "$compare/plan" || exit
files=(records.bin books.json book-hashes.json tombstones.bin)
# What this run embedded is in the warehouse by now, and in no later plan
[ "$TO_EMBED" -ne 0 ] || files+=(embed.jsonl embed-manifest.json)
{
  echo "### $name: the new engine's path beside this run's ($TAG)"
  echo; echo "| plan file | the same bytes |"; echo "|---|---|"
  for f in "${files[@]}"; do
    [ -f "$PLAN/$f" ] || [ -f "$compare/plan/$f" ] || continue
    if cmp -s "$PLAN/$f" "$compare/plan/$f"; then echo "| \`$f\` | yes |"; else echo "| \`$f\` | **no** |"; fi
  done
  echo; (cd "$FW/keyed/files" && sha256sum keys.olk keys.oka | awk '{print "- `" $2 "`: SHA-256 `" $1 "`"}')
} > "$compare/report.md"

# The same queries through both: the IVF index as devices hold it, and the segment
PLAN=$compare/plan
keyed_gates "$compare/new.json" "" "$FW/keyed/files/$STEM.manifest.json" "$FW/keyed/base/segment.ivf.faiss" || echo "the new gates exited $?"
measure compare-validator env TMPDIR="$compare" "$VALIDATE" --index "$INDEX" --seforim-db "$DB" --release "$FW/release" --plan "$PLAN" \
  --warehouse "$WAREHOUSE" --model "$QPKG/$QUERY_GRAPH" --model-identity "$FAMILY" --onnx-runtime "$ORT" --threads "$VECTOR_THREADS" \
  --query-batch "${VECTORS_QUERY_BATCH:-8}" --queries "$FW/keyed/gates/queries.txt" --skip G3 --skip G4 --report "$compare/old.json" || echo "the old G6 exited $?"
{
  echo; echo "| gate | the new path |"; echo "|---|---|"
  jq -r '.gates[] | "| \(.gate) | \(.status): \(.detail) |"' "$compare/new.json"
  echo; echo "| recall, the same $(wc -l < "$FW/keyed/gates/queries.txt") queries | segment, the old G6 | IVF, the new G6 | difference (0.002 is the size to look at) |"; echo "|---|---|---|---|"
  jq -rn --slurpfile old "$compare/old.json" --slurpfile new "$compare/new.json" '
    [$old, $new | .[0].gates[] | select(.gate == "G6").metrics] as [$o, $n]
    | ("recallAt10", "recallAt50") | "| \(.) | \($o[.]) | \($n[.]) | \((($n[.] - $o[.]) * 10000 | round) / 10000) |"'
} >> "$compare/report.md" || exit
cat "$compare/report.md"
[ -z "${GITHUB_STEP_SUMMARY:-}" ] || cat "$compare/report.md" >> "$GITHUB_STEP_SUMMARY"
