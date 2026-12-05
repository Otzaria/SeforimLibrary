#!/usr/bin/env bash
# `gh` shim that manual-generate-release puts first on PATH (step "Retry transient
# gh reads" in each job).
#
# Run 47563770338 lost an 80-minute build at Phase-2 because a single
# `gh release download` of linker_links.zst hit "net/http: TLS handshake
# timeout". The step text calls gh directly in 14 places (and in the helper
# scripts), and the contract tests pin that text, so the retry lives here and
# leaves every call site unchanged.
#
# Only idempotent reads are retried, and only on a transport or server error:
#   * `gh release download …` — on retry `--clobber` is added, because the
#     failed attempt may have left a partial file of its own (an "already
#     exists" refusal is not transient, so it is never retried and never
#     clobbered);
#   * `gh api …` with no method other than GET and no request body — its
#     stdout is buffered, so a failed attempt's error body never reaches a
#     caller that parses the output.
# Everything else is exec'd unchanged. A permanent error (404, auth, no
# matching asset) still fails on the first attempt with gh's own exit code.
set -uo pipefail

self_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
real_gh=""
IFS=: read -r -a path_dirs <<<"${PATH:-}"
for d in "${path_dirs[@]}"; do
  [ -n "$d" ] || continue
  [ -d "$d" ] || continue
  [ "$(cd "$d" && pwd -P)" = "$self_dir" ] && continue
  if [ -x "$d/gh" ] && [ ! -d "$d/gh" ]; then real_gh="$d/gh"; break; fi
done
if [ -z "$real_gh" ]; then
  echo "gh retry shim: no real gh on PATH besides $self_dir" >&2
  exit 127
fi

mode=""
if [ "${1:-}" = release ] && [ "${2:-}" = download ]; then
  mode=download
elif [ "${1:-}" = api ]; then
  mode=api
  prev=""
  for a in "${@:2}"; do
    case "$prev" in
      -X|--method) case "$a" in GET|get) ;; *) mode="" ;; esac ;;
    esac
    case "$a" in
      -f|-F|--field|--raw-field|--input|--field=*|--raw-field=*|--input=*|-f?*|-F?*) mode="" ;;
      --method=*) [ "${a#--method=}" = GET ] || [ "${a#--method=}" = get ] || mode="" ;;
      -X?*) [ "${a#-X}" = GET ] || [ "${a#-X}" = get ] || mode="" ;;
    esac
    prev="$a"
  done
fi
[ -n "$mode" ] || exec "$real_gh" "$@"

max="${GH_RETRY_ATTEMPTS:-5}"
unit="${GH_RETRY_SLEEP_UNIT:-15}"
transient='TLS handshake timeout|i/o timeout|Client\.Timeout|context deadline exceeded|timed out|connection reset|connection refused|broken pipe|unexpected EOF|no such host|temporary failure in name resolution|server misbehaving|stream error|http2: |HTTP 5[0-9][0-9]|HTTP 429|secondary rate limit'
err="$(mktemp)"; out="$(mktemp)"
trap 'rm -f "$err" "$out"' EXIT
args=("$@")

for ((n = 1; ; n++)); do
  if [ "$mode" = api ]; then
    "$real_gh" "${args[@]}" >"$out" 2>"$err"; rc=$?
  else
    "$real_gh" "${args[@]}" 2>"$err"; rc=$?
  fi
  if [ "$rc" -eq 0 ] || [ "$n" -ge "$max" ] || ! grep -qE "$transient" "$err"; then
    [ "$mode" = api ] && cat "$out"
    cat "$err" >&2
    exit "$rc"
  fi
  cat "$err" >&2
  echo "::warning::gh $1 $2: transient failure (attempt $n/$max, exit $rc); retrying" >&2
  sleep $((n * unit))
  if [ "$mode" = download ]; then
    case " ${args[*]} " in
      *" --clobber "*|*" --skip-existing "*) ;;
      *) args+=(--clobber) ;;
    esac
  fi
done
