#!/usr/bin/env bash
# Retry only idempotent reads: a write may have succeeded before a transport error.
# Buffer stdout on disk so failed attempts cannot corrupt JSON or binary consumers.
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
  # A retry with --skip-existing could accept the first attempt's partial file.
  for a in "${@:3}"; do
    [ "$a" != --skip-existing ] || exec "$real_gh" "$@"
  done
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
if ! [[ "$max" =~ ^[1-9][0-9]?$ && "$unit" =~ ^(0|[1-9][0-9]{0,2})$ ]]; then
  echo "gh retry shim: attempts must be 1..99 and sleep unit 0..999 seconds" >&2
  exit 2
fi
work="$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/gh-retry.XXXXXX")" || exit 1
err="$work/stderr"; out="$work/stdout"
trap 'rm -rf "$work"' EXIT
args=("$@")

for ((n = 1; ; n++)); do
  "$real_gh" "${args[@]}" >"$out" 2>"$err"; rc=$?
  if [ "$rc" -eq 0 ] || [ "$n" -ge "$max" ] || ! grep -qE "$transient" "$err"; then
    if [ "$rc" -eq 0 ] || [ "$mode" = api ]; then
      cat "$out"; output_rc=$?
      [ "$rc" -ne 0 ] || rc="$output_rc"
    fi
    cat "$err" >&2
    exit "$rc"
  fi
  cat "$err" >&2
  echo "::warning::gh $1 $2: transient failure (attempt $n/$max, exit $rc); retrying" >&2
  sleep $((n * unit))
  if [ "$mode" = download ]; then
    clobber_present=false
    for a in "${args[@]}"; do
      [ "$a" != --clobber ] || clobber_present=true
    done
    [ "$clobber_present" = true ] || args+=(--clobber)
  fi
done
