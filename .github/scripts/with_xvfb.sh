#!/usr/bin/env bash
set -euo pipefail

# The Linux Flutter embedder creates a GTK view before Dart's CLI dispatch.
# Start Xvfb directly: xvfb-run's signal handshake has hung on this runner.
# The caller bounds the whole container, including this 20-second startup gate.
Xvfb :99 -screen 0 1280x1024x24 -nolisten tcp >/tmp/xvfb.log 2>&1 &
xvfb=$!
trap 'kill "$xvfb" 2>/dev/null || true' EXIT
for _ in $(seq 1 200); do
  [ -e /tmp/.X11-unix/X99 ] && break
  kill -0 "$xvfb" 2>/dev/null || {
    echo "Xvfb exited before it created its socket:" >&2
    cat /tmp/xvfb.log >&2
    exit 1
  }
  sleep 0.1
done
[ -e /tmp/.X11-unix/X99 ] || {
  echo "Xvfb did not create /tmp/.X11-unix/X99 within 20 seconds:" >&2
  cat /tmp/xvfb.log >&2
  exit 1
}
kill -0 "$xvfb" 2>/dev/null || {
  echo "Xvfb created its socket and then exited:" >&2
  cat /tmp/xvfb.log >&2
  exit 1
}
export DISPLAY=:99
"$@"
