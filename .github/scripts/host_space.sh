#!/usr/bin/env bash
# host_space.sh <body file>: make room on the build machine and measure it, before the build rather
# than in whichever stage meets the wall hours later. WSL's disk is a VHDX on C:, and C: is what runs
# out: the builds of 2026-12-17 and 18 started with 37-45 GiB there, and v44's vectors then failed
# 48 times in a day for want of it. Fills <body file> when C: is low and leaves it empty otherwise.
set -euo pipefail
body=$1
host=${HOST_SPACE_PATH:-/mnt/c}
want=60   # GiB: the Phase1 checkpoint's 40 GiB reserve, and what a week's build adds to the VHDX
state=$HOME/otzaria-vectors
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
: > "$body"

# The vectors build bounds what earlier ones left, but only once it starts, after the database is
# out. The same bounds under the same lock; ext4 is mounted with discard, so the VHDX reuses the room.
if [ -d "$state/work" ]; then
  flock -n "$state/.lock" python3 "$here/vectors/cache_retention.py" --state "$state" \
    --current-work "$state/work/.none" --report "$state/metrics/retention-before-build.json" \
    || echo "::warning::the leftovers of earlier vectors builds were not collected"
fi

[ -d "$host" ] || exit 0
free=$(df -Pk "$host" | awk 'NR == 2 { print int($4 / 1048576) }')
echo "$host: $free GiB free, $want wanted"
[ "$free" -lt "$want" ] || exit 0
{
  printf 'בתחילת הבנייה נשארו **%sGB** פנויים בכונן C של מחשב הבנייה. כדאי שיהיו לפחות %sGB: ' "$free" "$want"
  printf 'כשהמקום נגמר נקודות השמירה לא נשמרות, ובניית הווקטורים נעצרת.\n\n'
  printf 'מה תופס מקום בתוך WSL:\n\n```\n'
  { timeout 60 du -xh --max-depth=1 "$state" "${XDG_CACHE_HOME:-$HOME/.cache}/seforimlibrary" 2>/dev/null || true; } |
    sort -rh | sed "s|$HOME/||" | sed -n 1,12p
  printf '```\n\nהשאריות של בניות וקטורים קודמות כבר נוקו. מקום שהתפנה בתוך WSL משמש שוב את WSL, אבל לא חוזר לכונן C לבד. '
  printf 'כדי להחזיר אותו: `wsl --shutdown`, ואז `compact vdisk` על הקובץ `ext4.vhdx` בתוך `diskpart`.\n\n'
  printf 'ה-issue ייסגר לבד בבנייה הבאה שתתחיל עם מספיק מקום.\n'
} > "$body"
echo "::warning::only $free GiB free on $host"
