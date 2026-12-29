#!/usr/bin/env bash
# Exercise the actual stamp finalizer and the supported environment-only database override.
set -euo pipefail
work=$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/fixed-page-gradle.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
export SEFORIM_DB="$work/seforim.db"
sqlite3 -bail "$SEFORIM_DB" < dao/src/commonMain/sqldelight/io/github/kdroidfilter/seforimlibrary/db/Database.sq
printf '%s\n' '{"editions":[]}' > "$work/registry.json"
stamp() {
  "${GRADLEW:-./gradlew}" --console=plain :generator-common:stampSchemaVersion \
    "-PfixedPageRegistry=$work/registry.json" "$@"
}
query() { sqlite3 "$SEFORIM_DB" "$1"; }

stamp :generator-common:splitLineContent -PdbSchemaVersion=7 -PdbVersion=71
test "$(query "SELECT value FROM schema_meta WHERE key='db_version'")" = 71
test "$(query "SELECT count(*) FROM sqlite_schema WHERE name LIKE 'fixed_page_%'")" = 0

# The schema-7 stamp dropped both columns; a schema-8 stamp requires them (seedAllMetadata writes them).
query "ALTER TABLE book ADD COLUMN leadsShelf INTEGER NOT NULL DEFAULT 0"
query "ALTER TABLE book ADD COLUMN unlisted INTEGER NOT NULL DEFAULT 0"

# A deferred release sync must succeed without opening the prior registry.
stamp -PdbSchemaVersion=8 -PdbVersion=81 -PdeferFixedPages=true \
  "-PpreviousFixedPageRegistry=$work/not-fetched-yet.json"
query "INSERT INTO fixed_page_edition VALUES ('obsolete','test',1,'{}','input',NULL)"

# Sync after a failed stamp would delete the obsolete edition from the prior, valid DB.
if stamp -PdbVersion=0 --continue > "$work/expected-failure.log" 2>&1; then
  echo "Invalid dbVersion unexpectedly succeeded" >&2
  exit 1
fi
grep -Fq 'dbVersion=0 must be positive' "$work/expected-failure.log" || { cat "$work/expected-failure.log"; exit 1; }
test "$(query "SELECT count(*) FROM fixed_page_edition WHERE id='obsolete'")" = 1

stamp -PdbSchemaVersion=8 -PdbVersion=82 "-PpreviousFixedPageRegistry=$work/registry.json"
test "$(query "SELECT value FROM schema_meta WHERE key='db_version'")" = 82
test "$(query 'SELECT count(*) FROM fixed_page_edition')" = 0
