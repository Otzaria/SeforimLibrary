#!/usr/bin/env bash
# Rewrites sefaria_registry.tsv as the newest published build left the library.
#
# What today's lists allow is what the NEXT build will hold. Recording that made the forum post
# silent: a book blocked before the build had already left the registry, so nothing said it leaves.
# So this repeats the selection of the build itself: the script, the lists and the registry of the
# commit it selected with, on the export, the Otzaria books and the author names it read. All of
# them are named in the release's build_provenance.json.
#
# Pre-releases count, drafts do not. A withdrawn release is not listed, so the one before it is
# recorded again. The first line of the registry names the build, and a recorded build is left alone.
set -euo pipefail

resources=generator/sefariasqlite/src/jvmMain/resources
registry=$resources/sefaria_registry.tsv
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

releases="$(gh api --paginate "repos/$GITHUB_REPOSITORY/releases?per_page=100" \
  --jq '.[] | select(.draft | not) | [.tag_name, .published_at] | @tsv')"
newest="$(grep -E '^v[1-9][0-9]*-[0-9]{14}[[:space:]]' <<<"$releases" | sort -V | tail -n 1)" \
  || { echo "::error::no published build"; exit 1; }
IFS=$'\t' read -r tag published <<<"$newest"
stamp="# נרשם מהבנייה $tag"
if grep -qxF "$stamp" "$registry"; then
  echo "$tag is recorded already"
  exit 0
fi

gh release download "$tag" -R "$GITHUB_REPOSITORY" -p build_provenance.json -D "$work"
python3 .github/scripts/validate_build_provenance.py --quiet "$work/build_provenance.json"
built_with() { jq -er "$1" "$work/build_provenance.json"; }
if ! commit="$(built_with .sefaria_selection.commit)"; then
  echo "::notice::$tag was built without these lists; there is nothing to record"
  exit 0
fi
if built_with .private_books >/dev/null; then
  echo "::error::$tag has books of a private repository. Their titles keep new Sefaria books out, and they cannot be read here"
  exit 1
fi

source_commit="$(built_with .source_commit)"
git fetch --quiet --depth 1 origin "$commit" "$source_commit"
mkdir "$work/build" "$work/export" "$work/library"
git archive "$commit" scripts "$resources" | tar -x -C "$work/build"
# The importer's own list; every other list is the workflow commit's.
git show "$source_commit:$resources/preferred_versions.txt" > "$work/preferred_versions.txt"
select_books() { python3 "$work/build/scripts/sefaria_selection.py" "$@"; }
if [ "$(select_books digest)" != "$(built_with .sefaria_selection.lists_sha256)" ]; then
  echo "::error::the lists at $commit are not those $tag was built with"
  exit 1
fi

library="git -C $work/library"
git init --quiet "$work/library"
$library remote add origin "${OTZARIA_LIBRARY_URL:-https://github.com/Otzaria/otzaria-library}"
$library fetch --quiet --depth 1 --filter=blob:none origin "$(built_with .otzaria_target_commit)"
$library update-ref HEAD FETCH_HEAD
$library fetch --quiet --depth 1 --filter=blob:none origin "refs/tags/$(built_with .fordb_tag)"
$library show FETCH_HEAD:ForDB/sefaria_author_changes.csv > "$work/author_changes.csv"

gh release download "$(built_with .sefaria_tag)" -R Otzaria/SefariaExport -p 'sefaria-exports-*' -D "$work/release"
cat "$work"/release/* > "$work/export.tar.zst"
rm -r "$work/release"
echo "$(built_with .sefaria_archive_sha256)  $work/export.tar.zst" | sha256sum -c -
# Only the books decide; links and images are most of the archive's files.
zstd -dc "$work/export.tar.zst" | tar -x -C "$work/export" ./json ./schemas ./authors.json

select_books record --today "${published%%T*}" --export "$work/export" --otzaria-library "$work/library" \
  --author-changes "$work/author_changes.csv" --preferred-versions "$work/preferred_versions.txt"
{ echo "$stamp"; cat "$work/build/$registry"; } > "$registry"
python3 scripts/sefaria_selection.py check-lists
echo "Recorded $tag"
