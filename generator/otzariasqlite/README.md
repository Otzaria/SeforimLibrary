# Otzaria → SQLite (append)

This module appends **Otzaria** content into an existing `seforim.db` that was generated from **Sefaria** (see `:sefariasqlite`).

Scope:
- ✅ Insert/append categories, books, TOC entries, lines, links.
- ✅ Enrich the DB with book acronyms (table `book_acronym`) using the **SeforimAcronymizer** database.
- ❌ Does **not** build `catalog.pb` (see `:catalog:buildCatalog`).
- ❌ Does **not** build Lucene indexes (see `:searchindex:buildLuceneIndexDefault`).

## Key tasks

### Download helpers
- `./gradlew :otzariasqlite:downloadOtzaria`: download Otzaria source into `generator/otzariasqlite/build/otzaria/source`.
- `./gradlew :otzariasqlite:downloadAcronymizer` (alias: `:otzariasqlite:downloadAcronymizerDb`): download the Acronymizer DB into `generator/otzariasqlite/build/acronymizer/acronymizer.db`.

The Acronymizer DB is used during import to populate `book_acronym` (it’s not related to Lucene indexing).

### Recommended pipeline (append into existing DB)
- `./gradlew :otzariasqlite:appendOtzaria`: wrapper that runs:
  - `:otzariasqlite:appendOtzariaLines`
  - `:otzariasqlite:appendOtzariaLinks`

Default input/output DB is `build/seforim.db` at the repo root (override with `-PseforimDb=/path/to/seforim.db`).

### Advanced / manual phases
- `./gradlew :otzariasqlite:appendOtzariaLines`: append categories/books/TOCs/lines into an existing DB.
- `./gradlew :otzariasqlite:appendOtzariaLinks`: append links (requires that lines/books exist).
- `./gradlew :otzariasqlite:generateLines`: phase 1 generation (creates/persists `build/seforim.db` by default).
- `./gradlew :otzariasqlite:generateLinks`: phase 2 link processing.

## Common properties / env vars

- DB path:
  - `-PseforimDb=/path/to/seforim.db` or env `SEFORIM_DB`
- Otzaria source dir:
  - `-PsourceDir=/path/to/otzaria` or env `OTZARIA_SOURCE_DIR` (must contain `metadata.json` and `אוצריא/`, not the `אוצריא/` folder itself)
- Acronymizer DB:
  - `-PacronymDb=/path/to/acronymizer.db` or env `ACRONYM_DB`
- In-memory mode:
  - default is in-memory for speed; set `-PinMemoryDb=false` to work directly on disk.

## Display-title renames after append

Phase 1 reads `ForDB/book_renames.csv` from the same pinned archive used for
title acronyms. It applies the existing exact `old,new` rules to the completed
database candidate before publishing the DB/allocator pair. This second pass
includes books that did not exist when the earlier Sefaria/category pass ran.
The category pass keeps its original position because append relies on its
allocated category leaves.

The pass changes `book.title` and reconciles that book's `book_acronym` rows
against its final display title in the same transaction. A curated Acronymizer
entry under the final title replaces earlier terms; when it has no terms, the
verified canonical-source terms already imported are retained. Both paths remove
an alias equal to the final title. A missing or unreadable Acronymizer aborts the
pass before either member of the DB/allocator pair is published.
Already applied rules are reconciled too: a repeated import can repopulate
canonical-title terms before this final pass. Chained rules resolve each book
once, against its final title.

The source filename, allocator key, book and line
IDs, canonical `heRef` values, text, content hashes, links and other metadata
stay unchanged. Phase-2 links continue to resolve the canonical source keys.
An already applied rule is harmless; an ambiguous old title or a target owned
by another book aborts the pass. A late conflict rolls back all title updates
and leaves the previously published DB and allocator snapshot together.

### Release order for Otzaria/otzaria#6234

Merge this generator change **only after an app release containing all 54
display-name migrations and migration revision 4** from
[Otzaria/otzaria#6393](https://github.com/Otzaria/otzaria/pull/6393).
The second pass activates three existing `book_renames.csv` rules (book IDs
6995, 8391 and 6356) even without the separate 51-rule data change. The older
name of book 6356 also needs its existing alias chain preserved.

A push to `otzaria` does not itself build a catalog: the release entry point
is `.github/workflows/manual-generate-release.yml` with an explicit
`source_commit`. However, the
[otzaria-library weekly pipeline](https://github.com/Otzaria/otzaria-library/blob/main/.github/workflows/weekly-pipeline.yml)
can select the branch head through `sync-manual-links.yml` and dispatch that
entry point through `saga-continue.yml`. The app must therefore be released
before merge; there is no automatic app-version gate added by this change.
The companion data rules are also required to obtain all 51 requested new
display names in the generated catalog.

### Focused verification

`OtzariaBookRenameCliTest` invokes the real phase-1 and phase-2 JVM entry
points with local, digest-pinned fixtures. It starts with an empty database,
carries only the allocator history into the fresh append, and compares every
table/column except `book.title` against an unrenamed build. Both memory and
disk modes, a repeated build, authored links in both directions, and a title
conflict before pair publication are covered. The fixture uses real source
names and rename rules with small synthetic book bodies and metadata; it is
not a rebuild of the full released corpus.
The alias regressions cover the three historical final-title entries observed
in Acronymizer `20261201.80`, current-title precedence, canonical-source fallback,
self-alias removal, chained rules and repeated imports in both storage modes.
Separate tests require rollback when the Acronymizer is missing or unreadable.

```sh
./gradlew :otzariasqlite:jvmTest --tests '*OtzariaBookRenameCliTest*' \
  :generator-common:jvmTest --tests '*BookTitleRenamesTest*' \
  --no-daemon --no-parallel --max-workers=1
```

## Publication safety

`generateLines` and `generateLinks` publish `seforim.db` together with its
`seforim.db.buildstate` allocator snapshot. Both files are first written as
same-directory `.candidate` files and verified against each other. Their final
replacement is a journaled pair commit: if a process dies between the two
renames, the next phase restores the complete preceding pair before it reads
any allocator IDs. A commit that reached its durable marker is retained and
only its temporary backups are cleaned up.

Before the pair journal is written, SQLite seals both old and candidate members:
it verifies a WAL checkpoint, switches to `journal_mode=DELETE`, confirms no
sidecar remains, and fsyncs the main file. That can normalize SQLite's physical
bytes, but preserves the same committed logical contents and allocator identity;
the publisher never deletes a target WAL to make a rename possible. A WAL that
cannot be checkpointed causes a failure before the pair moves begin.

The publisher never falls back to delete-and-write when there is insufficient
room for a DB candidate. It fails before modifying the existing DB; free space
and retry. This can temporarily require approximately one additional DB copy
plus 12.5% and 64 MiB of headroom while a release is being replaced.
