# Releasing a new seforim.db with a delta

This is the operator-facing flow for publishing a new release of
`seforim.db` along with the delta patch and JSON manifests that the
SeforimApp client polls.

## Prerequisites

  - The previous release's `seforim.db` and `seforim.db.buildstate` kept
    somewhere accessible (e.g. `~/releases/v124/seforim.db` and
    `~/releases/v124/seforim.db.buildstate`).
  - The Sefaria + Otzaria source archives downloaded under
    `generator/{sefariasqlite,otzariasqlite}/build/{sefaria,otzaria}/` —
    `generateSeforimDb` fetches them automatically when missing.
  - JBR 21 (or the bundled JBR via gradle toolchains).
  - ~12 GB RAM for the importer.

## Single-command release

```bash
# Seed this build's IdAllocator from the previous release's build_state
# so primary keys remain stable across releases.
cp ~/releases/v124/seforim.db.buildstate build/seforim.db.buildstate

./gradlew publishRelease \
    -PprevReleaseDb=$HOME/releases/v124/seforim.db \
    -PfromVersion=124 \
    -PtoVersion=125 \
    -PreleaseMeta=$HOME/releases/release_meta.json \
    -PfullBundleUrl=https://github.com/.../v125/seforim_bundle.tar.zst \
    -PfullBundleSha=<sha256 of the full bundle> \
    -PfullBundleSize=<bytes> \
    -PmanifestBaseUrl=https://github.com/.../v125
```

Outputs (under `build/`):

  - `seforim.db`                              — the freshly-built database
  - `seforim.db.buildstate`                   — IdAllocator snapshot for v126
  - `catalog.pb` / `seforim.db.lucene/`       — app runtime artefacts
  - `patch-v124-v125.db`                      — binary delta (~ tens of MB)
  - `patch-v124-v125.db.manifest.json`        — per-delta manifest
  - `release_meta.json`                       — release index (updated)

Wall-clock cost on a workstation with NVMe storage:

  - `generateSeforimDb`     ~25 min (or ~18 min if archives are cached)
  - `producePatchAndVerify` ~3 min (incl. apply-roundtrip verification)

The `producePatchAndVerify` step runs the **strict `prev + patch == new`**
invariant before publishing: it applies the patch onto a fresh copy of
`prevReleaseDb` and asserts the resulting logical content hash equals
the new `seforim.db`'s hash. A mismatch aborts publishing — never ship
a delta that can't be applied cleanly.

The producer also runs a **secondary-UNIQUE collision pre-check**: for
any table with a UNIQUE constraint on a non-PK column (e.g. `topic.name`),
it refuses to produce a patch whose upserts would introduce the same
unique value at a different primary-key than `prev` already carries. In
practice this catches the operator error of pointing `prevReleaseDb` at
a database that **wasn't** built from the same `build_state.db` lineage
as the current build — the patch would otherwise crash mid-transaction
in the client's applier with an opaque `UNIQUE constraint failed` error.
If the pre-check trips, double-check that `seforim.db.buildstate` was
seeded from the same release line that produced `prevReleaseDb`.

## Step-by-step (if you prefer staged commands)

```bash
# 1. Build the new release.
./gradlew generateSeforimDb

# 2. Snapshot the build outputs.
mkdir -p ~/releases/v125
cp build/seforim.db          ~/releases/v125/
cp build/seforim.db.buildstate ~/releases/v125/
cp build/catalog.pb          ~/releases/v125/
cp -r build/seforim.db.lucene ~/releases/v125/

# 3. Produce the delta against the previous release.
./gradlew :generator-common:producePatchAndVerify \
    -PprevDb=$HOME/releases/v124/seforim.db \
    -PnewDb=$HOME/releases/v125/seforim.db \
    -Pout=$HOME/releases/v125/patch-v124-v125.db \
    -PfromVersion=124 -PtoVersion=125 \
    -PreleaseMeta=$HOME/releases/release_meta.json \
    -PfullBundleUrl=… -PfullBundleSha=… -PfullBundleSize=… \
    -PmanifestBaseUrl=https://.../v125

# 4. Verify both files parse correctly on the client side.
gradle :delta-updater:test --tests "*UpdatePathTest*"

# 5. Upload (full bundle + per-delta manifest + patch + release_meta.json).
#    Typical layout under your static host:
#      https://.../v125/seforim_bundle.tar.zst        ← full bundle
#      https://.../v125/patch-v124-v125.db            ← delta payload
#      https://.../v125/patch-v124-v125.db.manifest.json
#      https://.../release_meta.json                  ← single root index
```

The client (SeforimApp) polls `release_meta.json` periodically, picks an
update path via `chooseUpdatePath(localVersion, meta)`, and either:

  - stays put (`UpToDate`),
  - downloads + applies a chain of `(N → N+1, N+1 → N+2, …)` deltas
    (`Chain`),
  - or falls back to the full bundle (`FullBundle`) when the chain would
    be too expensive (more than 70 % of the full-bundle size by default)
    or the client is outside the retention window.

## Book link catalogue

The manual release workflow derives `book_links.csv` and `book_links.json` from the
final `build/seforim.db`, after book ID allocation, linking and compaction. It reads
only the database version, book identities and category tree in one read-only
transaction. It does not export line text, notes, local user books or attached
libraries. Books in the official database retain their IDs, including books whose
text is protected by the application.

The JSON catalogue has `schema_version: 1`, `db_version`, `release_tag`, and `books`.
Each book has `book_id`, the exact `title`, an ordered `category_path` array from
root to leaf, and `link`. Rows are sorted by the numeric book ID; duplicate titles
remain separate records. The link is `otzaria://open/book/<book_id>`, the official
database form consumed by Otzaria. A database `sourceId` identifies an importer
and must not be appended as a deep-link `source` parameter.

The CSV columns are `book_id,title,category_path,link,db_version,release_tag`.
It is UTF-8 with a BOM and CRLF records for spreadsheet import. Category labels
are joined with ` / ` for display; use JSON when exact path segment boundaries
matter. CSV cells that could be interpreted as spreadsheet formulas receive an
apostrophe prefix. The JSON keeps the original text without that display escape.

The release tag and expected database version must agree with the final DB.
Missing or duplicate IDs, invalid category paths, an empty book table, or output
errors fail generation rather than publishing a partial catalogue. Renames retain
the current DB ID; additions and removals are reflected in the next release.

Both files are staged **before** `build_provenance.json` is computed. Their sizes
and SHA-256 hashes therefore participate in the existing draft upload, exact
remote verification, and release-reuse checks. Old releases without either file
remain valid; a provenance containing only one of the two is rejected. No separate
upload after release publication is needed or permitted.

After a release containing this feature is published, its two fixed asset names
can be downloaded from that release's `/releases/download/<release_tag>/` URL.
The corresponding `/releases/latest/download/book_links.csv` and
`/releases/latest/download/book_links.json` URLs refer to the latest full release;
their contents still identify its exact version and tag. A link to a newly added
book requires a client library version that contains that book. No release or
database migration is performed just by generating these files.

To generate a local catalogue from a completed official build:

```bash
python3 .github/scripts/export_book_links.py \
  --db build/seforim.db --output-dir build/book-links \
  --expected-db-version 41 --release-tag v41-20261129010203
```

Use the actual version and tag of the build. The output directory must not already
exist, preventing stale files from being mistaken for a new snapshot. Contract
tests use small fixtures created from the production SQL schema and run the
workflow's staging and remote-verification code; they do not require a full DB:

```bash
python3 .github/scripts/test_book_links_catalogue.py
python3 .github/scripts/test_build_provenance.py
python3 .github/scripts/test_manual_release_workflow.py
python3 .github/scripts/test_ci_workflows.py
```

## Retention

By default `release_meta.json.retentionWindow = 30`: the server can
prune deltas with `fromVersion < latestVersion - 30`. Clients on a
version older than the oldest delta are routed to the full bundle.

## Banners and protection

`banner` + `book_banner` / `book_protection` come from the required ForDB files `book_banners.csv` /
`book_protection.csv` (`seedBookNotices`); an archive without either fails the build, since
silently dropping protection is worse than a failed release. The tables always exist in a new
build. They are schema-7 contract tables like `line_divine_name` and `line_note`
(DELTA_UPDATE_WORKFLOW.md §1.5).

`banner` holds each text that some book uses, verbatim, under the `id` of its CSV row, and
`book_banner` maps a book to it. That id is fixed by hand in the CSV, and rows that carry the same
text share it, so a wording change is one `banner` row in a delta and a new book one `book_banner`
row. One id with two texts fails the build. `{title}` stays in the stored text;
the app expands it with `book.title`, percent-encoded (UTF-8, space = `%20`, `A-Za-z0-9.-*_` kept)
inside a `[label](target)` link target and raw elsewhere.

## Private books

`manual-generate-release.yml` takes three optional inputs, `private_repo` (owner/name),
`private_tag` and `private_asset_sha256`, plus the `PRIVATE_BOOKS_TOKEN` secret (fine-grained
PAT, contents:read on that repo). All empty: the step is skipped and the build is unchanged.
Set: the release asset `private_books.zip` is downloaded, its SHA-256 checked, and
`.github/scripts/merge_private_books.py` lays it out under the Otzaria extract root. The zip
holds `אוצריא/...` book files and a `files_manifest.json` keyed `<SourceName>/אוצריא/<path>`;
a source name the public library uses, a path collision or a hash mismatch fails the build.
Such a build publishes build provenance v6 with a `private_books` block, and reuses only a
release built from the same private input. The private text still ends up in the public
seforim.db; protection is enforced by the app only.

Once private books have shipped, every later build must pass the private inputs too: a
build without them drops those books, and its delta deletes them from every client. Known
limitation: `delta-real-diff-test.yml` builds without private books.

## Failure modes

| Symptom | Likely cause | Action |
|---------|--------------|--------|
| `producePatchAndVerify` aborts with "Patch introduced N new FK violations" | Generator wrote an inconsistent row | Inspect `pragma_foreign_key_check` on `seforim.db` and fix the importer |
| Apply hangs at `BEGIN IMMEDIATE` | Another reader / writer holds a lock | Make sure no process has the live DB open |
| Client sees `FullBundle` when you expected `Chain` | Local version too old, or chain too big | Adjust `retentionWindow` / `fallbackRatio` |
| Lucene search returns stale snippets after apply | The Lucene index didn't get the upserts | Verify `luceneIndexDir` is passed to `DbDeltaUpdateService` |
