# Local-heading targets for LINKER

This consumer change and the companion LinkerToOtzaria producer address
[Otzaria/otzaria#4901](https://github.com/Otzaria/otzaria/issues/4901). A relative
citation in a Dicta commentary can refer to that same commentary, Gemara or a
named different commentary. The producer proves the owner before choosing a
target; the consumer must not map a self-reference to the base Gemara.

## Versioned target

Artifact schema version 1 keeps its current fields. `target_ref` accepts either
the existing Sefaria ref or:

```
otzaria-heading:v1/<source_name>/<canonical_he_title>/<content_hash>
```

The two BookKey components use canonical UTF-8 percent encoding with uppercase
hex digits, spaces as `%20`, and only ASCII letters, digits and `-._~` unescaped.
The digest is the existing `linkerContentHash`: the first 16 lowercase hex
characters of SHA-1 over the exact UTF-8 heading content. Parsing rejects unknown
versions, malformed UTF-8/escapes, noncanonical spellings and incomplete keys.
Local namespace records never fall through to the Sefaria resolver.

A local record requires all of `source_hash`, `context_ref` and
`relative_direction`. Its target BookKey must exactly equal its source BookKey,
including the source name. That key must select one book, and the content hash
must select one whole heading in that book. A missing, changed or repeated
heading is not guessed from its former line index. The heading must also lie in
the stated direction from the source line. Existing source-hash, context,
structural-marker and anchor-offset guards still apply.

There is no SQL schema change and no target database ID or target line index in
the artifact. The importer resolves the current line ID and index, then uses the
existing stable link ID allocator and anchor tables. Ordinary Sefaria resolution
and its complete-range identity checks are unchanged.

## Opening and preview range

The application opens `targetLineIndex`, so a local link starts at its heading.
Its preview reads only one line unless `link_range(side=1)` supplies an end. The
importer therefore derives the local section's end from the current book:

- Include nested lower-level headings and their content.
- Stop before the next heading at the same or a higher level.
- At the end of the book, include the last stored line.
- For an empty section, keep a one-line target without a range row.

This matches the application's `index2`/`index2End` content contract. The importer
does not write source coverage rows or turn every body line into a separate
target. The cache streams one indexed book query, stores only that book's heading
scopes, and replaces them when the next locally cited book is processed.

## Shared producer fixture

`generator/sefariasqlite/src/jvmTest/resources/linker/issue-4901-relative-targets.json`
is byte-identical to `LinkerToOtzaria/tests/fixtures/issue-4901-relative-targets.json`.
The producer test executes its real `process_batch` with controlled NER spans and
resolver candidates and compares every output record to the fixture's `records`.
This consumer imports those same literal records, including URI, BookKey, source
hash, context, offsets and direction, into real miniature SQLite databases.

Source provenance is pinned inside the fixture: `Otzaria/otzaria-library` commit
`b51a108cbb20148e8b824c8295e89baa5dd19a8c`, Dicta `ערוך לנר על יבמות`, complete
source line 352, all 245 headings and the target section's original lines 220–232.
The next peer heading at 233 is excluded from the preview. The line-count
`context_ref` is explicitly constructed for the miniature database; it is not
claimed to be recovered production snapshot metadata.

The integration tests exercise both inline and split line-content layouts,
exact owners and visible anchors, stable rebuild IDs, heading relocation,
duplicate/foreign BookKeys, changed/missing/repeated headings, source drift,
context/direction guards, canonical encoding and preview boundaries. The original
consumer compiles the positive fixture test but imports only the three Sefaria
records; it omits the local fourth record without aborting the mixed import.
Its unchanged Sefaria resolver is also tested directly with the local ref.

Focused validation:

```sh
./gradlew :sefariasqlite:jvmTest \
  --tests '*LocalLinkerHeadingIntegrationTest*' \
  --tests '*LinkerTargetResolutionTest*' \
  --tests '*GenerateLinkerLinksTest*' \
  --tests '*LinkerAnchorBracketsTest*' \
  --no-daemon --no-parallel --max-workers=1 \
  -Dorg.gradle.jvmargs=-Xmx2g -Pkotlin.compiler.execution.strategy=in-process
```

## Deployment order

Deploy this consumer before the companion producer. The new consumer continues
to accept old artifacts. An old consumer omits the new local namespace while
importing the ordinary Sefaria records, so it does not provide the complete fix.
The producer change is output-affecting and requires a **full relink**, followed
by the normal library LINKER import. Its exact fingerprint is registered as a
semantic change, not an output-neutral migration. Merging these code changes
does not itself regenerate or publish the library.

The tests prove this controlled source/target contract. They do not run production
models, prove corpus-wide NER recall, or generate a production library.
