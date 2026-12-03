# Reviewed LINKER target corrections

An accepted report may refine one automatic citation from a whole daf or chapter
to a particular segment or range. The reviewed decision is stored in Git, outside
the generated LinkerToOtzaria payload, and applied every time `generateLinkerLinks`
rebuilds the SQLite LINKER layer. Regenerating every automatic artifact therefore
does not erase a still-valid correction.

The registry starts empty. This change does not approve any existing report,
edit a production artifact, or publish a library. Reports remain evidence for a
maintainer to review; no report text automatically becomes a correction.

## Reviewed input and identity

The authoritative file is
[`approved-target-corrections.v1.json`](generator/sefariasqlite/src/jvmMain/resources/linker/approved-target-corrections.v1.json).
It is packaged as a JVM resource with the importer. The editor-facing schema is
[`approved-target-corrections.schema.json`](generator/sefariasqlite/approved-target-corrections.schema.json).
The runtime also enforces constraints that JSON Schema cannot express, including
unique IDs, duplicate JSON-key rejection, `start < end`, distinct original/new
refs and valid UTF-8. An invalid registry fails before the DB is opened or its
existing LINKER layer is removed. Unknown versions and fields are errors.

Each entry requires:

| Field | Meaning |
| --- | --- |
| `id` | Stable, unique correction ID; keep it when revising the same decision. |
| `source.book_key` | Exact automatic-artifact `source_name` and `canonical_he_title`. Neither a DB ID nor an app file path. |
| `source.line_index` | Original zero-based physical source line, retained only as a diagnostic hint. |
| `source.source_hash` | Exact artifact hash: first 16 lowercase hex characters of SHA-1 over the UTF-8 Linker input line. |
| `source.start`, `source.end` | Exact artifact occurrence, an exclusive-end UTF-16 interval in the raw Linker input, including HTML markup. |
| `source.offset_basis` | The literal `linker_raw_utf16`; visible UI offsets cannot be used here. |
| `source.source_ref` | Exact `line.heRef` from that source, if available. Optional; omit or use `null` if unavailable. |
| `source.context_ref` | Exact snapshot context, if used as an additional identity constraint. Optional; this is distinct from the relative context stored in some artifact records. |
| `expected_target_ref` | Exact original automatic `target_ref`, including its entire range if any. |
| `replacement_target_ref` | Reviewed semantic ref, including the full desired range. Never a physical DB row ID. |
| `provenance` | HTTPS report URL, reviewing GitHub account (`approved_by`) and the reason for this decision. |

The hash and offsets are taken from one verified automatic record. Do not
reconstruct them from the application's visible text. The generator can strip a
numbered prefix, mask generated Tur labels while preserving offsets, or rehydrate
positioned notes. The importer uses its existing `linkerOffsetShift`, note and
HTML policies to prove those bytes against the current DB and map the anchor.
An emoji occupies two UTF-16 units. An HTML tag occupies raw units but does not
occupy visible anchor units. A note can alter both the hashed line and positions.

The optional semantic/context refs are exact extra constraints, not alternate
ways to bypass a hash mismatch. Existing relative-context and direction fields
on the automatic record are retained and validated after a replacement.

## Review and add a correction

1. Reproduce the reported opening and establish the library version. Resolve its
   build provenance to the exact source snapshot, Linker payload and generator
   commits. A current app row number by itself is insufficient.
2. Find the automatic occurrence in that payload by BookKey, source text and raw
   interval. Confirm the source hash and the entire original `target_ref`.
   If no unique artifact occurrence can be established, request better evidence;
   do not infer a raw interval from an app preview or a visible character count.
3. Inspect the source in context and independently verify the intended segment or
   range. Confirm that the target resolves in the current library. Add the exact
   source semantic/context refs where they are available and suitable constraints.
4. Add one entry to the registry in a normal reviewed Git change, recording the
   report URL, reviewer and reason. For a new source version, review the changed
   evidence again before updating a stale entry. Keep the production registry free
   of examples; synthetic examples live in the JVM tests.
5. Run the focused tests and import against a coherent copy of the build inputs.
   Review `linker-corrections-report.json` and the resulting source anchor and
   target scope. Then use the existing library release process. A merged registry
   change is not visible to users until a rebuilt library is published.

The first implementation is **replace-only**. It requires an automatic record
for that occurrence in the current payload. It cannot create an omitted link,
delete an unwanted one, change source text, add a target book, or change NER's
decisions for other occurrences. An absent record is reported for review.

## How matching and refusal work

The importer validates all registry entries before any link allocation. It groups
selectors by exact BookKey and streams **all lines in each affected book once**,
including lines with no automatic record. Accepted input-view hashes are computed
once per line and shared by all selectors. The current hash, optional semantic/context refs
and raw source interval must identify one valid source line. A line that moved
can match even when no semantic ref exists, provided the hash match is unique.
If two lines match, the old `line_index` does not break the tie. No nearest-line,
substring, normalized-text or title-similarity fallback is used.

The current artifact must then have exactly one record at that hash and raw
interval. Its target must equal `expected_target_ref` exactly. If it already
equals `replacement_target_ref`, all the same checks still run and the outcome
can become `already_satisfied`. Any other automatic target is stale, even if its
resolved first line coincides with the expected target. Multiple rules for the
same occurrence conflict; file order never chooses a winner.

Replacement refs pass the normal target resolver, sidecar-to-DB identity checks,
range-end validation, local-heading rules and relative-direction guards. Sources
still pass hash/context validation, heading/structural-marker exclusion, bounds
checks and visible-anchor mapping. A missing segment or range end cannot degrade
to a chapter. A self-link or a rejected source cannot become a successful rule.

The SQLite representation shares one LINKER row for a source line and target
start; its range is the widest imported range for that start. Consequently, a
point correction and a different citation to a wider scope with the same start
cannot be represented independently. The planner detects this before applying a
correction and returns `scope_conflict`. It also checks deterministic Tur marker
links, legacy hashless records that ordinary non-strict imports retain, records
with no visible anchor, and other planned corrections. A corrected occurrence
still requires its exact source hash. It repeats the check after refusals, because
restoring an original target can expose another collision. Identical scopes on
different source anchors remain allowed. Distinct raw spans that map to the same
visible anchor start and target are also refused: SQLite's anchor key omits the
end coordinate, so merging them could otherwise lose a reviewed or automatic span.
Peer projections and deterministic Tur scopes are cached across conflict passes.
The schema and the existing widest-range policy are unchanged.

An empty registry does not scan sources or artifacts. If every selector is missing
or stale, no extra artifact pass is needed either. Otherwise the preflight still
streams the complete artifact payload once before ordinary import: directory and
file names do not prove record BookKeys, and skipping unrelated-looking files
would miss mixed-file peers and ambiguity. Only matched source lines are retained.

Every refusal leaves that automatic record unchanged. The ordinary importer then
handles it with its existing guards; a still-valid original target survives,
while an automatic record that is itself invalid is still omitted. Corrections
do not turn invalid original data into guaranteed links.

## Reports and release provenance

The importer writes a machine-readable report for every registry ID, including
rules whose book or automatic occurrence was not encountered. Each result contains
the original/replacement refs, report URL, reason, matched source line (if any)
and whether it moved from the diagnostic hint.

| Status | Meaning |
| --- | --- |
| `applied` | The replacement passed preflight and all normal import guards, and the import completed. |
| `already_satisfied` | The automatic record already named the reviewed target and the same checks/import completed. |
| `missing` | Source book or exact automatic occurrence is absent; no link is synthesized. |
| `stale` | Source identity, automatic target or a guard changed; also used for a planned replacement in an unsuccessful import. |
| `ambiguous` | Source identity or automatic occurrence is not unique. |
| `conflict` | Multiple reviewed rules address the same source occurrence. |
| `unresolved_target` | The complete replacement target/scope cannot be proved. |
| `scope_conflict` | Sharing a target start with another scope or a visible anchor start with another raw span would lose reviewed data or change another citation. |

`counts` and `needs_review` summarize all results. A report only declares success
after the link/anchor batches, an exact check of the resulting SQLite link, anchor
and complete target scope, and the allocator commit complete. Failed imports write
`import_completed: false`; preflight decisions never become successful counts on
their own. The default report path is `<seforimDb>.linker-corrections-report.json`.

The release workflow explicitly sets `build/linker-corrections-report.json`,
checks its SHA-256 against the source registry, verifies one result per rule and
requires a completed import. Review outcomes emit a workflow warning and preserve
the original automatic projection; they do not abort an otherwise valid library
release. A malformed report, missing result or wrong registry digest fails the
release. Failed runs preserve the complete per-rule report in the job log and a
count/digest summary before the build directory is cleaned up. Successful releases
include it as a required asset covered by the existing asset
SHA-256 list, including when the registry is empty.

The registry is pinned by the same Git commit as the importer: `source_commit`
normally and the explicit `phase2_implementation_commit` in recovery mode. Both
already participate in exact-provenance reuse, so a registry-only commit requires
a new Phase-2 build. Gradle's JVM resource processing packages changed registry
bytes; `generateLinkerLinks` runs against the whole automatic payload on every
import. The recovery overlay explicitly installs both the implementation and the
resource, including into historical source trees that lacked the resource
directory. The importer verifies the embedded bytes against the workflow's digest.
No Linker engine fingerprint, line-baseline digest, automatic payload, snapshot,
or global provenance schema is changed by this feature.

A normal build must select a `source_commit` containing this importer and registry;
an older source commit is rejected before the expensive DB/model work. Historical
payloads in the explicit recovery path receive the separately pinned overlay.

## Reimport without running NER

`generateLinkerLinks` depends on the generator JVM JAR and does not invoke
LinkerToOtzaria or a model. Given a **coherent copy** of the DB, stable build state,
sidecar and automatic artifacts from the same library build, Phase 2 can be rerun:

```sh
./gradlew :sefariasqlite:generateLinkerLinks \
  -PseforimDb=/absolute/build/seforim.db \
  -PbuildStatePath=/absolute/build/build_state.db \
  -PlinkerArtifacts=/absolute/build/linker/artifacts \
  -PlinkerSidecar=/absolute/build/linker_sidecar.tsv \
  -PlinkerCorrectionsReport=/absolute/build/linker-corrections-report.json \
  -PlinkerStrict=true --no-daemon
```

This replaces the generated LINKER layer in that DB. It does not publish a
library; the existing verification, packaging and release steps still apply.
The normal release workflow keeps its existing producer dispatch and input checks.
With unchanged model/snapshot inputs, that producer can reuse unchanged automatic
records, and Phase 2 still applies the current pinned registry. A full NER rerun
can emit the original broad refs again and receives the same overlay on import.

Normal builds use the embedded registry. An external review fixture can be
selected with `-PlinkerCorrections=/absolute/reviewed.json`, but must also supply
`-PlinkerCorrectionsSha256=<exact lowercase SHA-256 of those bytes>`. The default
resource can also be digest-pinned without an external override. Environment
names are the uppercase property names, for example `LINKERCORRECTIONSSHA256`.
The release path uses the embedded resource and does not accept report content as
an override.

Focused validation (JDK 25 as configured by this repository):

```sh
./gradlew :sefariasqlite:jvmTest \
  --tests '*ApprovedLinkerCorrections*' \
  --tests '*GenerateLinkerLinksTest*' \
  --tests '*LocalLinkerHeadingIntegrationTest*' \
  --tests '*LinkerTargetResolutionTest*' --no-daemon
python3 .github/scripts/test_validate_linker_corrections_report.py
```

These tests run real miniature SQLite imports, repeated imports and regenerated
artifacts, in addition to parser/planner adversarial cases and release-contract
checks. They do not run production NER or approve the target of a real report.
