# Shita Mekubetzet on Ketubot: source completion and update verification

This verification concerns [otzaria#6006](https://github.com/Otzaria/otzaria/issues/6006).
The completion replaces the explicit gap in **8b:3** and completes **9a:1**. It
also moves the existing 9a tail out of 8b:3. It keeps both canonical addresses,
all headings and the physical line count. The two changed content identities
must be rebuilt through the normal library pipeline.

The text is taken from Wikisource revisions
[1055143](https://he.wikisource.org/w/index.php?oldid=1055143) and
[1055144](https://he.wikisource.org/w/index.php?oldid=1055144), under CC BY-SA 4.0.
The runtime resources' `provenance.json` records the exact source ranges,
SHA256 values, license and transformation recipe. Both original Sefaria
segments must match before either is changed. Editorial metadata replacement
retains the attribution only on a book that already contains this completion.

## Regular regression tests

`SefariaKetubotSourceCompletionTest` is part of `:sefariasqlite:jvmTest`.
Its tests cover the public payload reader, both input guards, address and
natural-key stability, source-word parity, metadata replacement and character
offsets. The LINKER cases call the real `GenerateLinkerLinksKt.main` entry
point. The record for published link **10126626** is explicitly reconstructed
from the v41 link/anchor and byte-identical source; it is not described as a
downloaded full LINKER artifact.

An old source hash is usable only after checking the exact book/source/context
and the SHA256 of the complete 20,819-unit line, including the inserted prefix,
moved tail and original suffix. The normal hash check still runs on the suffix
after the measured 20,318-unit prefix. This verifier lives in the already
overlaid Phase-2 file, so recovery on an older pinned payload does not depend
on the new source reader or resources. A current full-line hash has zero
shift. Missing or unrelated hashes, changed text and another identity are
rejected together with their links and anchors.

```sh
./gradlew :sefariasqlite:jvmTest --tests '*SefariaKetubotSourceCompletionTest' \
  --no-daemon --no-parallel --max-workers=1 --no-configuration-cache \
  -Dorg.gradle.jvmargs=-Xmx2g -Pkotlin.compiler.execution.strategy=in-process
```

## Reproduce the bounded published-library update

Prerequisites are the project's Java toolchain, Python 3.14 for its standard
`compression.zstd` module, and the **v41 / schema 7** release DB. Verify the
compressed release against SHA256
`f768b8f871d51b3f97eac3a0c508a4d4b11f8620c42a2d5dc30da839ecd954ec`
before extraction. The source release is
[SeforimLibrary v41](https://github.com/Otzaria/SeforimLibrary/releases/tag/v41).
No network or full corpus build is performed by the commands below.

Run from a stable checkout of this PR. Set `V41_DB` to the verified SQLite
file and `ISSUE6006_WORK` to an empty output directory outside the checkout.
The extraction opens the source DB read-only and refuses to replace an
existing `before.db`.

```sh
export ISSUE6006_BUILDER_ROOT="$PWD"
export ISSUE6006_FIXTURE="$ISSUE6006_WORK/fixture"
export ISSUE6006_EVIDENCE="$ISSUE6006_WORK/evidence"
verification=generator/sefariasqlite/verification/issue6006
python3.14 "$verification/prepare_roundtrip.py" \
  --db "$V41_DB" --output "$ISSUE6006_FIXTURE"

python3.14 "$verification/run_gradle.py" reader-red
python3.14 "$verification/run_gradle.py" linker-red
python3.14 "$verification/run_gradle.py" green
python3.14 "$verification/run_gradle.py" regression
python3.14 "$verification/verify_line_keys.py" \
  --db "$V41_DB" --fixture "$ISSUE6006_FIXTURE"
```

The RED runs temporarily restore only the relevant product file from the
recorded base commit. Each writes a durable backup first, restores it in a
`finally` block and verifies its SHA256. RED is accepted only if the selected
test reaches an assertion failure, not a compiler failure. The runner copies
the verification test into the JVM test directory for that invocation and
removes its own copy afterward. Logs and JUnit results go to the evidence
directory.

The extracted fixture contains the published catalog, the **84 actual links**
in the boundary sample (Shita line indices 318–347), **21 LINKER anchors**,
**15 preview ranges**, all their endpoints, and heading ancestors. Index 317 is
also included so the personal-note search sees its complete nearby window:
174 sampled line rows in total. The reader's verified output is projected onto the two
published addresses. The real allocator assigns the two changed line keys
and the 17 dependent link keys; all 84 logical relationships are preserved.
Only the anchor of link 10126626 receives the measured prefix shift. The
remaining 20 anchors retain their original offsets.

The next DB is a bounded projection, not a complete library rebuild. Its
allocator seed is reconstructed from the sample and uses isolated counters,
so its new numerical IDs do not predict IDs in a future release. The fixture
asserts unchanged book identities, addresses, headings, unrelated catalog
data, sampled text bytes and range endpoints. `PatchDbProducer` then creates
the delta, and the Kotlin `PatchApplier` verifies its logical hash and foreign
keys against the projected next DB.

The final read-only check scans the affected book's 2,947 published lines using
its book index. Each original changed content occurs only once, and neither
completed content already exists. This rules out a change to the occurrence
component of another line's natural key; it does not scan the full corpus.

## Verify the actual Dart consumer and personal references

Use an app checkout with its existing dependencies installed. Set `APP_ROOT`
to that checkout and retain `ISSUE6006_FIXTURE` from the previous step. This
does not change the app's source or dependencies; the test is copied only to
its generated `build/` directory.

```sh
mkdir -p "$APP_ROOT/build"
cp "$ISSUE6006_BUILDER_ROOT/$verification/issue6006_reference_roundtrip_test.dart" \
  "$APP_ROOT/build/issue6006_reference_roundtrip_test.dart"
export ISSUE6006_CONSUMER_HEAD="$(git -C "$APP_ROOT" rev-parse HEAD)"
cd "$APP_ROOT"
flutter test --no-pub --concurrency=1 build/issue6006_reference_roundtrip_test.dart
```

The four tests apply the real patch through the app's pinned updater, compare
its resulting tables and logical hash, and decode the patched compressed
line content through `LineContentCodec`. They then exercise the existing
`PersonalNotesService` for two distinct cases:

- A word-anchored note on the moved tail follows it from physical line 323
  to 325, using the app's existing nearby-line lookup.
- A note on the original 9a:1 text remains on physical line 325 and resolves
  after the newly inserted prefix.

Bookmarks remain at the original two canonical addresses, with zero-based
indices 322 and 324. These personal-note anchors are separate from the 21
library LINKER anchors. The output records the exact app HEAD, patch SHA256,
logical result hash and touched books for the search-index refresh path.

No app release, library release or upstream merge is performed here. The
normal publisher must regenerate the library and its patch after merging
the importer change.
