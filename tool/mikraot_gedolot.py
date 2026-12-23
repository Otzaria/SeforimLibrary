"""Package reviewed layouts without running or modifying the private layout engine.

The source export is a transient private build input, never a distributable library.
Public bundles contain only reviewed page artifacts, their recipe, fonts and receipts.
"""
from __future__ import annotations

import argparse
import bisect
import collections
from concurrent.futures import ProcessPoolExecutor
import contextlib
import copy
import hashlib
from html.parser import HTMLParser
import itertools
import json
import marshal
import os
from pathlib import Path
import re
import shutil
import sqlite3
import tempfile

import fixed_pages as fp

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "fixed-pages" / "mikraot-gedolot"
BOOKS = ("Genesis", "Exodus", "Leviticus", "Numbers", "Deuteronomy")
# Library books that span the whole Torah, each declared by all five editions: Targum Yerushalmi,
# Siftei Chakhamim and Chizkuni. Their line references name the book of the Torah of each line.
WHOLE_TORAH_BOOKS = (3234, 3435, 3698)
TORAH_EDITIONS = {f"mikra-{key.lower()}-complete": section for key, section in zip(BOOKS, fp.TORAH_SECTIONS)}

# {edition: {book: chapters}}: the chapters of the Prophets that the haftarot of each book of the Torah read.
# They follow the engine's own table of readings, which the recipe signs through the engine's commit.
HAFTARAH_CHAPTERS = {
    "mikra-genesis-complete": {
        10: [1, 2, 3, 4], 11: [4], 12: [40, 41, 42, 43, 54, 55], 14: [37], 15: [11, 12, 13, 14], 17: [2, 3],
        18: [1], 26: [1, 2]},
    "mikra-exodus-complete": {
        7: [4, 5], 10: [5, 6, 7, 8, 18], 12: [6, 7, 9, 27, 28, 29], 13: [1, 2, 33, 34, 46], 14: [28, 29, 43]},
    "mikra-leviticus-complete": {
        9: [6, 7], 11: [4, 5, 7], 12: [43, 44], 13: [7, 8, 9, 16, 17, 32], 14: [20, 22, 44], 17: [9]},
    "mikra-numbers-complete": {
        6: [2], 7: [11, 13], 8: [11, 12], 10: [18, 19], 13: [1, 2, 3, 4], 15: [2], 20: [5, 6], 25: [2, 3, 4]},
    "mikra-deuteronomy-complete": {
        6: [1], 9: [22], 12: [1, 40, 49, 50, 51, 52, 54, 55, 60, 61, 62, 63], 15: [14], 16: [2], 20: [7]},
}


def torah_sections(spec):
    """The contract 4 torahSections of an edition: each whole-Torah book it declares, signed for its own book."""
    section = TORAH_EDITIONS.get(spec["id"])
    return {} if section is None else {str(book): section for book in spec["books"] if book in WHOLE_TORAH_BOOKS}


def haftarah_chapters(spec):
    """The contract 4 chapters of an edition: each book of the Prophets it declares, signed for its haftarot."""
    readings = HAFTARAH_CHAPTERS.get(spec["id"], {})
    return {str(book): list(readings[book]) for book in spec["books"] if book in readings}


def file_sha256(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def write_json(path, value):
    Path(path).write_text(fp.canonical(value) + "\n", encoding="utf-8", newline="\n")


@contextlib.contextmanager
def source_connection(database):
    """Keep one read snapshot; a connection supplied by a caller remains theirs."""
    if isinstance(database, sqlite3.Connection):
        yield database
        return
    with contextlib.closing(sqlite3.connect(Path(database).resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        yield db


def edition_specs(registry):
    if isinstance(registry, (str, Path)):
        registry = json.loads(Path(registry).read_text(encoding="utf-8"))
    return list(fp.registry_editions({"editions": registry} if isinstance(registry, list) else registry).values())


def source_fingerprints(db, book_ids):
    inputs = fp.SourceInputs(db)
    return {str(book): fp.consumed_fingerprint(db, book, inputs) for book in sorted(set(book_ids))}


def export_engine_source(database_path, registry, output_db_path):
    """Export the selected books and preparation metadata, preserving contract-3 inputs.

    All original table definitions and indexes remain available. Associations to
    unselected books are omitted; canonical lines, versions, notes, TOCs, DH and
    links between selected books retain their original IDs and encoded bytes.
    """
    specs = edition_specs(registry)
    ids = sorted({book for spec in specs for book in spec["books"]})
    if not ids:
        raise ValueError("A private engine source export needs at least one declared book")
    if any(type(book) is not int or book < 1 for book in ids):
        raise ValueError("Invalid source book ID")
    output = Path(output_db_path)
    if output.exists():
        raise FileExistsError(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix="engine-source-", suffix=".db", dir=output.parent)
    os.close(descriptor)
    try:
        with source_connection(database_path) as source, contextlib.closing(sqlite3.connect(temporary)) as target:
            before = source_fingerprints(source, ids)
            definitions = list(source.execute(
                "SELECT name,sql FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' AND sql IS NOT NULL"))
            tables = {name for name, _ in definitions}
            virtual = {name for name, ddl in definitions if ddl.upper().startswith("CREATE VIRTUAL TABLE")}
            if virtual:
                raise ValueError("Source export requires ordinary SQLite source tables")
            for _, ddl in definitions:
                target.execute(ddl)
            selected = ",".join(map(str, ids))
            lines = f"SELECT id FROM line WHERE bookId IN ({selected})"
            links = f"SELECT id FROM link WHERE sourceBookId IN ({selected}) AND targetBookId IN ({selected})"
            structures = f"SELECT id FROM alt_toc_structure WHERE bookId IN ({selected})"
            entries = f"SELECT id FROM alt_toc_entry WHERE structureId IN ({structures})"
            lookups = {"schema_meta", "zstd_dict", "source", "category", "category_closure", "connection_type",
                       "author", "topic", "pub_place", "pub_date", "generation", "banner"}
            counts = {}
            for name, _ in definitions:
                # Existing layouts are outputs, never inputs to a source rebuild.
                if name.startswith("fixed_page_"):
                    continue
                quoted = '"' + name.replace('"', '""') + '"'
                columns = [row[1] for row in source.execute(f"PRAGMA table_info({quoted})")]
                where = None
                if name in lookups:
                    where = "1"
                elif name == "book":
                    where = f"id IN ({selected})"
                elif name == "line_content":
                    where = f"id IN ({lines})"
                elif name == "version_line":
                    where = f"lineId IN ({lines}) AND versionId IN (SELECT id FROM book_version WHERE bookId IN ({selected}))"
                elif name == "link":
                    where = f"id IN ({links})"
                elif name == "alt_toc_entry":
                    where = f"id IN ({entries})"
                elif name == "alt_toc_entry_number":
                    where = f"altTocEntryId IN ({entries})"
                elif name == "tocText":
                    selectors = []
                    if "tocEntry" in tables:
                        selectors.append(f"SELECT textId FROM tocEntry WHERE bookId IN ({selected})")
                    if "alt_toc_entry" in tables:
                        selectors.append(f"SELECT textId FROM alt_toc_entry WHERE id IN ({entries})")
                    where = f"id IN ({' UNION '.join(selectors)})" if selectors else "0"
                elif "linkId" in columns:
                    where = f"linkId IN ({links})"
                elif "bookId" in columns:
                    book_columns = [c for c in columns if c == "bookId" or c.endswith("BookId")]
                    where = " AND ".join(f'("{c}" IS NULL OR "{c}" IN ({selected}))' for c in book_columns)
                elif "lineId" in columns:
                    where = f"lineId IN ({lines})"
                if where is not None:
                    placeholders = ",".join("?" for _ in columns)
                    target.executemany(f"INSERT INTO {quoted} VALUES ({placeholders})",
                                       source.execute(f"SELECT * FROM {quoted} WHERE {where}"))
                    counts[name] = target.execute(f"SELECT count(*) FROM {quoted}").fetchone()[0]
            for ddl, in source.execute("SELECT sql FROM sqlite_master WHERE type='index' AND sql IS NOT NULL"):
                target.execute(ddl)
            if source_fingerprints(target, ids) != before:
                raise ValueError("Source subset changed canonical content")
            violations = target.execute("PRAGMA foreign_key_check").fetchmany(10)
            if violations:
                raise ValueError(f"Source subset has broken relationships: {violations}")
            receipt = {"version": 1, "privateBuildInputOnly": True, "books": ids,
                       "sourceFingerprints": before, "tableRowCounts": counts}
            if "schema_meta" in tables:
                target.execute("INSERT OR REPLACE INTO schema_meta(key,value) VALUES (?,?)",
                               ("otzaria.fixed_page_engine_subset.v1", fp.canonical(receipt)))
            target.commit()
        os.replace(temporary, output)
        return {**receipt, "sha256": file_sha256(output), "size": output.stat().st_size}
    finally:
        if Path(temporary).exists():
            Path(temporary).unlink()


def _producer_manifest(directory):
    for name in ("manifest.json", "genesis-manifest.json"):
        path = directory / name
        if path.is_file():
            return json.loads(path.read_text(encoding="utf-8"))
    raise ValueError(f"Missing layout manifest for {directory.name}")


def _coverage(input_book):
    result = {}
    for stream in input_book["streams"]:
        for segment in stream["segments"]:
            source = segment["coverage"]
            result[(source["title"], segment["lineIndex"])] = source
    for verse in input_book.get("haftarot", {}).get("verses", {}).values():
        result[(verse["coverage"]["title"], verse["lineIndex"])] = verse["coverage"]
    return result


class _EngineText(HTMLParser):
    """The private engine's word stream: every text node apart, br and hr as a space."""

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts = []

    def handle_starttag(self, tag, attrs):
        if tag in ("br", "hr"):
            self.parts.append(" ")

    def handle_data(self, data):
        self.parts.append(data)


ENGINE_TOKEN = re.compile(r"\S+")


def engine_tokens(content):
    """The engine's token texts in word-ID order; a tag inside a word splits it."""
    parser = _EngineText()
    parser.feed(content)
    parser.close()
    return [match.group() for part in parser.parts for match in ENGINE_TOKEN.finditer(part)]


TAG_LIKE = re.compile(r"<[^>]*>")
LETTERS = re.compile(r"[^\u05d0-\u05ea0-9A-Za-z]")
PARASHA_MARKERS = {"{פ}": "פפפ", "{ס}": "ססס"}


class AnchorError(ValueError):
    """A run anchor that cannot be stated in DAF-FORMAT words; conversion stops."""


class AnchorWords:
    """Maps the engine's token IDs of one source line onto DAF-FORMAT words.

    Both tokenizations keep the line's non-space characters in order, so a token
    is placed by its character offsets. The one known divergence is text that
    looks like a tag (`<word>`): the engine reads it as text, DAF-FORMAT deletes
    it. Such characters are dropped from the mapping; any other difference rejects the line.
    """

    def __init__(self, content):
        self.words = fp.source_words(content)
        tokens = engine_tokens(content)
        engine, daf = "".join(tokens), "".join(self.words)
        self.dropped = []
        if engine != daf:
            self.dropped = [match.span() for match in TAG_LIKE.finditer(engine)]
            if TAG_LIKE.sub("", engine) != daf:
                raise AnchorError("Engine tokens and DAF-FORMAT words disagree on the line's characters")
        self.word_ends = list(itertools.accumulate(len(word) for word in self.words))
        self.token_ends = list(itertools.accumulate(len(token) for token in tokens))
        self.token_starts = [end - len(token) for end, token in zip(self.token_ends, tokens)]

    def _daf_offset(self, offset):
        """The DAF-FORMAT character offset of an engine offset; dropped characters collapse."""
        shift = 0
        for start, end in self.dropped:
            shift += max(0, min(offset, end) - start)
        return offset - shift

    def word_start(self, index):
        return self.word_ends[index] - len(self.words[index])

    def convert(self, first, count):
        """(firstWord, nWords, cut before, cut after, tag-like) in DAF-FORMAT words.

        The words are those that hold the run's first and last characters; the cuts
        are the characters of those words that lie outside the run. A run made only
        of tag-like text points to the word at its position, the one that follows it.
        """
        if first < 0 or count < 1 or first + count > len(self.token_ends):
            raise AnchorError(f"engine anchor {first}+{count} exceeds the line's {len(self.token_ends)} tokens")
        start = self._daf_offset(self.token_starts[first])
        end = self._daf_offset(self.token_ends[first + count - 1])
        word_first = bisect.bisect_right(self.word_ends, start)
        if end <= start:
            return word_first, 1, 0, 0, True
        word_last = bisect.bisect_right(self.word_ends, end - 1)
        return (word_first, word_last - word_first + 1,
                start - self.word_start(word_first), self.word_ends[word_last] - end, False)

    def text(self, first, count, cut_before=0, cut_after=0):
        joined = " ".join(self.words[first:first + count])
        return joined[cut_before:len(joined) - cut_after]


def display_difference(run_text, source_text):
    """The reviewed category of a run whose display differs from its source characters, or None.

    "punctuation": the same letters and digits; the engine drops verse-number
    parentheses, braces, brackets, ?, ! and ¦, or adds a final colon.
    "parasha-marker": {פ} or {ס} drawn as פפפ or ססס.
    """
    if LETTERS.sub("", fp.comparable_text([run_text])) == LETTERS.sub("", fp.comparable_text([source_text])):
        return "punctuation"
    if PARASHA_MARKERS.get(source_text.strip()) == run_text.strip():
        return "parasha-marker"
    return None


def check_anchor(words, run, cut_before=0, cut_after=0):
    """verify_page_v2's word checks for one normalized run, then its text as --check-run-text compares it.

    Returns None for an exact match or the display category of a reviewed
    difference; raises AnchorError otherwise. The run text is compared with the
    characters its engine tokens span, so a run that starts or ends inside a word
    (a large letter, a tag inside a word) matches its own part of that word.
    """
    first, count = run[2][1], run[2][2]
    if first + count > len(words.words):
        raise AnchorError(f"anchor words {first}..{first + count - 1} exceed the line's {len(words.words)} words")
    run_words = fp.WORD.findall(run[0])
    if count != len(run_words):
        raise AnchorError(f"the run has {len(run_words)} words but its anchor names {count}")
    source = words.text(first, count, cut_before, cut_after)
    if fp.comparable_text(run_words) == fp.comparable_text([source]):
        return None
    category = display_difference(run[0], source)
    if category is None:
        raise AnchorError(f"run text {run[0]!r} differs from its anchored words {source!r}")
    return category


def normalize_page_anchors(payload, line_words):
    """Return a copy of payload whose run anchors count DAF-FORMAT words, and a tally.

    `line_words(source)` gives the AnchorWords of a `srcs` entry. Only the second and
    third members of each anchor change; text, flags, geometry and srcs stay as they are.
    The tally counts anchored and changed runs and every reviewed display category.
    """
    # A payload is parsed JSON; marshal copies it exactly, many times faster than deepcopy.
    normalized = marshal.loads(marshal.dumps(payload))
    sources = normalized.get("srcs", [])
    tally = collections.Counter()
    for element_index, element in enumerate(normalized["els"]):
        for run_index, run in enumerate(element["runs"]):
            if len(run) != 3 or run[2] is None:
                continue
            source_index, first, count = run[2]
            source = sources[source_index]
            where = (f"Page {payload['tract']} {payload['page']}, element {element_index}, run {run_index}, "
                     f"line {source['lineIndex']} of {source['title']!r}")
            try:
                words = line_words(source)
                first_word, word_count, cut_before, cut_after, tag_like = words.convert(first, count)
                run[2] = [source_index, first_word, word_count]
                category = "tag-like" if tag_like else check_anchor(words, run, cut_before, cut_after)
            except AnchorError as error:
                raise AnchorError(f"{where}: {error}") from None
            tally["anchoredRuns"] += 1
            tally["changedAnchors"] += (first_word, word_count) != (first, count)
            if category:
                tally[category] += 1
    return normalized, tally


def format_2_coverage(payload, coverage, tally):
    """Give each unanchored text run an explicit null anchor (its text was reviewed as sourceless)
    and return the page's covered ranges once each, ordered by book and line."""
    sources, ranges, seen = payload.get("srcs", []), {}, set()
    for element in payload["els"]:
        for run in element["runs"]:
            if len(run) == 2 and not fp.SPACE_RUN.fullmatch(run[0]):
                # This converter accepts an approved immutable R031 page set,
                # or a reviewed producer manifest whose source pins were checked.
                run.append(None)
                tally["unsourcedRuns"] += 1
            elif len(run) >= 3 and run[2] is not None and run[2][0] not in seen:
                seen.add(run[2][0])
                source = sources[run[2][0]]
                covered = coverage[(source["title"], source["lineIndex"])]
                ranges.setdefault(fp.canonical(covered), covered)
    return sorted(ranges.values(), key=lambda source: (source["bookId"], source["firstLine"], source["lastLine"]))


def check_signed_lines(db, spec, coverage):
    """Every line the engine took into its input lies in the part of its book that the edition signs."""
    for book, scope in fp.recipe_scopes(spec).items():
        allowed = fp.scope_lines(db, book, scope)
        used = {line for source in coverage.values() if source["bookId"] == book
                for line in range(source["firstLine"], source["lastLine"] + 1)}
        if used - allowed:
            raise ValueError(f"{spec['id']}: the engine used lines of book {book} outside its signed "
                             f"part ({scope}): {sorted(used - allowed)[:10]}")


def _write_artifact(db, directory, destination, spec, state, expected_sequence, compression_threads=1):
    import zstandard
    if zstandard.__version__ != fp.PAYLOAD_ZSTANDARD_VERSION:
        raise ValueError(f"Artifact conversion requires zstandard=={fp.PAYLOAD_ZSTANDARD_VERSION}")
    input_book = json.loads((directory / "source-input.json").read_text(encoding="utf-8"))
    coverage = _coverage(input_book)
    check_signed_lines(db, spec, coverage)
    # The token-rich private input can be much larger in memory than this index.
    del input_book
    source_ids, verified = set(spec["books"]), set()
    inputs = fp.SourceInputs(db)
    line_cache = {}

    def line_words(source):
        key = source["title"], source["lineIndex"]
        if key not in line_cache:
            if len(line_cache) > 20000:
                line_cache.clear()
            book = coverage[key]["bookId"]
            line_cache[key] = AnchorWords(inputs.lines(book, key[1], key[1])[0][1])
        return line_cache[key]

    # The reviewed sequence is of the frozen payloads; the artifact's own is recorded beside it.
    sequence, artifact_sequence, decoded = hashlib.sha256(), hashlib.sha256(), hashlib.sha256()
    anchors = collections.Counter()
    count, decoded_size, required = 0, 0, (0, 2, 0)
    temporary = destination.with_name(destination.name + ".partial")
    try:
        # Zstd compresses blocks of 8 MB side by side, while this thread checks the next pages. The
        # bytes depend on the size of the blocks, not on the number of threads.
        parameters = zstandard.ZstdCompressionParameters.from_level(
            19, write_checksum=True, job_size=8 << 20, threads=compression_threads)
        with temporary.open("wb") as file, zstandard.ZstdCompressor(
                compression_params=parameters).stream_writer(file) as writer:
            def emit(value):
                nonlocal decoded_size
                encoded = value.encode("utf-8")
                decoded.update(encoded)
                decoded_size += len(encoded)
                if decoded_size > fp.MAX_ARTIFACT_BYTES:
                    raise ValueError("Converted artifact exceeds the importer transport limit")
                writer.write(encoded)

            header = {"editionId": spec["id"], "formatVersion": 2, "inputHash": state}
            emit(fp.canonical(header)[:-1] + ',"pages":[')
            with (directory / "pages.ndjson").open(encoding="utf-8") as pages:
                for line in pages:
                    row = json.loads(line)
                    payload = row["payload"]
                    if row.get("ordinal") != count:
                        raise ValueError("Layout page ordinals are not consecutive from zero")
                    fp.page_runs(payload)
                    sequence.update(fp.canonical([payload["tract"], payload["page"], count,
                                                  fp.digest(fp.canonical(payload))]).encode() + b"\n")
                    payload, tally = normalize_page_anchors(payload, line_words)
                    anchors.update(tally)
                    covered = format_2_coverage(payload, coverage, anchors)
                    record = {"payload": payload, "coverage": covered}
                    encoded_payload = fp.verify_page_v2(db, record, source_ids, verified, inputs)
                    artifact_sequence.update(fp.canonical([payload["tract"], payload["page"], count,
                                                           fp.digest(encoded_payload)]).encode() + b"\n")
                    required = max(required, fp.required_renderer(payload))
                    if count:
                        emit(",")
                    # fp.canonical(record), without encoding the payload again.
                    emit(f'{{"coverage":{fp.canonical(covered)},"payload":{encoded_payload}}}')
                    count += 1
            emit("]}")
        if not count:
            raise ValueError("No reviewed pages supplied")
        if sequence.hexdigest() != expected_sequence:
            raise ValueError("Conversion changed the reviewed page payload sequence")
        if required > fp.renderer_version(spec["recipe"]["renderer"]):
            raise ValueError("Reviewed pages need a newer renderer than the producer manifest pins")
        os.replace(temporary, destination)
        return {"pageCount": count, "formatVersion": 2, "payloadSequenceSha256": sequence.hexdigest(),
                "artifactPayloadSequenceSha256": artifact_sequence.hexdigest(),
                "anchorWords": {"words": "DAF-FORMAT", **dict(sorted(anchors.items()))},
                "requiredRenderer": fp.version_text(required), "decodedSha256": decoded.hexdigest(),
                "decodedSize": decoded_size, "sha256": file_sha256(destination), "size": destination.stat().st_size}
    finally:
        if temporary.exists():
            temporary.unlink()


def _convert_book(database, job, compression_threads):
    with source_connection(database) as db:
        # Workers open their own snapshots after preflight. Do not stamp pages with
        # an input hash measured from different source content, even on unprinted lines.
        spec, state = job[2:4]
        if not isinstance(database, sqlite3.Connection) and fp.input_state(db, spec, {})[0] != state:
            raise ValueError(f"{spec['id']}: canonical source content changed before conversion")
        return _write_artifact(db, *job, compression_threads=compression_threads)


def _convert_books(database, jobs):
    """The receipts of the artifacts, in order. Books are independent, so those of a library file run together."""
    if not jobs:
        return []
    cpus = getattr(os, "process_cpu_count", os.cpu_count)() or 1
    # Budget both the Python page validator and the Zstd workers of every book.
    workers = 1 if isinstance(database, sqlite3.Connection) else min(len(jobs), max(1, cpus // 2))
    compression_threads = max(1, cpus // workers - 1)
    if workers == 1:
        return [_convert_book(database, job, compression_threads) for job in jobs]
    with ProcessPoolExecutor(workers) as pool:
        return list(pool.map(_convert_book, itertools.repeat(database), jobs, itertools.repeat(compression_threads)))


def compose_fonts(font_manifest, producer, frozen):
    """{font file: SHA-256} the layout was computed with, or None when it used the display fonts;
    R031 used an earlier Taamey D (fonts.json composeFonts)."""
    if frozen:
        return font_manifest.get("composeFonts")
    pin = producer.get("layoutFontPin")
    if pin is None:
        return None
    if not isinstance(pin, dict) or not fp.FONT_FILE.fullmatch(str(pin.get("file"))) \
            or not fp.SHA256.fullmatch(str(pin.get("sha256"))):
        raise ValueError("Invalid producer layout font pin")
    display = {font["file"]: font["sha256"] for font in font_manifest["files"]}
    if display.get(pin["file"]) == pin["sha256"]:
        return None
    return {pin["file"]: pin["sha256"]}


def convert_all(db, final_build_root, output_dir, private_engine_commit, font_directory=None,
                book_keys=None, registry=None, baseline_path=None, font_manifest_path=None):
    """Return a portable candidate bundle; never change source DBs or layout payloads.

    Frozen R031 pages require the independently measured public baseline. A new
    private-engine build requires producer source pins and exact input/page hashes.
    Publication approval belongs to the caller, outside this packaging function.
    """
    if not isinstance(private_engine_commit, str) or not re.fullmatch("[0-9a-f]{40}", private_engine_commit):
        raise ValueError("The private engine must be pinned to a full Git commit")
    baseline_file = Path(baseline_path) if baseline_path else DATA / "approved-r031.json"
    font_file = Path(font_manifest_path) if font_manifest_path else DATA / "fonts.json"
    baseline = json.loads(baseline_file.read_text(encoding="utf-8"))
    font_manifest = json.loads(font_file.read_text(encoding="utf-8"))
    fonts = font_manifest["files"]
    licenses = DATA / "font-licenses"
    for name, receipt in font_manifest.get("licenseFiles", {}).items():
        path = (licenses / name).resolve()
        if not path.is_relative_to(licenses.resolve()) or file_sha256(path) != receipt["sha256"]:
            raise ValueError(f"Font license/source file {name!r} differs from its reviewed manifest")
    keys = list(book_keys) if book_keys is not None else list(BOOKS)
    if not keys or len(set(keys)) != len(keys) or any(key not in BOOKS for key in keys):
        raise ValueError("Choose distinct known Pentateuch books")
    requested = {spec["id"]: spec for spec in edition_specs(registry)} if registry is not None else None
    if requested is not None:
        fp.check_groups(requested)
    output, final_root = Path(output_dir), Path(final_build_root)
    output.mkdir(parents=True, exist_ok=True)
    layout_license = DATA / "LICENSE"
    if not layout_license.is_file():
        raise ValueError("The original layout data license is missing")
    if (output / "LICENSE").resolve() != layout_license.resolve():
        shutil.copyfile(layout_license, output / "LICENSE")
    source_fonts = Path(font_directory) if font_directory else ROOT / "fixed-pages" / "fonts"
    font_output = output / "fonts"
    font_output.mkdir(exist_ok=True)
    for font in fonts:
        path = source_fonts / font["file"]
        if file_sha256(path) != font["sha256"]:
            raise ValueError(f"Font {font['file']} differs from the reviewed font manifest")
        if (font_output / path.name).resolve() != path.resolve():
            shutil.copyfile(path, font_output / path.name)
    if licenses.is_dir() and (output / "font-licenses").resolve() != licenses.resolve():
        shutil.copytree(licenses, output / "font-licenses", dirs_exist_ok=True)
    specs, jobs, receipts = [], [], []
    with source_connection(db) as source:
        cache = {}
        for key in keys:
            directory = final_root / key
            approved = baseline["books"][key]
            producer = _producer_manifest(directory)
            page_sha, input_sha = file_sha256(directory / "pages.ndjson"), file_sha256(directory / "source-input.json")
            frozen = page_sha == approved["pagesSha256"] and input_sha == approved["inputSha256"]
            expected_sources = ({str(book): baseline["sourceFingerprints"][str(book)] for book in approved["books"]}
                                if frozen else producer.get("sourceFingerprints"))
            if not frozen:
                if (not isinstance(expected_sources, dict) or not expected_sources
                        or producer.get("pagesSha256") != page_sha or producer.get("inputSha256") != input_sha
                        or not fp.SHA256.fullmatch(producer.get("payloadSequenceSha256", ""))):
                    raise ValueError(f"{key}: new layouts need exact producer content and source receipts")
                if producer.get("engineCommit") != private_engine_commit:
                    raise ValueError(f"{key}: producer engine commit does not match the pinned engine")
            books = sorted(int(book) for book in expected_sources)
            if source_fingerprints(source, books) != expected_sources:
                raise ValueError(f"{key}: canonical source content changed; rebuild and review are required")
            edition_id = approved["editionId"]
            if requested is not None and edition_id not in requested:
                raise ValueError(f"{key}: edition was not requested by the registry")
            required = approved["requiredRenderer"] if frozen else producer.get("requiredRenderer")
            fp.renderer_version(required)
            compose = compose_fonts(font_manifest, producer, frozen)
            recipe = {"contract": 3, "generator": private_engine_commit,
                      "rules": {"approvedTypographySha256": approved["approvedTypographySha256"]},
                      "renderer": required + "+" + private_engine_commit,
                      "fonts": {font["file"]: font["sha256"] for font in fonts},
                      "pageWidth": approved["pageWidth"], "pageHeight": approved["pageHeight"]}
            if compose is not None:
                recipe["composeFonts"] = compose
            producer_receipt = {"engineCommit": private_engine_commit, "pagesSha256": page_sha,
                                "inputSha256": input_sha, "historicalR031": frozen,
                                "sourceFingerprints": expected_sources}
            inventory = producer.get("inventorySha256") or producer.get("provenance", {}).get("inventorySha256")
            if inventory is not None:
                if not isinstance(inventory, str) or not fp.SHA256.fullmatch(inventory):
                    raise ValueError("Invalid private engine inventory digest")
                producer_receipt["inventorySha256"] = inventory
            if requested is not None:
                previous_spec = requested[edition_id]
                if set(previous_spec["books"]) != set(books):
                    raise ValueError("Producer dependencies changed; update and review the public registry first")
                if previous_spec["recipe"]["generator"] != private_engine_commit:
                    raise ValueError("Engine commit changed; update and review the public registry first")
                if previous_spec["recipe"]["fonts"] != recipe["fonts"]:
                    raise ValueError("Font pins changed; update and review the public registry first")
                if previous_spec["recipe"].get("composeFonts") != compose:
                    raise ValueError("Composition font changed; update and review the public registry first")
                recipe = copy.deepcopy(previous_spec["recipe"])
                books = list(previous_spec["books"])
            title = source.execute("SELECT title FROM book WHERE id=?", (approved["books"][0],)).fetchone()[0]
            spec = {"id": edition_id, "title": "מקראות גדולות — ספר " + title, "books": books,
                    "formatVersion": 2, "recipe": recipe, "artifact": edition_id + ".json.zst",
                    "productionReceipt": producer_receipt,
                    "embedFonts": [{k: font[k] for k in ("file", "license", "bold") if k in font} for font in fonts]}
            if requested is not None and "presentation" in previous_spec:
                spec["presentation"] = copy.deepcopy(previous_spec["presentation"])
            fp.declared_fonts(spec)
            state, _ = fp.input_state(source, spec, cache)
            destination = output / spec["artifact"]
            if destination.exists():
                raise FileExistsError(destination)
            expected_sequence = approved["payloadSequenceSha256"] if frozen else producer["payloadSequenceSha256"]
            specs.append(spec)
            jobs.append((directory, destination, spec, state, expected_sequence))
            receipts.append(({"editionId": edition_id, "artifact": spec["artifact"], "inputHash": state,
                              "pagesSha256": page_sha, "inputSha256": input_sha, "historicalR031": frozen},
                             approved["pageCount"] if frozen else producer.get("pageCount")))
    artifacts = []
    for (receipt, page_count), artifact in zip(receipts, _convert_books(db, jobs)):
        if artifact["pageCount"] != page_count:
            raise ValueError("Converted page count differs from the reviewed producer")
        artifacts.append({**receipt, **artifact})
    bundle_registry = {"editions": specs}
    registry_path = output / "registry.json"
    write_json(registry_path, bundle_registry)
    files = {path.relative_to(output).as_posix(): {"sha256": file_sha256(path), "size": path.stat().st_size}
             for path in sorted(output.rglob("*")) if path.is_file() and path.name != "bundle-manifest.json"}
    manifest = {"version": 1, "engineCommit": private_engine_commit,
                "approvedBaselineSha256": file_sha256(baseline_file), "editions": artifacts, "files": files}
    manifest_path = output / "bundle-manifest.json"
    write_json(manifest_path, manifest)
    return {"registry": bundle_registry, "registryPath": str(registry_path.resolve()), "manifest": manifest,
            "manifestPath": str(manifest_path.resolve()),
            "artifactFiles": [str((output / item["artifact"]).resolve()) for item in artifacts]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subcommands = parser.add_subparsers(dest="command", required=True)
    source = subcommands.add_parser("export-source", help="Create a transient private engine source subset")
    source.add_argument("--db", type=Path, required=True)
    source.add_argument("--registry", type=Path, required=True)
    source.add_argument("--output", type=Path, required=True)
    convert = subcommands.add_parser("convert", help="Package reviewed private-engine output")
    convert.add_argument("--db", type=Path, required=True)
    convert.add_argument("--build-root", type=Path, required=True)
    convert.add_argument("--output", type=Path, required=True)
    convert.add_argument("--engine-commit", required=True)
    convert.add_argument("--font-directory", type=Path)
    convert.add_argument("--book", dest="books", action="append", choices=BOOKS)
    convert.add_argument("--registry", type=Path)
    args = parser.parse_args()
    if args.command == "export-source":
        print(fp.canonical(export_engine_source(args.db, args.registry, args.output)))
    elif args.command == "convert":
        result = convert_all(args.db, args.build_root, args.output, args.engine_commit,
                             args.font_directory, args.books, args.registry)
        print(fp.canonical({k: v for k, v in result.items() if k != "registry"}))


if __name__ == "__main__":
    main()
