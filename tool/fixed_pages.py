"""Import reviewed fixed-page artifacts and report editions requiring a rebuild.

The layout generator is deliberately external. Recipes and reviewed artifacts are
library inputs; all published rows travel inside seforim.db and its normal deltas.
"""
import argparse
import base64
import hashlib
import html
import io
import json
from pathlib import Path
import sqlite3
import re
import sys
import unicodedata

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = json.loads((ROOT / "fixed-page-schema.json").read_text(encoding="utf-8"))
# Contract 2 signs every library table reachable from a declared book. Contract 3
# signs only the book identity and line content a layout consumes; a recipe opts in.
DEFAULT_CONTRACT = 2
CONTRACTS = (2, 3, 4)
# Contract 4: a book that spans the five books of the Torah may be signed for one of them (recipe torahSections),
# and a book of which a layout takes a few chapters may be signed for those alone (recipe chapters).
TORAH_SECTIONS = ("בראשית", "שמות", "ויקרא", "במדבר", "דברים")
HEBREW_NUMERAL = re.compile("(?!$)ת*[קרש]?(?:טו|טז|[יכלמנסעפצ]?[א-ט]?)")
HEBREW_VALUES = dict(zip("אבגדהוזחטיכלמנסעפצקרשת", (*range(1, 10), *range(10, 100, 10), *range(100, 500, 100))))
# Edition IDs name artifact files in an artifact directory, so they must be plain file names.
FILE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
# Format 1 stores the page JSON as text with one coverage record per run. Format 2
# stores one Zstd frame per page and a per-page source list; each run classifies itself.
DEFAULT_FORMAT = 1
FORMATS = (1, 2)
# Format 2 frames use the library's frozen line dictionary and one pinned encoder,
# so an unchanged page always encodes to the same bytes and the delta stays empty.
PAYLOAD_ZSTANDARD_VERSION = "0.25.0"
PAYLOAD_LEVEL = 19
# The reader's cap for one decoded frame (LineContentCodec.maxLineBytes).
MAX_PAYLOAD_BYTES = 16 * 1024 * 1024
# The outer artifact may contain a whole book, independently of the per-page cap.
MAX_ARTIFACT_BYTES = 1024 * 1024 * 1024
# Format 1 stores pages and per-run coverage uncompressed; a larger edition must use format 2.
MAX_FORMAT_1_ARTIFACT_BYTES = 64 * 1024 * 1024
# Must equal LineContentCompression.DICT_SHA256; a test keeps the two in step.
LINE_DICTIONARY_SHA256 = "7b08b7c3534c9f9cd0e8f18414b4326aeeb64cfd574cc0f12d83b6f92bd6a396"
# A format 2 run of only U+0020 spaces (or no text) carries no source classification.
SPACE_RUN = re.compile(" *")
INT64 = 1 << 63
# An embedded font is named by its file name without the extension, as pages name it in `fonts`.
FONT_FILE = re.compile(r"([A-Za-z0-9][A-Za-z0-9._-]{0,127})\.(?:ttf|otf)")
SHA256 = re.compile(r"[0-9a-f]{64}")
# releaseAsset pins an edition artifact to one asset of an immutable public GitHub release.
RELEASE_PIN_KEYS = frozenset({"repo", "tag", "name", "sha256", "bytes", "decodedSha256", "inputHash"})
RELEASE_REPO = re.compile(r"[A-Za-z0-9-]{1,39}/[A-Za-z0-9._-]{1,100}")
RELEASE_TAG = re.compile(r"[A-Za-z0-9._-]{1,150}")
# Licenses that let the library ship a font file to every user. A font under any other
# terms, written permission included, is added here only after review.
REDISTRIBUTABLE_FONT_LICENSES = frozenset({
    "OFL-1.1", "Apache-2.0", "MIT", "CC0-1.0", "Ubuntu-font-1.0", "LPPL-1.3c",
    "GPL-2.0-or-later WITH Font-exception-2.0", "GPL-3.0-or-later WITH Font-exception-2.0",
    "GPL-2.0-only", "GPL-2.0-only WITH Font-exception-2.0",
})
# recipe.renderer pins a tzurat_hadaf release; an optional +revision names an exact build of it.
RENDERER_PIN = re.compile(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(?:\+[0-9A-Za-z.-]+)?")
# The oldest renderer this importer describes: page v1 with `srcs` and run sources.
RENDERER_BASE = (0, 2, 0)
# Page payload v2 adds diagrams; an element with a diagram requires it.
PAYLOAD_VERSIONS = (1, 2)
DIAGRAM_CLASS = "diagram"
RULE_CLASS = "rule"
# Everything tzurat_hadaf's DAF-FORMAT.md defines. A format 2 page with anything else is refused,
# because the renderer ignores what it does not know and the mistake would pass unseen.
PAGE_KEYS = frozenset({"v", "tract", "page", "w", "h", "boldEm", "leadEm", "rashiEm", "stretch", "track",
                       "fonts", "faces", "styles", "srcs", "els"})
ELEMENT_KEYS = frozenset({"c", "r", "l", "t", "w", "h", "fs", "bw", "ta", "jc", "dw", "df", "track", "ink", "short",
                          "dk", "db", "si", "so", "fonts", "diagram", "runs", "s", "natural", "gaps", "rows", "pitch"})
# The element keys a page's `styles` entry may share.
STYLE_KEYS = frozenset({"c", "w", "h", "dw", "fs", "bw", "ta", "jc", "df", "track", "fonts", "natural", "pitch",
                        "dk", "db", "si"})
SOURCE_KEYS = frozenset({"ref", "title", "lineIndex"})
FACE_KEYS = frozenset({"font", "size", "features"})
FONT_ROLES = frozenset({"square", "rashi", "title"})
DIAGRAM_KEYS = frozenset({"w", "h", "bits", "source"})
TEXT_ALIGNS = frozenset({"left", "right", "center", "justify"})
# A font size is a percentage of the page width and the `Em` keys multiply it. Pages use less than 5;
# the renderer cannot lay out an absurd size.
MAX_FONT_SIZE = 100
# An edition's registry entry. productionReceipt is the producer's own record, which the importer does not read.
EDITION_KEYS = frozenset({"id", "title", "books", "recipe", "formatVersion", "artifact", "releaseAsset", "embedFonts",
                          "emptyPages", "exactText", "presentation", "productionReceipt"})
# What an edition declares for the reader's interface, outside the recipe.
PRESENTATION_KEYS = frozenset({"group", "primaryBooks", "firstSide"})
GROUP_KEYS = frozenset({"id", "title", "order"})
FIRST_SIDES = ("left", "right")
CLASS_TOKENS = frozenset({"line", "head", "header", "g", "r", "t", "mg", "sq", "ragged", "single", "catch", "center",
                          "fit", "daf", "mg-title", "dropword", "special", DIAGRAM_CLASS, RULE_CLASS,
                          "short-translation"})
RUN_FLAGS = frozenset({"b", "lead", "small", "mk", "cap", "rashi", "square", "title", "hang", "chapter",
                       "commentary-verse"})
FEATURE_TAG = re.compile("[ -~]{4}")
# Dart's isSpaceUnit set; Python's str.split would also split on U+001C-U+001F.
SPACE_UNITS = "\u0009-\u000D\u0020\u0085\u00A0\u1680\u2000-\u200A\u2028\u2029\u202F\u205F\u3000\uFEFF"
BLANK_TEXT = re.compile(f"[{SPACE_UNITS}]*")
# A run anchor counts words in its source line as DAF-FORMAT.md defines them.
WORD = re.compile(f"[^{SPACE_UNITS}]+")
BLOCK_TAG = re.compile(r"<\s*/?\s*(?:br|p|div|li|h[1-6])\b[^>]*>", re.IGNORECASE)
TAG = re.compile(r"<[^>]*>")
NIKUD = re.compile("[\u0591-\u05BD\u05BF\u05C1\u05C2\u05C4\u05C5\u05C7]")
NOT_LETTERS = re.compile(r"[\W_]+")
# A printed word of word joiners only stands in place of a source word the page hides.
HIDDEN_WORD = re.compile("\u2060+")
FINALS = str.maketrans("ךםןףץ", "כמנפצ")
SURROGATE = re.compile("[\ud800-\udfff]")


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(value):
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def ensure_schema(db):
    for table in SCHEMA["tables"]:
        db.execute(table["ddl"])
    migrate_inline_fonts(db)
    for statement in SCHEMA["indexes"]:
        db.execute(statement)


def migrate_inline_fonts(db):
    """Upgrade pre-release schema-8 fonts without changing edition pins or page data."""
    if "data" not in {r[1] for r in db.execute("PRAGMA table_info(fixed_page_font)")}:
        return
    db.execute("SAVEPOINT shared_font_migration")
    try:
        for expected, data in db.execute("SELECT sha256,data FROM fixed_page_font"):
            if not isinstance(data, bytes) or hashlib.sha256(data).hexdigest() != expected:
                raise ValueError("Stored inline font does not match its SHA-256")
            existing = db.execute("SELECT data FROM fixed_page_font_data WHERE sha256=?", (expected,)).fetchone()
            if existing is not None and existing[0] != data:
                raise ValueError("Stored shared font does not match its SHA-256")
            db.execute("INSERT OR IGNORE INTO fixed_page_font_data VALUES (?,?)", (expected, data))
        db.execute("ALTER TABLE fixed_page_font RENAME TO fixed_page_font_inline")
        ddl = next(t["ddl"] for t in SCHEMA["tables"] if t["name"] == "fixed_page_font")
        db.execute(ddl)
        db.execute("INSERT INTO fixed_page_font SELECT editionId,name,sha256,boldName FROM fixed_page_font_inline")
        db.execute("DROP TABLE fixed_page_font_inline")
    except BaseException:
        db.execute("ROLLBACK TO shared_font_migration")
        raise
    finally:
        db.execute("RELEASE shared_font_migration")


class SourceInputs:
    """Readers and Zstd contexts for one SQLite snapshot."""
    # --check-run-text: warn when an anchored run's text differs from the words it names.
    check_run_text = False

    def __init__(self, db):
        self.db = db
        self.tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        self._shapes = {}
        self._decompressors = {}
        self._words = {}
        self._references = {}
        self._targets = {}
        self._zstd = None
        if "line_content" in self.tables:
            self.line_text = "lc.content"
            self.line_join = "JOIN line_content lc ON lc.id=l.id"
        else:
            self.line_text = "l.content"
            self.line_join = ""

    def shape(self, table):
        if table not in self._shapes:
            info = self.db.execute(f'PRAGMA table_info("{table}")').fetchall()
            columns = sorted(row[1] for row in info)
            primary_key = [r[1] for r in sorted(info, key=lambda r: r[5]) if r[5]]
            self._shapes[table] = columns, primary_key
        return self._shapes[table]

    def decode(self, value):
        if not isinstance(value, bytes):
            return value
        if self._zstd is None:
            try:
                import zstandard
            except ImportError as error:
                raise RuntimeError("Compressed library inputs require zstandard") from error
            self._zstd = zstandard
        try:
            dict_id = self._zstd.get_frame_parameters(value).dict_id
            if dict_id not in self._decompressors:
                dictionary = None
                if dict_id:
                    row = (self.db.execute("SELECT dict FROM zstd_dict WHERE id=?", (dict_id,)).fetchone()
                           if "zstd_dict" in self.tables else None)
                    if row is None:
                        raise ValueError(f"Missing Zstd dictionary {dict_id}")
                    dictionary = self._zstd.ZstdCompressionDict(row[0])
                    if dictionary.dict_id() != dict_id:
                        raise ValueError(f"Incorrect Zstd dictionary {dict_id}")
                self._decompressors[dict_id] = self._zstd.ZstdDecompressor(dict_data=dictionary)
            return self._decompressors[dict_id].decompress(value, max_output_size=16*1024*1024).decode("utf-8")
        except self._zstd.ZstdError as error:
            raise ValueError("Unrecognised compressed source") from error

    def lines(self, book_id, first=None, last=None):
        where, args = "l.bookId=?", [book_id]
        if first is not None:
            where += " AND l.lineIndex BETWEEN ? AND ?"
            args.extend((first, last))
        rows = self.db.execute(
            f"SELECT l.lineIndex,{self.line_text} FROM line l {self.line_join} "
            f"WHERE {where} ORDER BY l.lineIndex,l.id", args)
        return [[index, self.decode(text)] for index, text in rows]

    def words(self, book_id, line):
        """The words of one source line; verify_source has already required the line to exist."""
        key = book_id, line
        if key not in self._words:
            if len(self._words) > 4096:
                self._words.clear()
            self._words[key] = source_words(self.lines(book_id, line, line)[0][1])
        return self._words[key]

    def reference(self, book_id, line):
        """The heRef of one source line, "" when it has none, as the reader compares it. Each book is read once."""
        if book_id not in self._references:
            self._references[book_id] = dict(
                self.db.execute("SELECT lineIndex,heRef FROM line WHERE bookId=?", (book_id,)))
        return self._references[book_id].get(line) or ""

    def target_problem(self, title, ref):
        """Why (title, ref) does not name exactly one line, or None. Each target book is read once."""
        if title not in self._targets:
            books = self.db.execute("SELECT id FROM book WHERE title=? LIMIT 2", (title,)).fetchall()
            counts = {}
            if len(books) == 1:
                for reference, in self.db.execute("SELECT heRef FROM line WHERE bookId=?", books[0]):
                    counts[reference] = counts.get(reference, 0) + 1
            self._targets[title] = len(books), counts
        books, counts = self._targets[title]
        if books != 1:
            return f"target book {title!r} " + ("is not unique in" if books else "is missing from") + " the library"
        if counts.get(ref, 0) != 1:
            return f"target {ref!r} " + ("is not unique in" if ref in counts else "is missing from") + f" {title!r}"
        return None


def source_words(content):
    """Tags vanish, block tags become a space; then entities are decoded and whitespace splits words."""
    return WORD.findall(html.unescape(TAG.sub("", BLOCK_TAG.sub(" ", content))))


def comparable_text(words):
    return NIKUD.sub("", " ".join(words)).translate(FINALS)


def letters(word):
    """The letters and digits of a word: no nikud, cantillation or punctuation, and final forms folded."""
    return NOT_LETTERS.sub("", unicodedata.normalize("NFKD", word)).translate(FINALS)


def plain(word):
    """A word with its punctuation, in the form that run_text_problem compares."""
    return unicodedata.normalize("NFKD", word).replace("\u2060", "")


def run_text_problem(printed, official, differs):
    """Why a run's words contradict its anchor, or None.

    A run may start or end inside a source word. Punctuation does not matter, but a word of punctuation alone
    stands for a lettered source word only when it is that part of it. An anchor that declares a difference
    must not name equal words.
    """
    if differs:
        if len(printed) == len(official) and all(letters(a) == letters(b) for a, b in zip(printed, official)):
            return "run text equals its source, but its anchor declares a difference"
        return None
    last = len(printed) - 1
    for i, (word, whole) in enumerate(zip(printed, official)):
        if HIDDEN_WORD.fullmatch(word):
            continue
        part, full = letters(word), letters(whole)
        if full and not part:
            part, full = plain(word), plain(whole)
        if i == 0:
            matches = part in full if last == 0 else full.endswith(part)
        else:
            matches = full.startswith(part) if i == last else part == full
        if not matches:
            return "run text differs from its anchored words"
    return None


# Every selector is scoped to the official book(s) the recipe declares. Lookup
# tables are reached through their associations, so an unrelated name change
# cannot invalidate all editions. Protection and banner tables are read live.
_LINE_IDS = "SELECT id FROM line WHERE bookId=:book"
_LINKS = "sourceBookId=:book OR targetBookId=:book"
_LINK_IDS = f"SELECT id FROM link WHERE {_LINKS}"
_STRUCTURES = "SELECT id FROM alt_toc_structure WHERE bookId=:book"
_ALT_ENTRIES = f"structureId IN ({_STRUCTURES})"
_SOURCE_TABLES = {
    "line_note": f"lineId IN ({_LINE_IDS})",
    "line_ref": "bookId=:book",
    "line_dh": "bookId=:book",
    "line_divine_name": f"lineId IN ({_LINE_IDS})",
    "line_note_divine_name": f"lineId IN ({_LINE_IDS})",
    "tocEntry": "bookId=:book",
    "line_toc": f"lineId IN ({_LINE_IDS})",
    "alt_toc_structure": "bookId=:book",
    "alt_toc_entry": _ALT_ENTRIES,
    "alt_toc_entry_number": f"altTocEntryId IN (SELECT id FROM alt_toc_entry WHERE {_ALT_ENTRIES})",
    "line_alt_toc": f"lineId IN ({_LINE_IDS})",
    "link": _LINKS,
    "link_anchor": f"linkId IN ({_LINK_IDS})",
    "link_range": f"linkId IN ({_LINK_IDS})",
    "link_coverage": f"linkId IN ({_LINK_IDS})",
    "link_suppressed_side": f"linkId IN ({_LINK_IDS})",
    "connection_type": f"id IN (SELECT connectionTypeId FROM link WHERE {_LINKS})",
    "book_base_text": "bookId=:book OR baseBookId=:book",
    "default_commentator": "bookId=:book OR commentatorBookId=:book",
    "default_targum": "bookId=:book OR targumBookId=:book",
    "book_acronym": "bookId=:book",
    "book_version": "bookId=:book",
    "source": "id IN (SELECT sourceId FROM book WHERE id=:book)",
    "category": """id IN (
        WITH RECURSIVE tree(id) AS (
            SELECT categoryId FROM book WHERE id=:book UNION
            SELECT c.parentId FROM category c JOIN tree ON c.id=tree.id WHERE c.parentId IS NOT NULL
        ) SELECT id FROM tree)""",
    "author": "id IN (SELECT authorId FROM book_author WHERE bookId=:book)",
    "topic": "id IN (SELECT topicId FROM book_topic WHERE bookId=:book)",
    "pub_place": "id IN (SELECT pubPlaceId FROM book_pub_place WHERE bookId=:book)",
    "pub_date": "id IN (SELECT pubDateId FROM book_pub_date WHERE bookId=:book)",
}


def source_lines(db, book_id, first=None, last=None, inputs=None):
    return (inputs or SourceInputs(db)).lines(book_id, first, last)


def fingerprint(db, book_id, inputs=None):
    inputs = inputs or SourceInputs(db)
    hasher = hashlib.sha256()
    params = {"book": book_id}

    def section(name, columns, query, decode_column=None):
        # The tags and escaped JSON/newline boundaries make the streamed encoding
        # unambiguous. SQL orders by stable keys only, never by compressed bytes.
        hasher.update(b"T" + canonical([name, columns]).encode() + b"\n")
        position = columns.index(decode_column) if decode_column else None
        for row in db.execute(query, params):
            if position is not None:
                row = list(row)
                row[position] = inputs.decode(row[position])
            hasher.update(b"R" + canonical(row).encode() + b"\n")

    # leadsShelf and unlisted affect the library tree only; they never change a page.
    book_columns = [col for col in inputs.shape("book")[0] if col not in ("contentHash", "leadsShelf", "unlisted")]
    if db.execute("SELECT 1 FROM book WHERE id=:book", params).fetchone() is None:
        raise ValueError(f"Missing source book {book_id}")
    section("book", book_columns, f"SELECT {','.join(book_columns)} FROM book WHERE id=:book")

    line_columns = sorted(set(inputs.shape("line")[0]) | {"content"})
    projection = ",".join(inputs.line_text if col == "content" else f'l."{col}"' for col in line_columns)
    section("line", line_columns, f"SELECT {projection} FROM line l {inputs.line_join} "
            "WHERE l.bookId=:book ORDER BY l.lineIndex,l.id", "content")

    for table, where in _SOURCE_TABLES.items():
        if table not in inputs.tables:
            continue
        columns, primary_key = inputs.shape(table)
        projection = ",".join(f'"{col}"' for col in columns)
        order = ",".join(f'"{col}"' for col in primary_key)
        section(table, columns, f'SELECT {projection} FROM "{table}" WHERE {where} ORDER BY {order}',
                "body" if table == "line_note" else None)

    if "generation" in inputs.tables:
        # The release pipeline remaps generation IDs after import; a rename or
        # reassignment matters to a layout, an ID remap preserving its name does not.
        section("generation", ["name"], "SELECT g.name FROM generation g JOIN book_generation bg "
                "ON bg.generationId=g.id WHERE bg.bookId=:book ORDER BY g.name")

    if "tocText" in inputs.tables:
        queries = []
        for table, where in (("tocEntry", "bookId=:book"), ("alt_toc_entry", _ALT_ENTRIES)):
            if table in inputs.tables and "textId" in inputs.shape(table)[0]:
                queries.append(f'SELECT textId FROM "{table}" WHERE {where}')
        if queries:
            section("tocText", ["id", "text"],
                    f"SELECT id,text FROM tocText WHERE id IN ({' UNION '.join(queries)}) ORDER BY id")

    if "version_line" in inputs.tables:
        # A NULL version value in the split storage shape inherits the merged
        # line. Use its logical text in both inline and split databases.
        columns = inputs.shape("version_line")[0]
        projection = ",".join(f"coalesce(v.content,{inputs.line_text})" if col == "content"
                              else f'v."{col}"' for col in columns)
        section("version_line", columns, f"SELECT {projection} FROM version_line v JOIN line l ON l.id=v.lineId "
                f"{inputs.line_join} WHERE v.versionId IN (SELECT id FROM book_version "
                "WHERE bookId=:book) ORDER BY v.versionId,v.lineId", "content")
    return hasher.hexdigest()


def in_torah_section(title, reference, section):
    """Whether a line of the book `title` belongs to its Torah section `section` (contract 4).

    Only a line whose heRef names another of the five books, followed by numeric coordinates only
    ("<title>, <other book>, <chapter>, <verse>[, <comment>]"), belongs to that other section. Every other
    line - this section's, an introduction, a heading or any line without a reference - belongs to every
    section, so each section's signature is a superset of the lines its edition can lay out.
    """
    if reference is None:
        return True
    parts = [part.strip() for part in reference.split(",")]
    return not (len(parts) >= 4 and parts[0] == title and parts[1] in TORAH_SECTIONS and parts[1] != section
                and all(HEBREW_NUMERAL.fullmatch(part) for part in parts[2:]))


def in_chapters(title, reference, chapters):
    """Whether a line of the book `title` belongs to the signed `chapters` (contract 4).

    Only a line whose heRef is "<title>, <another chapter>, <verse>[, ...]", numeric throughout, is left out.
    A heading or any other line without such a reference is always signed.
    """
    if reference is None:
        return True
    parts = [part.strip() for part in reference.split(",")]
    return not (len(parts) >= 3 and parts[0] == title and all(HEBREW_NUMERAL.fullmatch(part) for part in parts[1:])
                and sum(HEBREW_VALUES[letter] for letter in parts[1]) not in chapters)


def in_scope(title, reference, scope):
    """Whether contract 4 signs this line of a book whose recipe scope is a Torah section or a tuple of chapters."""
    if scope is None:
        return True
    return (in_torah_section if isinstance(scope, str) else in_chapters)(title, reference, scope)


def consumed_fingerprint(db, book_id, inputs=None, scope=None):
    """Contract 3: the book identity and each decoded line, nothing derived from them.

    Contract 4 may sign a part of the book: the name of that scope, and only its lines.
    """
    inputs = inputs or SourceInputs(db)
    book = db.execute("SELECT id,title FROM book WHERE id=?", (book_id,)).fetchone()
    if book is None:
        raise ValueError(f"Missing source book {book_id}")
    hasher = hashlib.sha256()
    hasher.update(b"B" + canonical(list(book)).encode() + b"\n")
    if scope is not None:
        hasher.update(b"S" + canonical(scope).encode() + b"\n")
    rows = db.execute(f"SELECT l.lineIndex,l.heRef,{inputs.line_text} FROM line l {inputs.line_join} "
                      "WHERE l.bookId=? ORDER BY l.lineIndex,l.id", (book_id,))
    for index, reference, text in rows:
        if in_scope(book[1], reference, scope):
            hasher.update(b"L" + canonical([index, reference, inputs.decode(text)]).encode() + b"\n")
    return hasher.hexdigest()


def scope_lines(db, book_id, scope):
    """The lineIndex of every line that the contract 4 signature of `scope` of the book covers."""
    book = db.execute("SELECT title FROM book WHERE id=?", (book_id,)).fetchone()
    if book is None:
        raise ValueError(f"Missing source book {book_id}")
    return {index for index, reference in db.execute("SELECT lineIndex,heRef FROM line WHERE bookId=?", (book_id,))
            if in_scope(book[0], reference, scope)}


def links_fingerprint(db, book_ids, types, inputs):
    """The links of these types that touch the books: type, and the title and reference of both sides."""
    if not {"link", "connection_type"} <= inputs.tables:
        raise ValueError("Recipe links require a library with link and connection_type tables")
    unknown = set(types) - {row[0] for row in db.execute("SELECT name FROM connection_type")}
    if unknown:
        raise ValueError(f"Recipe links name unknown connection types: {sorted(unknown)}")
    books, names = ",".join("?" * len(book_ids)), ",".join("?" * len(types))
    hasher = hashlib.sha256()
    # Ordered by the signed values alone: line numbers and row IDs may change between builds.
    for row in db.execute(f"""
            SELECT ct.name,sb.title,sl.heRef,tb.title,tl.heRef FROM link l
            JOIN connection_type ct ON ct.id=l.connectionTypeId
            JOIN book sb ON sb.id=l.sourceBookId JOIN line sl ON sl.id=l.sourceLineId
            JOIN book tb ON tb.id=l.targetBookId JOIN line tl ON tl.id=l.targetLineId
            WHERE l.id IN (SELECT id FROM link WHERE sourceBookId IN ({books})
                           UNION SELECT id FROM link WHERE targetBookId IN ({books}))
              AND ct.name IN ({names}) ORDER BY 1,2,3,4,5""", (*book_ids, *book_ids, *types)):
        hasher.update(b"K" + canonical(row).encode() + b"\n")
    return hasher.hexdigest()


def recipe_contract(recipe):
    contract = recipe.get("contract", DEFAULT_CONTRACT)
    if type(contract) is not int or contract not in CONTRACTS:
        raise ValueError(f"Recipe contract must be one of {list(CONTRACTS)}")
    return contract


def recipe_links(recipe):
    """The connection types a contract 3 or 4 recipe signs, or None. Contract 2 already signs every link."""
    if "links" not in recipe:
        return None
    if recipe_contract(recipe) < 3:
        raise ValueError("Recipe links require contract 3 or 4")
    types = recipe["links"]
    if (not isinstance(types, list) or not types or not all(isinstance(name, str) and name for name in types)
            or len(set(types)) != len(types)):
        raise ValueError("Recipe links must be an array of distinct connection types")
    return types


def recipe_notes(recipe):
    """Whether a contract 3 or 4 recipe signs the notes of its books. Contract 2 already signs them."""
    if "notes" not in recipe:
        return False
    if recipe_contract(recipe) < 3:
        raise ValueError("Recipe notes require contract 3 or 4")
    if recipe["notes"] is not True:
        raise ValueError("Recipe notes must be true, or left out")
    return True


def recipe_torah_sections(spec):
    """{book ID: Torah section} that a contract 4 recipe signs; {} otherwise."""
    recipe = spec["recipe"]
    if "torahSections" not in recipe:
        return {}
    if recipe_contract(recipe) != 4:
        raise ValueError("Recipe torahSections require contract 4")
    sections = recipe["torahSections"]
    books = {str(book): book for book in spec["books"]}
    if (not isinstance(sections, dict) or not sections or not set(sections) <= set(books)
            or not all(value in TORAH_SECTIONS for value in sections.values())):
        raise ValueError("Recipe torahSections must map declared books to one of the five books of the Torah")
    return {books[key]: value for key, value in sections.items()}


def recipe_chapters(spec):
    """{book ID: chapters} that a contract 4 recipe signs; {} otherwise."""
    recipe = spec["recipe"]
    if "chapters" not in recipe:
        return {}
    if recipe_contract(recipe) != 4:
        raise ValueError("Recipe chapters require contract 4")
    chapters = recipe["chapters"]
    books = {str(book): book for book in spec["books"]}
    if (not isinstance(chapters, dict) or not chapters or not set(chapters) <= set(books)
            or not all(isinstance(value, list) and value and all(type(v) is int and v > 0 for v in value)
                       and value == sorted(set(value)) for value in chapters.values())):
        raise ValueError("Recipe chapters must map declared books to ascending chapter numbers")
    return {books[key]: tuple(value) for key, value in chapters.items()}


def recipe_scopes(spec):
    """{book ID: Torah section or chapters}: the books that a contract 4 recipe signs in part."""
    sections, chapters = recipe_torah_sections(spec), recipe_chapters(spec)
    if set(sections) & set(chapters):
        raise ValueError("A recipe book has either a Torah section or chapters, not both")
    return {**sections, **chapters}


def renderer_version(value):
    """The (major, minor, patch) of a recipe.renderer pin."""
    match = RENDERER_PIN.fullmatch(value) if isinstance(value, str) else None
    if match is None:
        raise ValueError("Recipe renderer must be a tzurat_hadaf release: MAJOR.MINOR.PATCH with an optional +revision")
    return tuple(int(part) for part in match.groups())


def version_text(version):
    return ".".join(map(str, version))


def validate_recipe(spec):
    ids = spec["books"]
    if (not isinstance(ids, list) or not ids or any(type(v) is not int or not 0 < v < INT64 for v in ids)
            or len(set(ids)) != len(ids)):
        raise ValueError("Each recipe needs distinct official source book IDs")
    recipe = spec["recipe"]
    if not isinstance(recipe, dict) or not all(recipe.get(k) for k in ("generator", "rules", "renderer", "fonts")):
        raise ValueError("Recipe must pin generator, rules, renderer and fonts")
    renderer_version(recipe["renderer"])
    recipe_contract(recipe)
    recipe_links(recipe)
    recipe_notes(recipe)
    recipe_scopes(spec)
    compose = recipe.get("composeFonts")
    # The fonts the layout was computed with, when they differ from the display pins in `fonts`.
    if compose is not None and (not isinstance(compose, dict) or not compose or not all(
            isinstance(name, str) and FONT_FILE.fullmatch(name) and isinstance(pin, str) and SHA256.fullmatch(pin)
            for name, pin in compose.items())):
        raise ValueError("Recipe composeFonts must map font file names to SHA-256 pins")
    return canonical({"recipe": recipe, "books": ids})


def edition_format(spec):
    value = spec.get("formatVersion", DEFAULT_FORMAT)
    if type(value) is not int or value not in FORMATS:
        raise ValueError(f"formatVersion must be one of {list(FORMATS)}")
    return value


def format_state(value, spec):
    """Format 1 keeps its historical signature; any later format is signed too."""
    version = edition_format(spec)
    if version != DEFAULT_FORMAT:
        value["formatVersion"] = version
    return value


def notes_fingerprint(db, book_ids, inputs):
    """Every note of the books: its line, its place in the line and its decoded text, in reading order."""
    if "line_note" not in inputs.tables:
        raise ValueError("Recipe notes require a library with a line_note table")
    hasher = hashlib.sha256()
    for book_id in book_ids:
        hasher.update(b"B" + canonical(book_id).encode() + b"\n")
        for line, note, at, marked, body in db.execute(
                "SELECT l.lineIndex,n.noteIndex,n.charPos,n.hasMarker,n.body FROM line_note n "
                "JOIN line l ON l.id=n.lineId WHERE l.bookId=? ORDER BY l.lineIndex,l.id,n.noteIndex", (book_id,)):
            hasher.update(b"N" + canonical([line, note, at, marked, inputs.decode(body)]).encode() + b"\n")
    return hasher.hexdigest()


def input_state(db, spec, cache, inputs=None):
    encoded_recipe = validate_recipe(spec)
    contract = recipe_contract(spec["recipe"])
    scopes = recipe_scopes(spec)
    inputs = inputs or SourceInputs(db)
    sources = []
    for book_id in spec["books"]:
        # Contract 3 and a contract 4 book without a scope sign the same lines; the state names the contract.
        key = (contract, book_id, scopes.get(book_id)) if contract == 4 else (contract, book_id)
        if key not in cache:
            if contract == 2:
                cache[key] = fingerprint(db, book_id, inputs)
            else:
                cache[key] = consumed_fingerprint(db, book_id, inputs, scopes.get(book_id))
        sources.append([book_id, cache[key]])
    state = format_state({"contract": contract, "recipe": spec["recipe"], "inputs": sources}, spec)
    links = recipe_links(spec["recipe"])
    if links is not None:
        state["links"] = links_fingerprint(db, spec["books"], links, inputs)
    if recipe_notes(spec["recipe"]):
        state["notes"] = notes_fingerprint(db, spec["books"], inputs)
    return digest(canonical(state)), encoded_recipe


def finite_number(value):
    # Comparing never converts, so an integer beyond the range of a float is refused and does not overflow.
    return type(value) in (int, float) and abs(value) <= sys.float_info.max


def page_run_hashes(payload, allow_empty=False):
    """Format 1: the SHA-256 of every non-empty run, by (element, run)."""
    expected = {}
    for element_index, run_index, run in page_runs(payload, allow_empty):
        if run[0]:
            expected[element_index, run_index] = digest(run[0])
    return expected


def page_styles(payload, where):
    """The page's shared element keys. Their values are checked on the elements that use them."""
    styles = payload.get("styles")
    if styles is None:
        return []
    if not isinstance(styles, list) or not all(isinstance(style, dict) for style in styles):
        raise ValueError(f"{where}: styles must be an array of objects")
    for index, style in enumerate(styles):
        reject_unknown(style, STYLE_KEYS, "style key", f"{where}, style {index}")
    return styles


def resolve_element(element, styles, where="Page element"):
    """The element with its style applied; a key the element has replaces the style's."""
    index = element.get("s")
    if index is None:
        return element
    if type(index) is not int or not 0 <= index < len(styles):
        raise ValueError(f"{where}: s must be an index into the page's styles")
    return {**styles[index], **element}


def reject_unknown(values, known, kind, where):
    for value in values:
        if not isinstance(value, str) or value not in known:
            raise ValueError(f"{where}: unknown {kind} {value!r}")


def reject_unknown_align(values, where):
    if values.get("ta") is not None:
        reject_unknown((values["ta"],), TEXT_ALIGNS, "ta value", where)


def reject_unknown_parts(payload):
    """Refuse every key, flag, class token and text alignment of a validated page that the page format does not define."""
    page = f"Page {payload['tract']} {payload['page']}"
    reject_unknown(payload, PAGE_KEYS, "page key", page)
    reject_unknown(payload.get("fonts") or (), FONT_ROLES, "font role", page)
    for index, source in enumerate(payload.get("srcs", [])):
        reject_unknown(source, SOURCE_KEYS, "srcs key", f"{page}, source {index}")
    for index, style in enumerate(payload.get("styles") or ()):
        # An element that overrides these keys does not excuse an unknown value in the style.
        for key, known, kind in (("c", CLASS_TOKENS, "class"), ("fonts", FONT_ROLES, "font role")):
            values = style.get(key) or ()
            if isinstance(values, (list, dict)):
                reject_unknown(values, known, kind, f"{page}, style {index}")
        reject_unknown_align(style, f"{page}, style {index}")
    for index, element in enumerate(payload["els"]):
        where = f"{page}, element {index}"
        reject_unknown(element, ELEMENT_KEYS, "element key", where)
        reject_unknown(element.get("c") or (), CLASS_TOKENS, "class", where)
        reject_unknown(element.get("fonts") or (), FONT_ROLES, "font role", where)
        reject_unknown(element.get("diagram") or (), DIAGRAM_KEYS, "diagram key", where)
        reject_unknown_align(element, where)
        for run_index, run in enumerate(element["runs"]):
            reject_unknown(run[1], RUN_FLAGS, "run flag", f"{where}, run {run_index}")


def validate_faces(faces, where):
    """`faces`: names for a font at a whole size adjustment and with OpenType features."""
    if faces is None:
        return
    if not isinstance(faces, dict) or not all(faces):
        raise ValueError(f"{where}: faces must be an object with named entries")
    for name, face in faces.items():
        here = f"{where}, face {name!r}"
        if not isinstance(face, dict):
            raise ValueError(f"{here}: a face must be an object")
        reject_unknown(face, FACE_KEYS, "face key", here)
        if not isinstance(face.get("font"), str) or not face["font"]:
            raise ValueError(f"{here}: a face needs a font name")
        size = face.get("size")
        if size is not None and not (finite_number(size) and 0.5 <= size <= 2):
            raise ValueError(f"{here}: size must be from 0.5 to 2")
        features = face.get("features")
        if features is not None and not (isinstance(features, dict) and all(
                FEATURE_TAG.fullmatch(tag) and type(value) is int and 0 <= value < INT64
                for tag, value in features.items())):
            raise ValueError(f"{here}: features are four-character tags with integers of 0 or more")


def validate_space_offsets(element, where):
    """`gaps` and `rows`: increasing UTF-16 offsets of spaces in the element's text, outside reference marks."""
    keys = [key for key in ("gaps", "rows") if element.get(key) is not None]
    if not keys:
        return
    spaces, length = set(), 0
    for run in element["runs"]:
        for character in run[0]:
            if character == " " and "mk" not in run[1]:
                spaces.add(length)
            length += 2 if character > "\uffff" else 1
    for key in keys:
        offsets = element[key]
        if not isinstance(offsets, list) or any(type(offset) is not int for offset in offsets):
            raise ValueError(f"{where}: {key} must be an array of integers")
        if any(second <= first for first, second in zip(offsets, offsets[1:])):
            raise ValueError(f"{where}: {key} offsets must increase")
        for offset in offsets:
            if offset not in spaces:
                raise ValueError(f"{where}: {key} offset {offset} is not a space of its text outside reference marks")
    if element.get("gaps") and not (element.get("natural") and element.get("ta") == "justify"
                                    and {"line", "head", "header"} & set(element["c"])):
        raise ValueError(f"{where}: gaps require a natural justified line or heading")
    rows = element.get("rows")
    if rows and ("head" not in element["c"] or rows[0] == 0 or rows[-1] == length - 1):
        raise ValueError(f"{where}: rows require a heading with text in its first and last row")


def validate_layout_keys(element, where):
    """The element keys, class and flags of renderer 0.11.0, on an element whose style is applied."""
    classes = element["c"]
    natural, pitch = element.get("natural"), element.get("pitch")
    if natural is not None and type(natural) is not bool:
        raise ValueError(f"{where}: natural must be true or false")
    if pitch is not None and not (finite_number(pitch) and pitch > 0):
        raise ValueError(f"{where}: pitch must be a positive number")
    validate_space_offsets(element, where)
    for run_index, run in enumerate(element["runs"]):
        if "hang" in run[1] and ("mk" not in run[1] or not {"header", "dropword"} & set(classes)):
            raise ValueError(f"{where}, run {run_index}: hang requires mk, in a page header or an enlarged word")
    if RULE_CLASS in classes:
        edge = element.get("r") if element.get("r") is not None else element.get("l")
        if element["runs"] or {"line", "head", "header", DIAGRAM_CLASS} & set(classes):
            raise ValueError(f"{where}: a rule has its own class and no runs")
        if (not all(finite_number(v) for v in (edge, element.get("t"), element.get("w"), element.get("h")))
                or element["w"] <= 0 or element["h"] <= 0):
            raise ValueError(f"{where}: invalid rule placement")


def page_runs(payload, allow_empty=False, run_lengths=(2, 3)):
    """Validate a DafPage payload and return (element, run, run) for every run."""
    if type(payload.get("v")) is not int or payload["v"] not in PAYLOAD_VERSIONS:
        raise ValueError("Unsupported page format")
    for key in ("tract", "page"):
        if not isinstance(payload.get(key), str) or not payload[key]:
            raise ValueError("Invalid page identity")
    page = f"Page {payload['tract']} {payload['page']}"
    for key in ("w", "h"):
        value = payload.get(key)
        if type(value) not in (int, float) or not 0 < value < 100_000:
            raise ValueError(f"{page}: Invalid page dimensions")
    for key in ("boldEm", "leadEm"):
        value = payload.get(key)
        if not finite_number(value) or not 0 < value <= MAX_FONT_SIZE:
            raise ValueError(f"{page}: Invalid page typography: {key}")
    for key in ("stretch", "rashiEm", "track"):
        if key in payload and not finite_number(payload[key]):
            raise ValueError(f"{page}: Invalid page typography: {key}")
    if not 0 <= payload.get("rashiEm", 1) <= MAX_FONT_SIZE:
        raise ValueError(f"{page}: Invalid page typography: rashiEm")
    validate_fonts(payload.get("fonts"), "page")
    validate_faces(payload.get("faces"), page)
    styles = page_styles(payload, page)
    elements = payload.get("els")
    if not isinstance(elements, list) or not (elements or allow_empty):
        raise ValueError("Empty or malformed page")

    runs_out, diagrams = [], []
    for element_index, element in enumerate(elements):
        if not isinstance(element, dict):
            raise ValueError("Invalid page element")
        where = f"{page}, element {element_index}"
        element = resolve_element(element, styles, where)
        classes = element.get("c")
        if not isinstance(classes, list) or not all(isinstance(c, str) for c in classes):
            raise ValueError("Invalid element classes")
        for field in ("r", "l", "t", "w", "h", "fs", "dw", "bw", "df", "ink", "track"):
            value = element.get(field)
            if value is not None and not finite_number(value):
                raise ValueError(f"{where}: Invalid element geometry: {field}")
        if element.get("fs") is not None and not 0 <= element["fs"] <= MAX_FONT_SIZE:
            raise ValueError(f"{where}: fs must be from 0 to {MAX_FONT_SIZE}")
        for field in ("ta", "si", "jc", "short", "dk"):
            value = element.get(field)
            if value is not None and not isinstance(value, str):
                raise ValueError(f"Invalid element text metadata: {field}")
        for field in ("db", "so"):
            value = element.get(field)
            # Dart's native JSON decoder returns a double outside signed int64.
            if value is not None and (type(value) is not int or not -(1 << 63) <= value < (1 << 63)):
                raise ValueError(f"Invalid element integer metadata: {field}")
        validate_fonts(element.get("fonts"), f"element {element_index}")
        runs = element.get("runs")
        if not isinstance(runs, list):
            raise ValueError("Invalid element runs")
        for run_index, run in enumerate(runs):
            if not isinstance(run, list) or len(run) not in run_lengths:
                raise ValueError("Invalid text run")
            text, flags = run[:2]
            if not isinstance(text, str) or not isinstance(flags, list) or not all(isinstance(f, str) for f in flags):
                raise ValueError("Invalid text run text or flags")
            runs_out.append((element_index, run_index, run))
        validate_layout_keys(element, where)
        if DIAGRAM_CLASS in classes or "diagram" in element:
            if payload["v"] != 2:
                raise ValueError("Diagrams require page payload v2")
            try:
                validate_diagram(element)
            except ValueError as error:
                raise ValueError(f"{where}: {error}") from error
            diagrams.append(element["diagram"])
    if (len(diagrams) > 16 or sum(d["w"] * d["h"] for d in diagrams) > 1048576
            or sum(diagram_spans(d) for d in diagrams) > 32768):
        raise ValueError("Page diagram budget exceeded")
    return runs_out


def validate_fonts(fonts, where):
    if fonts is not None and (not isinstance(fonts, dict)
                              or not all(isinstance(v, str) and v for v in fonts.values())):
        raise ValueError(f"Invalid {where} fonts")


def validate_diagram(element):
    """The renderer's diagram rules (tzurat_hadaf 0.8.0 DafDiagram.parse), so a stored page always draws."""
    classes, runs = element["c"], element["runs"]
    if (DIAGRAM_CLASS not in classes or any(c in classes for c in ("line", "head", "header"))
            or not runs or all(BLANK_TEXT.fullmatch(run[0]) for run in runs)):
        raise ValueError("A diagram requires its own class and alternative text")
    placement = [element.get(key) for key in ("l", "t", "w", "h")]
    if (not all(finite_number(v) and 0 <= v <= 100 for v in placement) or not placement[2] or not placement[3]
            or placement[0] + placement[2] > 100 or placement[1] + placement[3] > 100):
        raise ValueError("Invalid diagram placement")
    diagram = element.get("diagram")
    if not isinstance(diagram, dict):
        raise ValueError("Invalid diagram")
    width, height, encoded, source = (diagram.get(k) for k in ("w", "h", "bits", "source"))
    if (type(width) is not int or type(height) is not int or not 1 <= width <= 1024 or not 1 <= height <= 1024
            or width * height > 262144):
        raise ValueError("Invalid diagram dimensions")
    length = (width + 7) // 8 * height
    if (not isinstance(encoded, str) or len(encoded) != (length + 2) // 3 * 4 or not isinstance(source, str)
            or BLANK_TEXT.fullmatch(source) or SURROGATE.search(source)
            or len(source.encode("utf-16-le")) > 2 * 2048):
        raise ValueError("Invalid diagram data or source")
    try:
        bits = base64.b64decode(encoded, validate=True)
    except ValueError as error:
        raise ValueError("Invalid diagram base64") from error
    if len(bits) != length or base64.b64encode(bits).decode() != encoded:
        raise ValueError("Invalid diagram byte length")
    padding = -width % 8
    stride = (width + 7) // 8
    if padding and any(bits[(y + 1) * stride - 1] & ((1 << padding) - 1) for y in range(height)):
        raise ValueError("Nonzero diagram row padding")
    if diagram_spans(diagram) > 8192:
        raise ValueError("Diagram span budget exceeded")


def diagram_spans(diagram):
    """Runs of ink pixels, counted per row, as the renderer budgets them."""
    stride = (diagram["w"] + 7) // 8
    bits = base64.b64decode(diagram["bits"])
    spans = 0
    for y in range(diagram["h"]):
        row = int.from_bytes(bits[y * stride:(y + 1) * stride], "big")
        spans += (row & ~(row >> 1)).bit_count()
    return spans


def required_renderer(payload):
    """The oldest tzurat_hadaf release that draws a validated page as laid out.

    An older renderer fails a v2 page and silently ignores the other keys; a key at its default counts as absent.
    """
    need = [RENDERER_BASE]
    if payload["v"] == 2:
        need.append((0, 8, 0))
    if payload.get("stretch", 1) != 1:
        need.append((0, 4, 0))
    if payload.get("fonts"):
        need.append((0, 5, 0))
    if payload.get("rashiEm", 1) != 1:
        need.append((0, 6, 0))
    if payload.get("track", 0) != 0:
        need.append((0, 7, 0))
    styles = payload.get("styles") or []
    if styles or payload.get("faces"):
        need.append((0, 11, 0))
    for element in payload["els"]:
        element = resolve_element(element, styles)
        if element.get("natural") or element.get("gaps") or element.get("rows") or RULE_CLASS in element["c"]:
            need.append((0, 11, 0))
        if any(len(run) > 3 or (len(run) == 3 and isinstance(run[2], list) and len(run[2]) == 4)
               or not {"square", "title", "hang"}.isdisjoint(run[1]) for run in element["runs"]):
            need.append((0, 11, 0))
        if element.get("fonts"):
            need.append((0, 7, 0))
        if element.get("track") is not None:
            need.append((0, 9, 0))
        if any("rashi" in run[1] for run in element["runs"]):
            need.append((0, 3, 0))
        if any("\u2060" in run[0] for run in element["runs"]):
            need.append((0, 10, 0))
    return max(need)


def verify_source(db, source, source_ids, verified_sources, inputs):
    if not isinstance(source, dict):
        raise ValueError("A covered source must be an object")
    book_id = source.get("bookId")
    if type(book_id) is not int or book_id not in source_ids:
        raise ValueError("Undeclared source dependency")
    first, last = source.get("firstLine"), source.get("lastLine")
    if type(first) is not int or type(last) is not int or not 0 <= first <= last < INT64:
        raise ValueError("Invalid source range")
    title, source_hash = source.get("title"), source.get("contentSha256")
    if not isinstance(title, str) or not title or not isinstance(source_hash, str):
        raise ValueError("Invalid source title or content hash")
    source_key = (book_id, title, first, last, source_hash)
    if verified_sources is not None and source_key in verified_sources:
        return
    official = db.execute("SELECT title FROM book WHERE id=?", (book_id,)).fetchone()
    if official is None or official[0] != title:
        raise ValueError("Source identity changed")
    lines = source_lines(db, book_id, first, last, inputs)
    if len(lines) != last - first + 1 or any(row[0] != first + i for i, row in enumerate(lines)):
        raise ValueError("Incomplete source range")
    if digest(canonical(lines)) != source_hash:
        raise ValueError("Source content changed")
    if verified_sources is not None:
        verified_sources.add(source_key)


def verify_page(db, record, source_ids, verified_sources=None, inputs=None, empty_pages=frozenset()):
    if not isinstance(record, dict) or not isinstance(record.get("payload"), dict):
        raise ValueError("Expected an object with a page payload")
    if not isinstance(record.get("coverage"), list):
        raise ValueError("Expected an array of covered runs")
    payload = record["payload"]
    # Only a page the edition declares may carry no elements. A malformed identity
    # is never looked up; page_run_hashes rejects it with a ValueError.
    key = (payload.get("tract"), payload.get("page"))
    declared = all(isinstance(part, str) for part in key) and key in empty_pages
    remaining = page_run_hashes(payload, declared)
    for run in record["coverage"]:
        if not isinstance(run, dict):
            raise ValueError("Invalid coverage run")
        element_index, run_index = run.get("element"), run.get("run")
        if type(element_index) is not int or type(run_index) is not int:
            raise ValueError("Invalid coverage run identity")
        expected = remaining.pop((element_index, run_index), None)
        if expected is None or expected != run.get("textSha256"):
            raise ValueError("Duplicate, unexpected or changed covered run")
        source = run.get("source")
        unrestricted = run.get("reviewedUnrestricted", False)
        if type(unrestricted) is not bool or unrestricted != (source is None):
            raise ValueError("Every run requires exactly one reviewed source classification")
        if source is not None:
            verify_source(db, source, source_ids, verified_sources, inputs)
    if remaining:
        raise ValueError("Incomplete source coverage")
    return canonical(payload)


def page_sources(payload):
    """Format 2: the payload's `srcs`, each an object with a string `ref`."""
    sources = payload.get("srcs", [])
    if not isinstance(sources, list):
        raise ValueError("Page srcs must be an array")
    for source in sources:
        if not isinstance(source, dict) or not isinstance(source.get("ref"), str):
            raise ValueError("Each page source needs a string ref")
        if "title" in source and (not isinstance(source["title"], str) or not source["title"]):
            raise ValueError("Invalid page source title")
        if "lineIndex" in source and (type(source["lineIndex"]) is not int
                                      or not 0 <= source["lineIndex"] < INT64):
            raise ValueError("Invalid page source line index")
    return sources


def run_target(run, sources):
    """Format 2: the (title, ref) a run refers to, or None. Its lineIndex is only a hint for the reader."""
    if len(run) < 4:
        return None
    target = run[3]
    if type(target) is not int or not 0 <= target < len(sources):
        raise ValueError("Invalid text run target: it must be an index into the page's srcs")
    source = sources[target]
    if "title" not in source or not source["ref"]:
        raise ValueError("A page source used as a target needs a title and a ref")
    return source["title"], source["ref"]


def run_classification(run, sources):
    """Format 2: None for a run without source text, "unrestricted", or (title, line) of its anchor."""
    text = run[0]
    if SPACE_RUN.fullmatch(text):
        if len(run) > 2:
            raise ValueError("An empty or space-only run carries no source classification and no target")
        return None
    if len(run) < 3:
        raise ValueError("Every run with text requires exactly one reviewed source classification")
    anchor = run[2]
    if anchor is None:
        return "unrestricted"
    if "mk" in run[1]:
        raise ValueError("A reference mark has no source words, so the anchor of an mk run must be null")
    if (not isinstance(anchor, list) or len(anchor) not in (3, 4)
            or any(type(value) is not int or not 0 <= value < INT64 for value in anchor) or anchor[-1] < 1):
        raise ValueError("A run anchor is [srcIndex, firstWord, nWords] with nWords of at least 1, "
                         "or [srcIndex, firstWord, nSource, nText] with nText of at least 1")
    if anchor[0] >= len(sources):
        raise ValueError("A run anchor names a missing page source")
    source = sources[anchor[0]]
    if "title" not in source or "lineIndex" not in source:
        raise ValueError("An anchored page source needs a title and a lineIndex")
    return source["title"], source["lineIndex"]


def verify_page_v2(db, record, source_ids, verified_sources=None, inputs=None, empty_pages=frozenset(),
                   exact_text=False, lost_targets=None, wrong_refs=None):
    """Format 2: each run carries its anchor or an explicit null; coverage lists the page's sources.

    exact_text turns a run whose text contradicts its anchor from an optional warning into an error.
    A target the library does not hold is an error, or is added to lost_targets when that list is given.
    So is the ref of an anchored source that is not its line's, with wrong_refs, unless exact_text is set.
    """
    if not isinstance(record, dict) or not isinstance(record.get("payload"), dict):
        raise ValueError("Expected an object with a page payload")
    coverage = record.get("coverage")
    if not isinstance(coverage, list):
        raise ValueError("Expected an array of covered sources")
    payload = record["payload"]
    key = (payload.get("tract"), payload.get("page"))
    declared = all(isinstance(part, str) for part in key) and key in empty_pages
    runs = page_runs(payload, declared, run_lengths=(2, 3, 4))
    sources = page_sources(payload)
    reject_unknown_parts(payload)
    books, ranges = {}, []
    for source in coverage:
        if not isinstance(source, dict) or set(source) != {"bookId", "title", "firstLine", "lastLine", "contentSha256"}:
            raise ValueError("A covered source has exactly bookId, title, firstLine, lastLine and contentSha256")
        verify_source(db, source, source_ids, verified_sources, inputs)
        if books.setdefault(source["title"], source["bookId"]) != source["bookId"]:
            raise ValueError("Two covered sources on one page share a title")
        for other in ranges:
            if (other["bookId"] == source["bookId"] and other["firstLine"] <= source["lastLine"]
                    and source["firstLine"] <= other["lastLine"]):
                raise ValueError("Duplicate or overlapping covered source ranges")
        ranges.append(source)
    used, checked_refs = set(), set()
    inputs = inputs or SourceInputs(db)
    for element_index, run_index, run in runs:
        anchor = run_classification(run, sources)
        target = run_target(run, sources)
        if target is not None:
            # A target is opened by the reader, not laid out: it is neither covered nor a dependency.
            problem = inputs.target_problem(*target)
            if problem is not None:
                problem = f"Page {key[0]} {key[1]}, element {element_index}, run {run_index}: {problem}"
                if lost_targets is None:
                    raise ValueError(problem)
                lost_targets.append(problem)
        if anchor is None or anchor == "unrestricted":
            continue
        title, line = anchor
        match = next((i for i, source in enumerate(ranges)
                      if source["title"] == title and source["firstLine"] <= line <= source["lastLine"]), None)
        if match is None:
            raise ValueError("An anchored run lies outside the page's covered sources")
        used.add(match)
        index = run[2][0]
        if index not in checked_refs:
            checked_refs.add(index)
            # The reader refuses to act on a selection whose source names another line. It accepts an empty ref.
            ref, official = sources[index]["ref"], inputs.reference(ranges[match]["bookId"], line)
            if ref and ref != official:
                problem = (f"Page {key[0]} {key[1]}, source {index}: ref {ref!r} differs from the reference "
                           f"{official!r} of line {line} of {title!r}")
                if exact_text or wrong_refs is None:
                    raise ValueError(problem)
                wrong_refs.append(problem)
        where = f"Page {key[0]} {key[1]}, element {element_index}, run {run_index}, line {line} of {title!r}"
        words = inputs.words(ranges[match]["bookId"], line)
        # A four-part anchor counts the printed words apart from the source words they replace.
        first, count, printed_count = run[2][1], run[2][2], run[2][-1]
        printed = WORD.findall(run[0])
        if printed_count != len(printed):
            raise ValueError(f"{where}: the run has {len(printed)} words but its anchor names {printed_count}")
        if first + count > len(words):
            span = f"words {first}..{first + count - 1} exceed" if count else f"position {first} exceeds"
            raise ValueError(f"{where}: anchor {span} the line's {len(words)} words")
        if exact_text or inputs.check_run_text:
            problem = run_text_problem(printed, words[first:first + count], len(run[2]) == 4)
            if problem is not None and exact_text:
                raise ValueError(f"{where}: {problem}")
            if problem is not None:
                print(f"::warning::{where}: {problem}")
    if len(used) != len(ranges):
        raise ValueError("Extraneous source coverage")
    return canonical(payload)


class PayloadEncoder:
    """Format 2 page frames: the library's sole Zstd dictionary, content size and dictionary ID, no checksum."""

    def __init__(self, db):
        try:
            import zstandard
        except ImportError as error:
            raise RuntimeError("Format 2 fixed pages require zstandard") from error
        if zstandard.__version__ != PAYLOAD_ZSTANDARD_VERSION:
            raise RuntimeError(f"Format 2 fixed pages require zstandard=={PAYLOAD_ZSTANDARD_VERSION}, "
                               f"not {zstandard.__version__}")
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='zstd_dict'").fetchone():
            raise ValueError("Format 2 fixed pages require compressed line text (zstd_dict); "
                             "compress the library before importing them")
        rows = db.execute("SELECT id,dict FROM zstd_dict").fetchall()
        if len(rows) != 1 or not isinstance(rows[0][1], bytes):
            raise ValueError("Format 2 fixed pages require exactly one line dictionary in zstd_dict")
        dict_id, data = rows[0]
        if hashlib.sha256(data).hexdigest() != LINE_DICTIONARY_SHA256:
            raise ValueError("zstd_dict does not hold the approved line dictionary")
        dictionary = zstandard.ZstdCompressionDict(data)
        if dictionary.dict_id() != dict_id:
            raise ValueError(f"Incorrect Zstd dictionary {dict_id}")
        self.dict_id = dict_id
        self._zstd = zstandard
        self._compressor = zstandard.ZstdCompressor(level=PAYLOAD_LEVEL, dict_data=dictionary, write_checksum=False,
                                                    write_content_size=True, write_dict_id=True)
        self._decompressor = zstandard.ZstdDecompressor(dict_data=dictionary)

    def encode(self, text):
        data = text.encode("utf-8")
        if len(data) > MAX_PAYLOAD_BYTES:
            raise ValueError(f"A page payload exceeds {MAX_PAYLOAD_BYTES} bytes")
        frame = self._compressor.compress(data)
        # Check the frame exactly as the reader will decode it before it is published.
        parameters = self._zstd.get_frame_parameters(frame)
        if (parameters.dict_id != self.dict_id or parameters.content_size != len(data)
                or self._decompressor.decompress(frame, max_output_size=MAX_PAYLOAD_BYTES) != data):
            raise ValueError("A page frame does not decode to its payload")
        return frame


def require_current_schema(db):
    """A table created from an earlier draft DDL cannot hold format 2 rows."""
    for table in SCHEMA["tables"]:
        row = db.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table["name"],)).fetchone()
        expected = table["ddl"].replace("CREATE TABLE IF NOT EXISTS ", "CREATE TABLE ", 1)
        if row is None or row[0] != expected:
            raise ValueError(f"Table {table['name']} predates fixed-page format 2; rebuild the database")


def declared_empty_pages(spec):
    """The edition's explicit list of pages that may have no elements."""
    declared = spec.get("emptyPages", [])
    if not isinstance(declared, list):
        raise ValueError("emptyPages must be an array")
    pages = set()
    for entry in declared:
        if (not isinstance(entry, dict) or set(entry) != {"tract", "page"}
                or not all(isinstance(entry[k], str) and entry[k] for k in ("tract", "page"))):
            raise ValueError("Each emptyPages entry needs exactly a tract and a page")
        key = (entry["tract"], entry["page"])
        if key in pages:
            raise ValueError("Duplicate emptyPages entry")
        pages.add(key)
    return frozenset(pages)


def declared_exact_text(spec):
    """Whether a run whose text contradicts its anchor fails the edition; outside the recipe, like emptyPages."""
    exact = spec.get("exactText", False)
    if type(exact) is not bool:
        raise ValueError("exactText must be true or false")
    if exact and edition_format(spec) == DEFAULT_FORMAT:
        raise ValueError("exactText requires formatVersion 2; format 1 runs have no checked anchors")
    return exact


def declared_presentation(spec):
    """What the reader's interface needs to know about the edition, or None.

    It is stored in recipeJson but is not part of the recipe, so it never changes the input signature.
    """
    if "presentation" not in spec:
        return None
    presentation, where = spec["presentation"], f"Presentation of edition {spec['id']}"
    if not isinstance(presentation, dict):
        raise ValueError(f"{where} must be an object")
    reject_unknown(presentation, PRESENTATION_KEYS, "key", where)
    if "group" in presentation:
        group = presentation["group"]
        if not isinstance(group, dict) or not GROUP_KEYS <= set(group):
            raise ValueError(f"{where}: group needs an id, a title and an order")
        reject_unknown(group, GROUP_KEYS, "group key", where)
        if not all(isinstance(group[key], str) and group[key] for key in ("id", "title")):
            raise ValueError(f"{where}: the group id and title must be non-empty strings")
        if type(group["order"]) is not int or not -INT64 <= group["order"] < INT64:
            raise ValueError(f"{where}: the group order must be an integer")
    if "primaryBooks" in presentation:
        books = presentation["primaryBooks"]
        if (not isinstance(books, list) or not books or any(type(book) is not int for book in books)
                or len(set(books)) != len(books) or not set(books) <= set(spec["books"])):
            raise ValueError(f"{where}: primaryBooks must be distinct books of the edition")
    if "firstSide" in presentation and presentation["firstSide"] not in FIRST_SIDES:
        raise ValueError(f"{where}: firstSide must be one of {list(FIRST_SIDES)}")
    return presentation


def check_groups(specs):
    """Editions of one group share its title, and each has its own place in it."""
    groups = {}
    for spec in specs.values():
        group = (declared_presentation(spec) or {}).get("group")
        if group is None:
            continue
        title, orders = groups.setdefault(group["id"], (group["title"], set()))
        if group["title"] != title:
            raise ValueError(f"Editions of group {group['id']!r} declare different titles")
        if group["order"] in orders:
            raise ValueError(f"Two editions of group {group['id']!r} declare the order {group['order']}")
        orders.add(group["order"])


def previously_imported(pin, receipt, artifact_hash, previous_spec):
    """Whether this artifact was already imported, so a target missing now was lost by the library.

    The receipt names the exact artifact. A new database has no receipt; there the releaseAsset of both this
    registry and the previous release's must pin these exact bytes, which hold the signature of their inputs.
    """
    if isinstance(receipt, dict):
        return receipt.get("sha256") == artifact_hash
    previous_pin = previous_spec.get("releaseAsset")
    return (pin is not None and isinstance(previous_pin, dict)
            and artifact_hash == pin["sha256"] == previous_pin.get("sha256"))


def warn_page_problems(edition_id, problems, summary):
    if problems:
        print(f"::warning::Edition {edition_id}: {len(problems)} {summary}. For example: {'; '.join(problems[:5])}")


def require_pinned_fonts(payload, recipe_fonts):
    """A page that scales its fonts through `faces` depends on their files, so the recipe must pin each one."""
    faces = payload.get("faces")
    if not faces:
        return
    pinned = {re.sub(r"\.(?:ttf|otf)$", "", name) for name, pin in recipe_fonts.items()
              if isinstance(pin, str) and pin} if isinstance(recipe_fonts, dict) else set()
    used = {face["font"] for face in faces.values()}
    styles = payload.get("styles") or []
    for holder in (payload, *(resolve_element(element, styles) for element in payload["els"])):
        used.update(name for name in (holder.get("fonts") or {}).values() if name not in faces)
    if used - pinned:
        raise ValueError(f"Page {payload['tract']} {payload['page']}: fonts {sorted(used - pinned)} "
                         "are not pinned in recipe.fonts")


def directory_artifact_path(artifact_dir, edition_id):
    """An artifact directory holds <edition id>.json or its outer Zstd wrapper."""
    if not FILE_ID.fullmatch(edition_id):
        raise ValueError(f"Edition id {edition_id!r} cannot name an artifact file")
    root = artifact_dir.resolve()
    paths = [(root / f"{edition_id}{suffix}").resolve() for suffix in (".json", ".json.zst")]
    present = [path for path in paths if path.exists()]
    if len(present) > 1:
        raise ValueError(f"Multiple artifact files for edition {edition_id!r}")
    path = present[0] if present else paths[0]
    if not path.is_relative_to(root):
        raise ValueError("Artifact leaves the artifact directory")
    if path.exists() and not path.is_file():
        raise ValueError(f"Artifact for {edition_id!r} in the artifact directory is not a file")
    if not path.exists():
        print(f"::notice::artifact directory has no {edition_id}.json; using the registry artifact, if any")
        return None
    return path


def declared_fonts(spec):
    """The font files an edition ships, as {face name: (file, bold face name or None)}.

    Each file must be pinned in recipe.fonts, so the stored bytes are the ones the layout names.
    Each file must declare a license that allows the library to ship it to every user.
    embedFonts stays outside the recipe: shipping a font does not change the layout input.
    """
    declared = spec.get("embedFonts", [])
    if not isinstance(declared, list):
        raise ValueError("embedFonts must be an array")
    pinned = spec["recipe"].get("fonts")
    fonts = {}
    for entry in declared:
        if not isinstance(entry, dict) or "file" not in entry or not set(entry) <= {"file", "bold", "license"}:
            raise ValueError("Each embedFonts entry needs a file, a license and an optional bold file")
        license = entry.get("license")
        if not isinstance(license, str) or license not in REDISTRIBUTABLE_FONT_LICENSES:
            raise ValueError(f"Embedded font {entry['file']!r} needs a redistributable license "
                             f"(SPDX: {', '.join(sorted(REDISTRIBUTABLE_FONT_LICENSES))}), "
                             f"not {license!r}")
        names = []
        for key in ("file", "bold"):
            value = entry.get(key)
            if value is None and key == "bold":
                names.append(None)
                continue
            match = FONT_FILE.fullmatch(value) if isinstance(value, str) else None
            if match is None:
                raise ValueError(f"Invalid embedded font file {value!r}")
            if not isinstance(pinned, dict) or not SHA256.fullmatch(str(pinned.get(value))):
                raise ValueError(f"Embedded font {value} needs a SHA-256 pin in recipe.fonts")
            names.append(match.group(1))
        name, bold = names
        if name in fonts or bold == name:
            raise ValueError(f"Duplicate or self-referencing embedded font {name}")
        fonts[name] = (entry["file"], bold)
    for name, (_, bold) in fonts.items():
        if bold is not None and bold not in fonts:
            raise ValueError(f"The bold font of {name} must be embedded too")
    for entry in declared:
        bold_file = entry.get("bold")
        if bold_file is not None and fonts[FONT_FILE.fullmatch(bold_file).group(1)][0] != bold_file:
            raise ValueError(f"The bold font file {bold_file} must be embedded exactly as declared")
    # A reader older than renderer 0.11.0 does not register bold companions as independent faces.
    # A cycle would therefore hide every face in that cycle there, despite all files being present.
    checked = set()
    for name in fonts:
        path = set()
        current = name
        while current is not None and current not in checked:
            if current in path:
                raise ValueError("Embedded font bold references must not form a cycle")
            path.add(current)
            current = fonts[current][1]
        checked.update(path)
    return fonts


def sync_fonts(db, spec, font_dir):
    """Bind edition names to immutable shared bytes, deduplicated by content hash."""
    edition_id = spec["id"]
    fonts = declared_fonts(spec)
    pinned = spec["recipe"].get("fonts") or {}
    stored = dict(db.execute("SELECT name,sha256 FROM fixed_page_font WHERE editionId=?", (edition_id,)))
    for name, (file, bold) in fonts.items():
        expected = pinned[file]
        shared = db.execute("SELECT data FROM fixed_page_font_data WHERE sha256=?", (expected,)).fetchone()
        if shared is not None:
            if not isinstance(shared[0], bytes) or hashlib.sha256(shared[0]).hexdigest() != expected:
                raise ValueError(f"Stored shared font {expected} does not match its SHA-256")
        else:
            path = font_dir / file if font_dir is not None else None
            if path is None or not path.is_file():
                raise ValueError(f"Font file {file} of edition {edition_id} is missing from {font_dir}")
            data = path.read_bytes()
            if hashlib.sha256(data).hexdigest() != expected:
                raise ValueError(f"Font file {file} of edition {edition_id} does not match its recipe pin")
            db.execute("INSERT INTO fixed_page_font_data VALUES (?,?)", (expected, data))
        if stored.get(name) == expected:
            db.execute("UPDATE fixed_page_font SET boldName=? WHERE editionId=? AND name=? AND boldName IS NOT ?",
                       (bold, edition_id, name, bold))
            continue
        db.execute("""
            INSERT INTO fixed_page_font(editionId,name,sha256,boldName) VALUES (?,?,?,?)
            ON CONFLICT(editionId,name) DO UPDATE SET sha256=excluded.sha256, boldName=excluded.boldName
        """, (edition_id, name, expected, bold))
    db.executemany("DELETE FROM fixed_page_font WHERE editionId=? AND name=?",
                   ((edition_id, name) for name in stored.keys() - fonts.keys()))


def registry_editions(registry):
    if isinstance(registry, Path):
        registry = json.loads(registry.read_text(encoding="utf-8"))
    if not isinstance(registry, dict) or not isinstance(registry.get("editions"), list):
        raise ValueError("Registry must contain an editions array")
    editions = {}
    for spec in registry["editions"]:
        edition_id = spec.get("id") if isinstance(spec, dict) else None
        if not isinstance(edition_id, str) or not edition_id or edition_id in editions:
            raise ValueError("Duplicate or empty edition identity")
        if not FILE_ID.fullmatch(edition_id):
            raise ValueError(f"Edition id {edition_id!r} must match {FILE_ID.pattern}")
        editions[edition_id] = spec
    return editions


def release_asset_pin(spec):
    """The validated releaseAsset of an edition, or None. It excludes an in-tree artifact."""
    pin = spec.get("releaseAsset")
    if pin is None:
        return None
    if "artifact" in spec:
        raise ValueError(f"Edition {spec['id']} pins both an artifact path and a release asset")
    if (not isinstance(pin, dict) or set(pin) != RELEASE_PIN_KEYS
            or not isinstance(pin["repo"], str) or not RELEASE_REPO.fullmatch(pin["repo"])
            or not isinstance(pin["tag"], str) or not RELEASE_TAG.fullmatch(pin["tag"])
            or pin["name"] != f"{spec['id']}.json.zst"
            or type(pin["bytes"]) is not int or not 0 < pin["bytes"] <= MAX_ARTIFACT_BYTES
            or not all(isinstance(pin[k], str) and SHA256.fullmatch(pin[k])
                       for k in ("sha256", "decodedSha256", "inputHash"))):
        raise ValueError(f"Edition {spec['id']} has an invalid releaseAsset pin: it needs exactly "
                         f"{', '.join(sorted(RELEASE_PIN_KEYS))}, and name <edition id>.json.zst")
    return pin


def store_edition(db, edition_id, title, recipe, state, built, format_version=DEFAULT_FORMAT):
    # formatVersion describes the stored pages; it changes only when an artifact replaces them.
    db.execute("""
        INSERT INTO fixed_page_edition(id,title,formatVersion,recipeJson,inputHash,builtInputHash)
        VALUES (?,?,?,?,?,?)
        ON CONFLICT(id) DO UPDATE SET title=excluded.title, formatVersion=excluded.formatVersion,
            recipeJson=excluded.recipeJson, inputHash=excluded.inputHash, builtInputHash=excluded.builtInputHash
        WHERE title IS NOT excluded.title OR formatVersion IS NOT excluded.formatVersion
           OR recipeJson IS NOT excluded.recipeJson
           OR inputHash IS NOT excluded.inputHash OR builtInputHash IS NOT excluded.builtInputHash
    """, (edition_id, title, format_version, canonical(recipe), state, built))


def read_artifact(path, previous_digest, decoded_digest=None, format_version=None):
    """An unchanged artifact needs only a bounded streaming read, even for a whole volume."""
    limit = MAX_FORMAT_1_ARTIFACT_BYTES if format_version == 1 else MAX_ARTIFACT_BYTES

    def too_large():
        if format_version == 1:
            return ValueError(f"Artifact {path.name} decodes to more than {MAX_FORMAT_1_ARTIFACT_BYTES} bytes, the "
                              "limit of formatVersion 1; publish this edition in formatVersion 2")
        return ValueError(f"An edition artifact exceeds {MAX_ARTIFACT_BYTES} decoded bytes")
    with path.open("rb") as stream:
        if previous_digest:
            file_hash = hashlib.sha256()
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                file_hash.update(block)
            if file_hash.hexdigest() == previous_digest:
                return None, previous_digest
            stream.seek(0)
        file_hash = hashlib.sha256()
        if path.name.endswith(".json.zst"):
            import zstandard
            # Hash the original transport bytes, just like an uncompressed artifact.
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                file_hash.update(block)
            stream.seek(0)
            with zstandard.ZstdDecompressor(max_window_size=128 * 1024 * 1024).stream_reader(stream) as reader:
                decoded = io.BytesIO()
                while block := reader.read(1024 * 1024):
                    if decoded.tell() + len(block) > limit:
                        raise too_large()
                    decoded.write(block)
                content = decoded.getvalue()
        else:
            content = stream.read(limit + 1)
            file_hash.update(content)
        if len(content) > limit:
            raise too_large()
    if decoded_digest is not None and hashlib.sha256(content).hexdigest() != decoded_digest:
        raise ValueError(f"Decoded artifact {path.name} differs from its pinned decodedSha256")
    # Bind the new receipt to exactly the bytes being parsed.
    artifact = json.loads(content)
    if not isinstance(artifact, dict):
        raise ValueError("An edition artifact must be an object")
    return artifact, file_hash.hexdigest()


def import_pages(db, edition_id, pages, current_hashes, inputs, empty_pages=frozenset(), encoder=None,
                 recipe_fonts=None, exact_text=False, lost_targets=None, wrong_refs=None):
    if not isinstance(pages, list) or not pages:
        raise ValueError("Empty or malformed edition artifact")
    if not all(current_hashes.values()):
        raise ValueError("Source contentHash must be populated before importing pages")
    old_pages = set(db.execute(
        "SELECT volume,page FROM fixed_page_page WHERE editionId=?", (edition_id,)))
    seen = set()
    orders = {}
    verified_sources = set()
    empty_seen = set()
    source_books = set()
    renderer = RENDERER_BASE
    for record in pages:
        if encoder is None:
            payload = verify_page(db, record, current_hashes, verified_sources, inputs, empty_pages)
        else:
            payload = verify_page_v2(db, record, current_hashes, verified_sources, inputs, empty_pages, exact_text,
                                     lost_targets, wrong_refs)
        require_pinned_fonts(record["payload"], recipe_fonts)
        renderer = max(renderer, required_renderer(record["payload"]))
        for covered in record["coverage"]:
            source = covered if encoder is not None else covered.get("source")
            if source is not None:
                source_books.add(source["bookId"])
        key = (record["payload"]["tract"], record["payload"]["page"])
        if key in seen:
            raise sqlite3.IntegrityError(f"Duplicate page {key!r} in edition {edition_id!r}")
        seen.add(key)
        if not record["payload"]["els"]:
            empty_seen.add(key)
        ordinal = orders.get(key[0], 0)
        orders[key[0]] = ordinal + 1
        db.execute("""
            INSERT INTO fixed_page_page(editionId,volume,page,ordinal,coverageJson,payloadSha256,payload)
            VALUES (?,?,?,?,?,?,?)
            ON CONFLICT(editionId,volume,page) DO UPDATE SET ordinal=excluded.ordinal,
                coverageJson=excluded.coverageJson, payloadSha256=excluded.payloadSha256, payload=excluded.payload
            WHERE ordinal IS NOT excluded.ordinal OR payloadSha256 IS NOT excluded.payloadSha256
               OR coverageJson IS NOT excluded.coverageJson OR payload IS NOT excluded.payload
        """, (edition_id, *key, ordinal, canonical(record["coverage"]), digest(payload),
              payload if encoder is None else encoder.encode(payload)))
    if empty_seen != empty_pages:
        # A stale declaration would silently permit a later empty page.
        raise ValueError(f"Declared empty pages of edition {edition_id!r} are absent or not empty")
    db.executemany("DELETE FROM fixed_page_page WHERE editionId=? AND volume=? AND page=?",
                   ((edition_id, *key) for key in old_pages - seen))
    old_books = {row[0] for row in db.execute(
        "SELECT bookId FROM fixed_page_dependency WHERE editionId=?", (edition_id,))}
    db.executemany("DELETE FROM fixed_page_dependency WHERE editionId=? AND bookId=?",
                   ((edition_id, book) for book in old_books - current_hashes.keys()))
    db.executemany("""
        INSERT INTO fixed_page_dependency(editionId,bookId,contentHash) VALUES (?,?,?)
        ON CONFLICT(editionId,bookId) DO UPDATE SET contentHash=excluded.contentHash
        WHERE contentHash IS NOT excluded.contentHash
    """, ((edition_id, book, str(value)) for book, value in current_hashes.items()))
    store_source_books(db, edition_id, source_books)
    return renderer


def store_source_books(db, edition_id, books):
    """fixed_page_source_book: the library books the edition's pages cover, so a reader need not scan coverage."""
    old = {row[0] for row in db.execute("SELECT bookId FROM fixed_page_source_book WHERE editionId=?", (edition_id,))}
    db.executemany("DELETE FROM fixed_page_source_book WHERE editionId=? AND bookId=?",
                   ((edition_id, book) for book in sorted(old - books)))
    db.executemany("INSERT INTO fixed_page_source_book(editionId,bookId) VALUES (?,?)",
                   ((edition_id, book) for book in sorted(books - old)))


def backfill_source_books(db, edition_id):
    """Pages kept from a database that predates fixed_page_source_book get their rows once."""
    if db.execute("SELECT 1 FROM fixed_page_source_book WHERE editionId=? LIMIT 1", (edition_id,)).fetchone() is None:
        store_source_books(db, edition_id, stored_source_books(db, edition_id))


def stored_source_books(db, edition_id):
    """The covered books of stored pages, both formats; a book the library no longer holds is left out."""
    return {row[0] for row in db.execute("""
        SELECT DISTINCT coalesce(json_extract(c.value,'$.bookId'), json_extract(c.value,'$.source.bookId'))
        FROM fixed_page_page p, json_each(p.coverageJson) c
        WHERE p.editionId=? AND coalesce(json_extract(c.value,'$.bookId'), json_extract(c.value,'$.source.bookId'))
              IN (SELECT id FROM book)""", (edition_id,))}


def sync_edition(db, spec, base, previous_spec, cache, inputs, artifact_dir=None, encoders=None, release_dir=None):
    edition_id = spec["id"]
    title = spec.get("title")
    if not isinstance(title, str) or not title:
        raise ValueError(f"Missing title for edition {edition_id}")
    recipe = json.loads(validate_recipe(spec))
    format_version = edition_format(spec)
    empty_pages = declared_empty_pages(spec)
    empty_receipt = sorted([tract, page] for tract, page in empty_pages)
    exact_text = declared_exact_text(spec)
    presentation = declared_presentation(spec)
    # An artifact from the pinned artifact directory must match; a registry artifact may be stale.
    directory_artifact = directory_artifact_path(artifact_dir, edition_id) if artifact_dir is not None else None
    pin = release_asset_pin(spec)
    previous = db.execute("SELECT builtInputHash,recipeJson,formatVersion FROM fixed_page_edition WHERE id=?",
                          (edition_id,)).fetchone()
    built, old_recipe = (previous[0], json.loads(previous[1])) if previous else (None, {})
    page_count = db.execute("SELECT COUNT(*) FROM fixed_page_page WHERE editionId=?", (edition_id,)).fetchone()[0]
    # Until an artifact replaces them, the stored pages keep the format they were written in.
    stored_format = previous[2] if previous and page_count else format_version
    current_hashes = {}
    missing = []
    for book_id in spec["books"]:
        row = db.execute("SELECT contentHash FROM book WHERE id=?", (book_id,)).fetchone()
        if row is None:
            missing.append(book_id)
        else:
            current_hashes[book_id] = row[0]
    if missing:
        known = set(previous_spec.get("books", [])) | set(old_recipe.get("books", []))
        if not set(missing).issubset(known):
            raise ValueError(f"Missing source book(s) for edition {edition_id}: {sorted(set(missing) - known)}")
        if directory_artifact is not None:
            raise ValueError(f"Artifact directory provides edition {edition_id}, whose source books are missing")
        state = digest(canonical(format_state({"missing": missing, "recipe": recipe}, spec)))
        if presentation is not None:
            recipe["presentation"] = presentation
        store_edition(db, edition_id, title, recipe, state, None, stored_format)
        backfill_source_books(db, edition_id)
        return {"editionId": edition_id, "inputHash": state, "needsBuild": True, "missingBooks": missing}

    state, _ = input_state(db, spec, cache, inputs)
    stored_hashes = dict(db.execute(
        "SELECT bookId,contentHash FROM fixed_page_dependency WHERE editionId=?", (edition_id,)))
    # Match the reader: all declared books exist, have populated hashes, and exactly match the stored dependencies.
    ready = (state == built and page_count > 0 and all(current_hashes.values())
             and stored_hashes == {book: str(value) for book, value in current_hashes.items()})
    # The receipt belongs to the stored pages (built), even if today's inputs
    # are stale. Reuse requires both the current input state and dependencies.
    receipt = old_recipe.get("reviewedArtifact") if built is not None else None
    if isinstance(receipt, dict) and receipt.get("pageCount") != page_count:
        # A known incomplete materialization cannot remain visible even when its artifact was withdrawn.
        ready = False
        receipt = None
        built = None
    artifact = None
    lost_targets = None
    path = directory_artifact
    pinned = path is None and pin is not None
    if pinned:
        # A pinned asset built for other inputs is stale, like a registry artifact: the edition needs a build.
        if pin["inputHash"] != state:
            print(f"::notice::release asset {pin['repo']}@{pin['tag']}/{pin['name']} was built for other inputs; "
                  f"{edition_id} needs a build")
            pinned = False
        elif release_dir is None:
            print(f"::notice::no release asset directory; {edition_id} keeps its stored pages, if any")
            pinned = False
        else:
            path = Path(release_dir).resolve() / pin["name"]
            if not path.is_file():
                raise ValueError(f"Pinned release asset {pin['name']} of {edition_id} was not fetched")
            with path.open("rb") as stream:
                actual = hashlib.file_digest(stream, "sha256").hexdigest()
            if path.stat().st_size != pin["bytes"] or actual != pin["sha256"]:
                raise ValueError(f"Release asset {pin['name']} differs from its pinned size or SHA-256")
    if path is None and spec.get("artifact"):
        path = (base / spec["artifact"]).resolve()
        if not path.is_relative_to(base.resolve()):
            raise ValueError("Artifact leaves registry directory")
    if path is not None:
        # A changed empty-page or exact-text declaration requires the pages to be verified again.
        can_reuse = (ready and isinstance(receipt, dict) and "requiredRenderer" in receipt
                     and receipt.get("emptyPages", []) == empty_receipt
                     and receipt.get("exactText", False) == exact_text)
        artifact, artifact_hash = read_artifact(path, receipt.get("sha256") if can_reuse else None,
                                                pin["decodedSha256"] if pinned else None, format_version)
        if pinned and artifact_hash != pin["sha256"]:
            raise ValueError(f"Release asset {pin['name']} differs from its pinned SHA-256")
        if artifact is not None:
            if artifact.get("editionId") != edition_id:
                raise ValueError("Mismatched edition artifact")
            if artifact.get("inputHash") != state:
                if path == directory_artifact:
                    raise ValueError(f"Artifact directory copy of edition {edition_id} does not match its input state")
                if pinned:
                    raise ValueError(f"Release asset {pin['name']} does not carry its pinned inputHash")
                artifact = None
            elif not isinstance(artifact.get("pages"), list) or not artifact["pages"]:
                raise ValueError("Empty or malformed edition artifact")
            elif artifact.get("formatVersion", DEFAULT_FORMAT) != format_version:
                raise ValueError(f"Artifact of edition {edition_id} is not in format {format_version}")
            else:
                if previously_imported(pin, receipt, artifact_hash, previous_spec):
                    lost_targets = []
                receipt = {"sha256": artifact_hash, "pageCount": len(artifact["pages"])}
                if empty_receipt:
                    receipt["emptyPages"] = empty_receipt
                if exact_text:
                    receipt["exactText"] = True
    if presentation is not None:
        recipe["presentation"] = presentation
    if receipt:
        recipe["reviewedArtifact"] = receipt
    store_edition(db, edition_id, title, recipe, state, state if artifact is not None else built,
                  format_version if artifact is not None else stored_format)
    if artifact is not None:
        encoder = None
        if format_version == 2:
            if encoders is None:
                encoders = {}
            if "payload" not in encoders:
                encoders["payload"] = PayloadEncoder(db)
            encoder = encoders["payload"]
        wrong_refs = []
        required = import_pages(db, edition_id, artifact["pages"], current_hashes, inputs, empty_pages, encoder,
                                recipe["recipe"]["fonts"], exact_text, lost_targets, wrong_refs)
        warn_page_problems(edition_id, lost_targets,
                           "run targets do not name one line of this library; the pages are kept")
        warn_page_problems(edition_id, wrong_refs, "anchored page sources have a ref that is not their line's; "
                           "the reader refuses to act on text selected from them")
        if required > renderer_version(recipe["recipe"]["renderer"]):
            raise ValueError(f"Pages of edition {edition_id} need renderer {version_text(required)}, "
                             f"but its recipe pins {recipe['recipe']['renderer']}")
        # Clients hide an edition whose pages need a newer renderer than their own.
        receipt["requiredRenderer"] = version_text(required)
        store_edition(db, edition_id, title, recipe, state, state, format_version)
        ready = True
    else:
        backfill_source_books(db, edition_id)
    return {"editionId": edition_id, "inputHash": state, "needsBuild": not ready, "previousInputHash": previous[0] if previous else None}


def sync_locked(db, registry, base, previous_registry, artifact_dir=None, font_dir=None, release_dir=None):
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='schema_meta'").fetchone():
        raise ValueError("Missing library schema_meta table")
    stamp = db.execute("SELECT value FROM schema_meta WHERE key='db_schema_version'").fetchone()
    if stamp is None or not str(stamp[0]).isascii() or not str(stamp[0]).isdecimal():
        raise ValueError("Missing or invalid library db_schema_version")
    version = int(stamp[0])
    if 1 <= version < SCHEMA["version"]:
        return []
    if version != SCHEMA["version"]:
        raise ValueError(f"Unsupported library db_schema_version {version}")
    # Reject a wrong database, including an empty SQLite file, before any DDL.
    db.execute("SELECT id,title,contentHash FROM book LIMIT 0")
    db.execute("SELECT id,bookId,lineIndex FROM line LIMIT 0")
    ensure_schema(db)
    specs = registry_editions(registry)
    for edition_id, spec in specs.items():
        reject_unknown(spec, EDITION_KEYS, "registry key", f"Edition {edition_id}")
    check_groups(specs)
    if any(edition_format(spec) != DEFAULT_FORMAT for spec in specs.values()):
        require_current_schema(db)
    previous = registry_editions(previous_registry) if previous_registry is not None else {}
    cache, report, encoders = {}, [], {}
    inputs = SourceInputs(db) if specs else None
    for edition_id, spec in specs.items():
        report.append(sync_edition(db, spec, base, previous.get(edition_id, {}), cache, inputs,
                                   artifact_dir, encoders, release_dir))
        sync_fonts(db, spec, base / "fonts" if font_dir is None else font_dir)
    old_ids = {row[0] for row in db.execute("SELECT id FROM fixed_page_edition")}
    db.executemany("DELETE FROM fixed_page_edition WHERE id=?", ((x,) for x in old_ids - specs.keys()))
    # Font rows ride deltas as a snapshot table, outside the edition foreign key.
    db.execute("DELETE FROM fixed_page_font WHERE editionId NOT IN (SELECT id FROM fixed_page_edition)")
    db.execute("DELETE FROM fixed_page_font_data WHERE sha256 NOT IN (SELECT sha256 FROM fixed_page_font)")
    return report


def sync(db, registry, base, previous_registry=None, artifact_dir=None, font_dir=None, release_dir=None):
    """Read the source snapshot, validate the asset and publish it in a single transaction."""
    if artifact_dir is not None and not Path(artifact_dir).is_dir():
        raise ValueError(f"Artifact directory {artifact_dir} does not exist")
    if release_dir is not None and not Path(release_dir).is_dir():
        raise ValueError(f"Release asset directory {release_dir} does not exist")
    artifact_dir = Path(artifact_dir) if artifact_dir is not None else None
    db.execute("PRAGMA foreign_keys=ON")
    if not db.execute("PRAGMA foreign_keys").fetchone()[0]:
        raise ValueError("Fixed-page import requires foreign keys")
    if not db.in_transaction:
        with db:
            db.execute("BEGIN IMMEDIATE")
            return sync_locked(db, registry, base, previous_registry, artifact_dir, font_dir, release_dir)
    # Embedded callers own their outer transaction. A later failure must undo only this import.
    db.execute("SAVEPOINT import_fixed_pages")
    try:
        report = sync_locked(db, registry, base, previous_registry, artifact_dir, font_dir, release_dir)
    except BaseException:
        db.execute("ROLLBACK TO import_fixed_pages")
        raise
    finally:
        db.execute("RELEASE import_fixed_pages")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, type=Path)
    parser.add_argument("--registry", type=Path, default=ROOT / "fixed-pages/editions.json")
    parser.add_argument("--previous-registry", type=Path,
                        help="Registry from the previous published release, to identify retired source books. "
                             "In a database that never held the edition, an artifact counts as already imported, "
                             "so a lost run target is only a warning, when releaseAsset pins the same SHA-256 "
                             "in both registries")
    parser.add_argument("--artifact-dir", type=Path,
                        help="Pinned artifact directory holding <edition id>.json[.zst]; takes precedence over the registry")
    parser.add_argument("--release-dir", type=Path,
                        help="Directory of fetched releaseAsset files (tool/fixed_page_release_assets.py fetch)")
    parser.add_argument("--font-dir", type=Path,
                        help="Directory holding the embedFonts files; defaults to fonts/ beside the registry")
    parser.add_argument("--report", required=True, type=Path)
    parser.add_argument("--check-run-text", action="store_true",
                        help="Warn when an anchored run's text contradicts the source words it names")
    args = parser.parse_args()
    SourceInputs.check_run_text = args.check_run_text
    db = sqlite3.connect(args.db.resolve().as_uri() + "?mode=rw", uri=True)
    try:
        report = sync(db, args.registry, args.registry.parent, args.previous_registry, args.artifact_dir,
                      args.font_dir, args.release_dir)
    finally:
        db.close()
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
