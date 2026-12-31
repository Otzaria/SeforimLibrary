#!/usr/bin/env python3
"""Which Sefaria books and editions enter the library: the one place that decides.

The forum announcement (SefariaExport), the DB build and the manual-links sync all run this
file, so they follow the same rules. The announcement runs it some minutes before the build pins
its inputs, so a change made in between can still change a decision. The importer reads the decisions and refuses to run when they
do not cover the export exactly. The user's guide is docs/SEFARIA_SELECTION.md.

A book or edition is `allow`, `reject` or `undecided`. Only `allow` is imported: what no rule
covers stays out and waits for a human. First match wins.

Books
  1. books_blacklist.txt      reject
  2. a new book named like an Otzaria book, or without a Hebrew edition: undecided. The
     importer would skip the Otzaria book, and links to it would land on other lines.
  3. books_whitelist.txt      allow   an explicit line beats the author and group rules
  4. authors_blacklist.txt    reject  one rejected author is enough,
     groups_blacklist.txt     reject  and so is a rejected series or category; when another
                                      rule approves the same book, the conflict is undecided
  5. sefaria_registry.tsv     allow   what the library already holds
  6. authors_whitelist.txt    allow   every author must be trusted
     groups_whitelist.txt     allow
  7. anything else            undecided

Editions of an allowed book
  1. not Hebrew / unusable    reject  the importer's own gates
  2. white_versions.txt       allow   `book | edition`
  3. black_versions.txt       reject
  4. white_versions.txt       allow   `edition`, in every book
  5. sefaria_registry.tsv     allow
  6. a book not registered yet: its editions come with it
  7. anything else            undecided

The same title in a whitelist and its blacklist is an error, not a precedence question.

merged.json is a mosaic of all Hebrew editions, so an edition that is not allowed can still
supply the book's own text. Such a book gets `text_from`: the files to merge instead.

Nothing leaves silently. The registry is what the newest published build holds, so what a list
blocks stays in it, and is announced, until a build without it is out. It keeps a fingerprint of
every text, so an item Sefaria renamed without touching its text is followed. When a registered
book or edition stops matching and something undecided may be the same item with both changed,
the run reports a blocker and the build stops.
"""

from __future__ import annotations

import argparse
import ast
import csv
import hashlib
import io
import json
import os
import re
import subprocess
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from pathlib import Path

FORMAT = 1
RESOURCES = Path(__file__).resolve().parents[1] / "generator/sefariasqlite/src/jvmMain/resources"
BOOKS_WHITE, BOOKS_BLACK = "books_whitelist.txt", "books_blacklist.txt"
AUTHORS_WHITE, AUTHORS_BLACK = "authors_whitelist.txt", "authors_blacklist.txt"
VERSIONS_WHITE, VERSIONS_BLACK = "white_versions.txt", "black_versions.txt"
GROUPS_WHITE, GROUPS_BLACK = "groups_whitelist.txt", "groups_blacklist.txt"
PREFERRED, REGISTRY = "preferred_versions.txt", "sefaria_registry.tsv"
LIST_FILES = (BOOKS_WHITE, BOOKS_BLACK, AUTHORS_WHITE, AUTHORS_BLACK, GROUPS_WHITE, GROUPS_BLACK,
              VERSIONS_WHITE, VERSIONS_BLACK, PREFERRED, REGISTRY)
# These may hold only comments. Any other list without entries is a broken file.
MAY_BE_EMPTY = {BOOKS_WHITE, AUTHORS_WHITE, VERSIONS_WHITE, GROUPS_WHITE, GROUPS_BLACK}
SERIES, CATEGORY = "סדרה", "קטגוריה"
# More registered books than this gone at once is a broken export, not Sefaria's editing.
MAX_MISSING = 10

ALLOW, REJECT, UNDECIDED = "allow", "reject", "undecided"
NO_LANGUAGE = "אין actualLanguage בקובץ המהדורה"

# SefariaAuthorNames.kt missingHebrewAuthorNames; a test pins the two together.
MISSING_HEBREW_AUTHORS = {
    "abraham-cohen": "אברהם כהן",
    "joseph-albo": "יוסף אלבו",
    "meir-posner": "מאיר פוזנר",
    "meshullam-feivush-heller": "משולם פייבוש הלר",
    "nissim-chaim-moshe-mizrachi": "ניסים חיים משה מזרחי",
    "nissim-gaon": "ניסים גאון",
    "sherira-gaon": "שרירא גאון",
    "shmuel-bornsztain-of-sochatchov": "שמואל בורנשטיין מסוכטשוב",
    "yissachar-eilenburg": "יששכר בער איילנבורג",
    "yisrael-friedman1": "ישראל פרידמן מרוז'ין",
    "yitzchak-adarbi": "יצחק אדרבי",
}


class SelectionError(Exception):
    """The lists or the export cannot be read; no decision may be made from them."""


# --- text ------------------------------------------------------------------------------------

def key(value):
    """normalizeTitleKey (SefariaImportText.kt)."""
    if value is None or not value.strip():
        return None
    for quote in "\"'\u05F3\u05F4":
        value = value.replace(quote, "")
    # Java's \s is ASCII whitespace only.
    return re.sub(r"[ \t\n\x0b\f\r]+", " ", value.lower()).replace("_", " ").strip() or None


def author_name(raw):
    """normalizeAuthorName (AuthorNameNormalization.kt)."""
    raw = re.sub("[\\u0591-\\u05BD\\u05BF-\\u05C7]", "", raw)
    raw = re.sub("[\\u200E\\u200F\\u202A-\\u202E\\u2066-\\u2069\\uFEFF]", "", raw)
    return re.sub("[\\s\\u00A0\\u2000-\\u200B\\u202F\\u205F\\u3000]+", " ", raw).strip()


def author_key(value):
    """Also ignores nikud, bidi marks and odd spaces, which Sefaria's author names carry."""
    return key(author_name(value))


def category_path(categories):
    """normalizedBookPath without the title: the path the blacklist's `category/title` lines use."""
    parts, i = [], 0
    clean = [c.replace('"', "״").strip() for c in categories if c.strip()]
    while i < len(clean):
        if clean[i] == "תלמוד" and clean[i + 1:i + 2] in (["בבלי"], ["ירושלמי"]):
            parts.append("תלמוד " + clean[i + 1])
            i += 2
        else:
            parts.append(clean[i])
            i += 1
    return "/".join(parts)


def book_path(categories, title):
    return "/".join(filter(None, (category_path(categories), title.replace('"', "״").strip())))


def text_of(value):
    """A JSON string, trimmed; None for anything else or for blank text."""
    return (value.strip() or None) if isinstance(value, str) else None


# --- the lists -------------------------------------------------------------------------------

@dataclass(frozen=True)
class Entry:
    line: int
    text: str


def read_entries(directory, name):
    path = Path(directory) / name
    try:
        text = path.read_text(encoding="utf-8-sig")
    except (OSError, UnicodeDecodeError) as error:
        raise SelectionError(f"{name}: cannot be read ({error})") from None
    if not text.strip():
        raise SelectionError(f"{name}: the file is empty")
    entries = []
    for number, raw in enumerate(text.split("\n"), 1):
        line = raw.removeprefix("\uFEFF").strip()
        if re.match(r"(<{7}|={7}|>{7})( |$)", line):
            raise SelectionError(f"{name}:{number}: unresolved merge conflict")
        if line and not line.startswith("#"):
            entries.append(Entry(number, line.replace('\\"', '"').replace("\\'", "'")))
    if not entries and name not in MAY_BE_EMPTY:
        raise SelectionError(f"{name}: the file has no entries")
    return entries


@dataclass
class RegisteredBook:
    en: str
    he: str
    missing_since: str = ""
    editions: dict = field(default_factory=dict)  # versionTitle -> RegisteredEdition


@dataclass(frozen=True)
class RegisteredEdition:
    source: str
    rank: str  # among the editions merged.json is made of, or ""
    text: str  # fingerprint


REGISTRY_HEADER = """\
# ספרי ספריא והמהדורות שכבר בספרייה. קובץ מכונה: scripts/sefaria_selection.py record כותב אותו.
# לא עורכים ביד: כדי להוציא ספר או מהדורה מוסיפים שורה לרשימה השחורה, והיא גוברת על הקובץ הזה.
# B <title> <heTitle> <missing since> | E <versionTitle> <versionSource> <rank in the main text> <text fingerprint>
"""


def read_registry(directory):
    path = Path(directory) / REGISTRY
    try:
        lines = path.read_text(encoding="utf-8").split("\n")
    except (OSError, UnicodeDecodeError) as error:
        raise SelectionError(f"{REGISTRY}: cannot be read ({error})") from None
    books, current, editions, totals = {}, None, 0, None
    for number, line in enumerate(lines, 1):
        if not line or line.startswith("#"):
            continue
        fields = line.split("\t")
        if fields[0] == "B" and len(fields) == 4 and fields[1] and fields[2]:
            if fields[1] in books:
                raise SelectionError(f"{REGISTRY}:{number}: {fields[1]} is listed twice")
            current = books[fields[1]] = RegisteredBook(*fields[1:])
        elif fields[0] == "E" and len(fields) == 5 and fields[1] and current is not None:
            if fields[1] in current.editions:
                raise SelectionError(f"{REGISTRY}:{number}: edition listed twice")
            current.editions[fields[1]] = RegisteredEdition(*fields[2:])
            editions += 1
        elif fields[0] == "TOTAL" and len(fields) == 3 and all(f.isdigit() for f in fields[1:]):
            totals = (int(fields[1]), int(fields[2]))
        else:
            raise SelectionError(f"{REGISTRY}:{number}: malformed line")
    # The closing TOTAL line catches a truncated or half-merged file.
    if not books or totals != (len(books), editions):
        raise SelectionError(f"{REGISTRY}: holds {len(books)} books and {editions} editions, declares {totals}")
    return books


def render_registry(books):
    def clean(value):
        return re.sub(r"[\t\r\n]+", " ", value or "").strip()

    out, editions = [REGISTRY_HEADER], 0
    for book in sorted(books.values(), key=lambda b: b.en):
        out.append(f"B\t{clean(book.en)}\t{clean(book.he)}\t{book.missing_since}\n")
        for title, edition in sorted(book.editions.items()):
            out.append(f"E\t{clean(title)}\t{clean(edition.source)}\t{edition.rank}\t{edition.text}\n")
            editions += 1
    out.append(f"TOTAL\t{len(books)}\t{editions}\n")
    return "".join(out)


class Lists:
    def __init__(self, directory, preferred=None):
        """`preferred`: the preferred_versions.txt compiled into the importer, when it is not in `directory`."""
        self.directory = Path(directory)
        homes = {name: self.directory for name in LIST_FILES}
        if preferred is not None:
            homes[PREFERRED] = Path(preferred).parent
        raw = {name: read_entries(homes[name], name) for name in LIST_FILES if name != REGISTRY}
        self.registry = read_registry(directory)
        self.sha256 = {name: hashlib.sha256((homes[name] / name).read_bytes()).hexdigest()
                       for name in LIST_FILES}

        self.books_white = self._titles(raw[BOOKS_WHITE], BOOKS_WHITE)
        self.books_black = self._titles(raw[BOOKS_BLACK], BOOKS_BLACK)
        self.paths_black = set()
        for entry in raw[BOOKS_BLACK]:
            if "/" in entry.text or "\\" in entry.text:
                parts = [p for p in entry.text.replace("\\", "/").split("/") if p.strip()]
                self.paths_black.add(book_path(parts[:-1], parts[-1]))
        self.authors_black = self._titles(raw[AUTHORS_BLACK], AUTHORS_BLACK, author_key)
        self.authors_white = {}  # name key -> (Entry, slug or None)
        for entry in raw[AUTHORS_WHITE]:
            name, _, slug = (part.strip() for part in entry.text.partition("|"))
            if author_key(name) is None:
                raise SelectionError(f"{AUTHORS_WHITE}:{entry.line}: no author name")
            self.authors_white[author_key(name)] = (entry, slug or None)
        self.groups_white = self._groups(raw[GROUPS_WHITE], GROUPS_WHITE)
        self.groups_black = self._groups(raw[GROUPS_BLACK], GROUPS_BLACK)
        self.white = self._versions(raw[VERSIONS_WHITE], VERSIONS_WHITE)
        self.black = self._versions(raw[VERSIONS_BLACK], VERSIONS_BLACK)
        self.preferred = {}
        for entry in raw[PREFERRED]:
            title, *files = (part.strip() for part in entry.text.split("|"))
            if key(title) and files:
                self.preferred[key(title)] = files

        for white, black, white_name, black_name in (
            (self.books_white, self.books_black, BOOKS_WHITE, BOOKS_BLACK),
            (self.authors_white, self.authors_black, AUTHORS_WHITE, AUTHORS_BLACK),
            (self.groups_white, self.groups_black, GROUPS_WHITE, GROUPS_BLACK),
            (self.white, self.black, VERSIONS_WHITE, VERSIONS_BLACK),
        ):
            if both := sorted(str(k) for k in set(white) & set(black)):
                raise SelectionError(f"in both {white_name} and {black_name}: {'; '.join(both)}")

    @staticmethod
    def _titles(entries, name, key=key):
        out = {}
        for entry in entries:
            if key(entry.text) is None:
                raise SelectionError(f"{name}:{entry.line}: no title")
            out.setdefault(key(entry.text), entry)
        return out

    @staticmethod
    def _groups(entries, name):
        """(SERIES, title key) or (CATEGORY, category path) -> Entry"""
        out = {}
        for entry in entries:
            kind, _, value = (part.strip() for part in entry.text.partition("|"))
            if kind not in (SERIES, CATEGORY) or key(value) is None:
                raise SelectionError(f"{name}:{entry.line}: expected `{SERIES} | name` or `{CATEGORY} | path`")
            out.setdefault((kind, key(value) if kind == SERIES else category_path(value.split("/"))), entry)
        return out

    @staticmethod
    def _versions(entries, name):
        """(book key or None for every book, edition key) -> Entry"""
        out = {}
        for entry in entries:
            book, separator, edition = entry.text.partition("|")
            pair = (key(book), key(edition)) if separator else (None, key(entry.text))
            if pair[1] is None or (separator and pair[0] is None):
                raise SelectionError(f"{name}:{entry.line}: expected `edition` or `book | edition`")
            out.setdefault(pair, entry)
        return out


# --- the export ------------------------------------------------------------------------------

@dataclass
class Edition:
    title: str
    he_title: str | None = None
    source: str = ""
    file: str | None = None  # None: the edition is known only from merged.json
    language: str | None = None
    unusable: str | None = None
    priority: float | None = None
    decision: str = UNDECIDED
    rule: str = ""
    registered: bool = False
    renamed_from: str | None = None


@dataclass
class Author:
    he: str
    slug: str | None
    names: frozenset  # name keys
    decision: str = UNDECIDED


@dataclass
class SefariaBook:
    path: str  # of merged.json, relative to the export root
    en: str
    he: str
    he_categories: list
    authors: list
    series: str | None
    editions: list
    main: list  # titles of the editions merged.json took text from, in merge order
    decision: str = UNDECIDED
    rule: str = ""
    text_from: list | None = None
    registered: bool = False
    held: bool = False  # undecided for a reason that no approval overrides


def read_json(path):
    try:
        with open(path, encoding="utf-8") as handle:
            return json.load(handle)
    except (OSError, ValueError):
        return None


class Export:
    """The books as SefariaBookPayloadReader.readHeader sees them."""

    def __init__(self, root, author_changes=None):
        self.root = self._find_root(Path(root))
        self.authors = self._author_forms()
        self.canonical = author_changes or {}
        self.schemas, self.schema_lookup = {}, {}
        for path in sorted((self.root / "schemas").glob("*.json")):
            doc = read_json(path)
            node = doc.get("schema") if isinstance(doc, dict) else None
            if not isinstance(node, dict):
                continue
            self.schemas[path.name] = doc
            for title in (node.get("title"), node.get("heTitle")):
                if isinstance(title, str) and key(title):
                    self.schema_lookup.setdefault(key(title), path.name)
        self.skipped = []  # (path, reason): books the importer cannot read
        self.books = []
        for directory, folders, files in os.walk(self.root / "json"):
            folders.sort()
            if "merged.json" in files:
                self._read_book(Path(directory), sorted(files))
        if not self.books:
            raise SelectionError(f"{root}: no Sefaria books found")
        for name, values in (("title", [b.en for b in self.books]), ("heTitle", [b.he for b in self.books])):
            if repeated := [v for v, n in Counter(values).items() if n > 1]:
                raise SelectionError(f"several books share one {name}: {'; '.join(repeated[:5])}")

    @staticmethod
    def _find_root(root):
        for candidate in (root, root / "database_export", *sorted(root.glob("*/database_export"))):
            if (candidate / "json").is_dir() and (candidate / "schemas").is_dir():
                return candidate
        raise SelectionError(f"{root}: no json/ and schemas/ in the export")

    def _author_forms(self):
        path = self.root / "authors.json"
        if not path.is_file():
            return {}
        records = read_json(path)
        if not isinstance(records, list):
            raise SelectionError(f"{path}: not a JSON array")
        return {r["slug"].strip(): [t["text"].strip() for t in r.get("titles") or []
                                    if t.get("lang") == "he" and text_of(t.get("text"))]
                for r in records if text_of(r.get("slug"))}

    def _schema(self, *candidates):
        for candidate in (c for c in candidates if c):
            if name := self.schema_lookup.get(key(candidate)):
                return self.schemas[name]
            if doc := self.schemas.get(candidate.replace(" ", "_") + ".json"):
                return doc
        return None

    def _authors_of(self, schema):
        out = []
        for entry in schema.get("authors") or []:
            slug = text_of(entry.get("slug"))
            he = text_of(entry.get("he")) or MISSING_HEBREW_AUTHORS.get(slug) or text_of(entry.get("en"))
            if he is None:
                continue
            names = {he, *self.authors.get(slug, ())}
            names |= {self.canonical[author_name(n)] for n in names if author_name(n) in self.canonical}
            out.append(Author(he, slug, frozenset(filter(None, map(author_key, names)))))
        return out

    def _read_book(self, directory, files):
        rel = (directory / "merged.json").relative_to(self.root).as_posix()
        merged = read_json(directory / "merged.json")
        if not isinstance(merged, dict) or "text" not in merged:
            self.skipped.append((rel, "merged.json unreadable or without text"))
            return
        folder = directory.name
        schema = self._schema(text_of(merged.get("title")), text_of(merged.get("heTitle")),
                              folder.replace("_", " "), folder)
        if schema is None:
            self.skipped.append((rel, "no schema"))
            return
        node = schema["schema"]
        en = node.get("title") or merged.get("title") or folder
        he = node.get("heTitle") or merged.get("heTitle") or en
        categories = next((c for c in (schema.get("heCategories"), node.get("heCategories"),
                                       merged.get("categories")) if isinstance(c, list)), [])
        pairs = [(text_of(p[0]), p[1] if len(p) > 1 and isinstance(p[1], str) else "")
                 for p in merged.get("versions") or [] if isinstance(p, list) and p and text_of(p[0])]
        editions = [self._read_edition(directory / name) for name in files
                    if name.lower().endswith(".json") and name.lower() != "merged.json"]
        listed = {e.title for e in editions}
        for title, source in pairs:
            if title not in listed:
                listed.add(title)
                editions.append(Edition(title, source=source))
        collective = schema.get("collective_title")
        self.books.append(SefariaBook(
            path=rel, en=en, he=he, he_categories=[c for c in categories if isinstance(c, str)],
            authors=self._authors_of(schema),
            series=text_of(collective.get("he")) if isinstance(collective, dict) else None,
            editions=editions, main=list(dict.fromkeys(title for title, _ in pairs)),
        ))

    @staticmethod
    def _read_edition(path):
        doc = read_json(path)
        if not isinstance(doc, dict):
            return Edition(path.stem, file=path.name, unusable="unparsable file")
        title, language = text_of(doc.get("versionTitle")), text_of(doc.get("actualLanguage"))
        try:
            priority = float(doc["priority"])
        except (KeyError, TypeError, ValueError):
            priority = None
        return Edition(
            title or path.stem, text_of(doc.get("versionTitleInHebrew")), text_of(doc.get("versionSource")) or "",
            path.name, language,
            "no versionTitle/text" if title is None or "text" not in doc else None, priority,
        )

    def edition_text(self, book, file):
        return read_json((self.root / book.path).parent / file)["text"]

    def fingerprint(self, book, edition):
        """"" when the edition has no text of its own: several editions known only from merged.json."""
        if edition.file is None and book.main != [edition.title] or edition.unusable:
            return ""
        text = self.edition_text(book, edition.file or "merged.json")
        if is_blank(text):
            return ""
        return hashlib.sha256(json.dumps(text, ensure_ascii=False, sort_keys=True).encode()).hexdigest()[:16]


def read_file(path):
    try:
        return Path(path).read_text(encoding="utf-8-sig")
    except (OSError, UnicodeDecodeError) as error:
        raise SelectionError(f"{path}: cannot be read ({error})") from None


def parse_author_changes(text, path="sefaria_author_changes.csv"):
    """ForDB sefaria_author_changes.csv: normalized Sefaria name -> canonical name."""
    rows = list(csv.reader(io.StringIO(text)))
    if not rows or "שם בספריא" not in rows[0]:
        raise SelectionError(f"{path}: expected a שם בספריא header")
    rows = [r for r in rows[1:] if any(cell.strip() for cell in r)]
    if any(len(r) < 2 or not author_name(r[0]) or not author_name(r[1]) for r in rows):
        raise SelectionError(f"{path}: malformed row")
    return {author_name(r[0]): author_name(r[1]) for r in rows if author_name(r[1]) != "-"}


def title_keys(paths, source):
    titles = frozenset(filter(None, (key(p.rsplit("/", 1)[-1][:-4]) for p in paths if p.endswith(".txt"))))
    if not titles:
        raise SelectionError(f"{source}: no Otzaria books")
    return titles


def read_otzaria_library(repository):
    """(titles of the books an otzaria-library clone packages, its author changes), at HEAD. The
    clone needs no working tree. Its BOOK_ROOTS say what is packaged: other .txt files never ship."""
    def git(*arguments):
        done = subprocess.run(["git", "-C", str(repository), *arguments], capture_output=True)
        if done.returncode:
            raise SelectionError(f"{repository}: git {arguments[0]}: {done.stderr.decode(errors='replace').strip()}")
        return done.stdout.decode("utf-8")

    try:
        roots = next(ast.literal_eval(node.value) for node in ast.parse(git("show", "HEAD:manual_links_packaging.py")).body
                     if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", None) == "BOOK_ROOTS")
    except (StopIteration, SyntaxError, ValueError):
        raise SelectionError(f"{repository}: no BOOK_ROOTS in manual_links_packaging.py") from None
    prefixes = tuple(root + "/" for root in roots)
    paths = [p for p in git("ls-tree", "-r", "-z", "--name-only", "HEAD").split("\0") if p.startswith(prefixes)]
    return title_keys(paths, repository), parse_author_changes(git("show", "HEAD:ForDB/sefaria_author_changes.csv"))


# --- merging, as merged.json does ------------------------------------------------------------

def is_blank(element):
    if isinstance(element, str):
        return not element.strip()
    if isinstance(element, list):
        return all(map(is_blank, element))
    if isinstance(element, dict):
        return all(map(is_blank, element.values()))
    return element is None


def merge_texts(primary, fill):
    """mergeVersionTexts (SefariaPreferredVersions.kt): `fill` enters only where `primary` is blank."""
    if is_blank(primary):
        return primary if fill is None else fill
    if is_blank(fill):
        return primary
    if isinstance(primary, list) and isinstance(fill, list):
        rows = range(max(len(primary), len(fill)))
        merged = (merge_texts(primary[i] if i < len(primary) else None, fill[i] if i < len(fill) else None)
                  for i in rows)
        return ["" if m is None else m for m in merged]
    if isinstance(primary, dict) and isinstance(fill, dict):
        merged = {k: merge_texts(primary.get(k), fill.get(k)) for k in {**primary, **fill}}
        return {k: v for k, v in merged.items() if v is not None}
    return primary


# --- the decision ----------------------------------------------------------------------------

@dataclass
class Selection:
    books: list
    lists: Lists
    skipped: list
    blockers: list = field(default_factory=list)
    alerts: list = field(default_factory=list)
    registered: dict = field(default_factory=dict)  # export title -> RegisteredBook
    same_in_books: dict = field(default_factory=dict)  # an alert that many books may share -> their titles


def decide(export, lists, otzaria_titles=frozenset()):
    """`otzaria_titles`: title keys of the books otzaria-library packages, when known."""
    selection = Selection(export.books, lists, export.skipped)
    selection.registered = registered = match_registry(export, lists.registry, selection)
    used = set()
    ambiguous = trusted_name_conflicts(export.books, lists)
    for name, slugs in ambiguous.items():
        selection.alerts.append(
            f"{AUTHORS_WHITE}: השם «{name}» שייך לכמה מחברים ({', '.join(slugs)}) ולכן אינו מאשר דבר; "
            f"יש לכתוב «{name} | {slugs[0]}» או מזהה אחר")
    for book in export.books:
        entry = registered.get(book.en)
        book.registered = entry is not None
        taken = entry is None and key(book.he) in otzaria_titles
        book.decision, book.rule = decide_book(book, lists, entry, taken, ambiguous, used, selection)
        decide_editions(export, book, lists, entry, used, selection)
        if book.decision == ALLOW:
            isolate_main_text(export, book, lists, entry, selection)
            if book.decision == ALLOW:  # the importer reads no edition of a book that was just held
                selection.blockers += [
                    f"«{book.he} | {e.title}»: אין actualLanguage בקובץ, והייבוא ייפול עליו. "
                    "שורה ברשימות לא תעזור: צריך לתקן את הייצוא ב־SefariaExport"
                    for e in book.editions if e.rule == NO_LANGUAGE]
        elif book.decision == UNDECIDED and entry is not None:
            selection.blockers.append(f"הספר «{book.he}» כבר בספרייה, ועכשיו אין הכרעה לגביו: {book.rule}")
        if book.decision == ALLOW and entry and key(entry.he) != key(book.he) and key(book.he) in otzaria_titles:
            selection.blockers.append(
                f"ספריא שינתה את שם הספר «{entry.he}» ל«{book.he}», ויש ספר של אוצריא בשם הזה, והוא היה נעלם. "
                f"יש לשנות את שמו או להסיר אותו ב־otzaria-library, או לחסום את הספר של ספריא ב־{BOOKS_BLACK}")
    report_missing(selection, registered)
    for text, titles in selection.same_in_books.items():
        selection.alerts.append(f"{text}. בספרים: {', '.join(f'«{t}»' for t in titles)}")
    for name, entries in ((BOOKS_WHITE, lists.books_white), (VERSIONS_WHITE, lists.white),
                          (GROUPS_WHITE, lists.groups_white), (GROUPS_BLACK, lists.groups_black)):
        for entry in entries.values():
            if (name, entry.line) not in used:
                selection.alerts.append(f"{name}:{entry.line}: «{entry.text}» אינה תואמת דבר בייצוא של ספריא")
    for entry, _ in lists.authors_white.values():
        if (AUTHORS_WHITE, entry.line) not in used:
            selection.alerts.append(f"{AUTHORS_WHITE}:{entry.line}: «{entry.text}» אינו תואם שום מחבר בייצוא של ספריא")
    return selection


def match_registry(export, registry, selection):
    """Export title -> its registered book. The English title is the key. A book Sefaria renamed is
    followed by its Hebrew title or by its text, unless the registered title is still in the export."""
    present = {book.en for book in export.books}
    out = {book.en: registry[book.en] for book in export.books if book.en in registry}
    gone = {entry.en: entry for entry in registry.values() if entry.en not in present}

    def follow(names_of_entry, names_of_book):
        names = {name: entry for entry in gone.values() for name in names_of_entry(entry) if name}
        found = defaultdict(list)
        for book in export.books if names else ():
            if book.en not in out:
                if entry := next((names[n] for n in names_of_book(book) if n in names), None):
                    found[entry.en].append(book)
        for en, books in found.items():
            if len(books) > 1:  # which of them it is, a person decides; report_missing stops the build
                continue
            entry, book = gone.pop(en), books[0]
            out[book.en] = entry
            selection.alerts.append(
                f"ספריא שינתה את שם הספר «{entry.he}» ({entry.en}) ל«{book.he}» ({book.en}); הוא נשאר")

    follow(lambda entry: [key(entry.he)], lambda book: [key(book.he)])
    follow(lambda entry: [e.text for e in entry.editions.values()],
           lambda book: (export.fingerprint(book, e) for e in book.editions))
    return out


def trusted_name_conflicts(books, lists):
    """A bare trusted name that several Sefaria authors share names nobody in particular."""
    slugs = defaultdict(set)
    for book in books:
        for author in book.authors:
            for name in author.names & lists.authors_white.keys():
                slugs[name].add(author.slug or author.he)
    return {lists.authors_white[name][0].text: sorted(found) for name, found in slugs.items()
            if len(found) > 1 and lists.authors_white[name][1] is None}


def decide_book(book, lists, entry, taken, ambiguous, used, selection):
    titles = [k for k in (key(book.he), key(book.en)) if k]
    white = next((lists.books_white[t] for t in titles if t in lists.books_white), None)
    black = next((lists.books_black[t] for t in titles if t in lists.books_black), None)
    if white and black:
        raise SelectionError(f"{book.en} is in {BOOKS_WHITE}:{white.line} and in {BOOKS_BLACK}:{black.line}")
    if black or book_path(book.he_categories, book.he) in lists.paths_black:
        return REJECT, "הספר ברשימה השחורה"
    if white:
        used.add((BOOKS_WHITE, white.line))

    def trusted(author):
        for name in author.names & lists.authors_white.keys():
            line, slug = lists.authors_white[name]
            if line.text not in ambiguous and slug in (None, author.slug):
                used.add((AUTHORS_WHITE, line.line))
                return True
        return False

    def grouped(side, name):
        path = category_path(book.he_categories).split("/")
        keys = [(CATEGORY, "/".join(path[:n])) for n in range(len(path), 0, -1)]
        if book.series:
            keys.insert(0, (SERIES, key(book.series)))
        for group in keys:
            if group in side:
                used.add((name, side[group].line))
                return f"ה{side[group].text.replace(' | ', ' ')}"
        return None

    good = [a.he for a in book.authors if trusted(a)]
    bad = [a.he for a in book.authors if a.names & lists.authors_black.keys()]
    for author in book.authors:
        author.decision = REJECT if author.he in bad else ALLOW if author.he in good else UNDECIDED
    approvals = [f"המחבר {name} מאושר" for name in good]
    rejections = [f"המחבר {name} חסום" for name in bad]
    if group := grouped(lists.groups_white, GROUPS_WHITE):
        approvals.append(f"{group} מאושרת")
        good = [a.he for a in book.authors]
    if other := grouped(lists.groups_black, GROUPS_BLACK):
        rejections.append(f"{other} חסומה")

    if entry is None and not rejections:
        blocked = None
        if taken:
            blocked = "יש ספר של אוצריא בשם הזה, והוא היה נעלם; תחילה יש להסיר אותו מ־otzaria-library או לשנות את שמו"
        elif not has_hebrew_edition(book, lists):
            blocked = "אין לספר מהדורה בעברית שאינה חסומה"
        if blocked:
            if white:
                selection.alerts.append(f"{BOOKS_WHITE}:{white.line}: «{book.he}» לא נכנס: {blocked}")
            book.held = True
            return UNDECIDED, blocked
    if white:
        return ALLOW, "הספר ברשימה הלבנה"
    if approvals and rejections:
        return UNDECIDED, "כללים סותרים: " + ", ".join(approvals + rejections)
    if rejections:
        return REJECT, ", ".join(rejections)
    if entry is not None:
        return ALLOW, "כבר בספרייה"
    if group or (good and len(good) == len(book.authors)):
        return ALLOW, ", ".join(approvals)
    if good:
        rest = ", ".join(a.he for a in book.authors if a.he not in good)
        return UNDECIDED, f"רק חלק מהמחברים מאושרים; ללא הכרעה: {rest}"
    return UNDECIDED, "אין כלל על המחבר" if book.authors else "לספר אין מחבר"


def has_hebrew_edition(book, lists):
    """merged.json names no languages, so an edition without a file counts unless its title is
    marked with a foreign one, as Sefaria does (`... [yi]`)."""
    books = [key(book.he), key(book.en)]
    for edition in book.editions:
        titles = [k for k in (key(edition.title), key(edition.he_title)) if k]
        if any((b, t) in lists.black for b in (*books, None) for t in titles) or edition.unusable:
            continue
        if edition.language == "he" if edition.file else not re.search(r"\[(?!he\])[a-z]{2,3}\]$", edition.title):
            return True
    return False


def decide_editions(export, book, lists, entry, used, selection):
    books = [key(book.he), key(book.en)]
    preferred = next((lists.preferred[b] for b in books if b in lists.preferred), [])
    registered = entry.editions if entry else {}
    present = {e.title for e in book.editions}
    gone = {e.text: title for title, e in registered.items() if e.text and title not in present}
    for edition in book.editions:
        edition.registered = edition.title in registered
        titles = [k for k in (key(edition.title), key(edition.he_title)) if k]
        mine, everywhere = [(b, t) for b in books for t in titles], [(None, t) for t in titles]

        def listed(side, pairs, name=None):
            hit = next((side[p] for p in pairs if p in side), None)
            if hit and name:
                used.add((name, hit.line))
            return hit

        if edition.unusable:
            result = REJECT, edition.unusable
        elif edition.file and edition.language is None:
            result = UNDECIDED, NO_LANGUAGE
        elif edition.file and edition.language != "he":
            result = REJECT, f"המהדורה אינה בעברית ({edition.language})"
        elif listed(lists.white, mine, VERSIONS_WHITE):
            if listed(lists.black, mine):
                raise SelectionError(f"{book.en} | {edition.title}: in {VERSIONS_WHITE} and in {VERSIONS_BLACK}")
            result = ALLOW, "המהדורה ברשימה הלבנה"
        elif listed(lists.black, mine + everywhere):
            result = REJECT, "המהדורה ברשימה השחורה"
        elif listed(lists.white, everywhere, VERSIONS_WHITE):
            result = ALLOW, "המהדורה מאושרת בכל הספרים"
        elif edition.registered:
            result = ALLOW, "כבר בספרייה"
        elif gone and (old := gone.get(export.fingerprint(book, edition))):
            result = ALLOW, f"כבר בספרייה בשם «{old}»"
            edition.registered, edition.renamed_from = True, old
            selection.same_in_books.setdefault(
                f"ספריא שינתה שם של מהדורה, והיא נשארת: «{old}» היא עכשיו «{edition.title}»", []).append(book.he)
        elif edition.file in preferred:
            result = ALLOW, f"מוצהרת ב־{PREFERRED}"
        elif entry is None:
            result = book.decision, "נכנסת עם הספר" if book.decision == ALLOW else "ממתינה להכרעה על הספר"
        else:
            result = UNDECIDED, "מהדורה חדשה של ספר קיים"
        edition.decision, edition.rule = result


def isolate_main_text(export, book, lists, entry, selection):
    """Keep text of editions that are not allowed out of the book's own lines."""
    if any(k in lists.preferred for k in (key(book.he), key(book.en))):
        return  # read from its declared files, never from merged.json
    by_title = {e.title: e for e in book.editions}
    # A blacklisted edition loses only its own row, as black_versions.txt documents.
    held = [e for e in book.editions if e.decision != ALLOW and e.rule != "המהדורה ברשימה השחורה"]
    tainted = [t for t in book.main if by_title[t] in held]
    if not tainted:
        return
    # The order of the last merge the library took, then today's order, then Sefaria's priority.
    ranks = {title: int(e.rank) for title, e in (entry.editions if entry else {}).items() if e.rank}
    last = float("inf")
    usable = [e for e in book.editions if e not in held and e.file]
    usable.sort(key=lambda e: (ranks.get(e.renamed_from or e.title, last),
                               book.main.index(e.title) if e.title in book.main else last,
                               -e.priority if e.priority is not None else last, e.file))
    text = None
    for edition in usable:
        text = merge_texts(text, export.edition_text(book, edition.file))
    names = ", ".join(tainted)
    if is_blank(text) and entry is None:
        # The book was approved already, so approving it again would change nothing.
        reasons = ", ".join(f"{t} ({NO_LANGUAGE})" if by_title[t].rule == NO_LANGUAGE else t for t in tainted)
        book.decision, book.rule, book.held = UNDECIDED, f"כל הטקסט ממהדורות שלא אושרו: {reasons}", True
        return
    if is_blank(text):
        selection.blockers.append(
            f"כל הטקסט של «{book.he}» מגיע עכשיו ממהדורה שלא אושרה: {names}. "
            f"אם זו אותה מהדורה בשם חדש, יש לאשר אותה ב־{VERSIONS_WHITE}")
        return
    book.text_from = [e.file for e in usable]
    selection.same_in_books.setdefault(f"הטקסט נבנה בלי מהדורה שלא אושרה: {names}", []).append(book.he)


def report_missing(selection, registered):
    """Registered items the export no longer has, and what may be the same item renamed."""
    matched = {entry.en for entry in registered.values()}
    folders = {key(path.split("/")[-2]): reason for path, reason in selection.skipped}
    missing = 0
    waiting = [b for b in selection.books if b.decision == UNDECIDED and b.en not in registered]
    for entry in selection.lists.registry.values():
        if entry.en in matched or entry.missing_since:
            continue
        missing += 1
        if reason := folders.get(key(entry.en)):
            selection.blockers.append(f"הספר «{entry.he}» ({entry.en}) בספרייה, אבל הייצוא שלו אינו קריא: {reason}")
            continue
        editions = {key(t) for t in entry.editions}
        same = [b for b in waiting if editions & {key(e.title) for e in b.editions}]
        if same:
            selection.blockers.append(
                f"הספר «{entry.he}» ({entry.en}) נעלם מהייצוא, וספר שממתין להכרעה עשוי להיות אותו ספר בשם חדש: "
                + ", ".join(f"«{b.he}» ({b.en})" for b in same)
                + f". יש להוסיף אותו ל־{BOOKS_WHITE} או ל־{BOOKS_BLACK}")
        else:
            selection.alerts.append(f"הספר «{entry.he}» ({entry.en}) כבר אינו בייצוא של ספריא")
    if missing > MAX_MISSING:
        selection.blockers.append(f"{missing} ספרים מהספרייה חסרים בייצוא; נראה שהייצוא פגום")
    for book in selection.books:
        entry = registered.get(book.en)
        if entry is None or book.decision != ALLOW:
            continue
        gone = [t for t in entry.editions if t not in {e.renamed_from or e.title for e in book.editions}]
        new = [e.title for e in book.editions if e.decision == UNDECIDED]
        if gone and new:
            selection.blockers.append(
                f"ב«{book.he}» נעלמה המהדורה {', '.join(gone)}, ויש מהדורה שלא אושרה: {', '.join(new)}. "
                f"אם זה שינוי שם יש לאשר אותה ב־{VERSIONS_WHITE}, ואם לא, לחסום אותה ב־{VERSIONS_BLACK}")
            continue
        for title in gone:
            selection.same_in_books.setdefault(
                f"המהדורה «{title}» כבר אינה בייצוא של ספריא, והיא יוצאת מהספרייה", []).append(book.he)


# --- output ----------------------------------------------------------------------------------

def as_json(selection):
    return {
        "format": FORMAT,
        "lists_sha256": selection.lists.sha256,
        "blockers": selection.blockers,
        "alerts": selection.alerts,
        "skipped": [list(item) for item in selection.skipped],
        "books": [{
            "path": b.path, "en": b.en, "he": b.he, "category": category_path(b.he_categories),
            "authors": [{"he": a.he, "slug": a.slug, "decision": a.decision} for a in b.authors],
            "registered": b.registered, "decision": b.decision, "rule": b.rule, "held": b.held, "text_from": b.text_from,
            "editions": [{"title": e.title, "file": e.file, "registered": e.registered, "language": e.language,
                          "decision": e.decision, "rule": e.rule} for e in b.editions],
        } for b in sorted(selection.books, key=lambda b: b.path)],
    }


def record(export, selection, today):
    """The registry after this selection: everything allowed is registered, renames are followed.
    A book that left the export stays, dated, so that its return needs no new approval."""
    out = {}
    for book in selection.books:
        if book.decision != ALLOW:
            continue
        editions = {e.title: RegisteredEdition(
            e.source, str(book.main.index(e.title)) if e.title in book.main else "", export.fingerprint(book, e),
        ) for e in book.editions if e.decision == ALLOW}
        out[book.en] = RegisteredBook(book.en, book.he, "", editions)
    followed = {entry.en for entry in selection.registered.values()}
    for entry in selection.lists.registry.values():
        if entry.en not in followed:
            out[entry.en] = RegisteredBook(entry.en, entry.he, entry.missing_since or today, entry.editions)
    return out


def digest(lists):
    """What the user decided, whatever the comments say. The registry is left out: recording what
    already entered changes no decision, so it must not make a finished build look outdated."""
    names = [name for name in LIST_FILES if name not in (REGISTRY, PREFERRED)]
    entries = {name: sorted({e.text for e in read_entries(lists.directory, name)}) for name in names}
    return hashlib.sha256(json.dumps(entries, ensure_ascii=False, sort_keys=True).encode()).hexdigest()


def summary(selection):
    books = Counter(b.decision for b in selection.books)
    editions = Counter(e.decision for b in selection.books if b.decision == ALLOW for e in b.editions)
    return (f"Sefaria selection: books {dict(books)}, editions of allowed books {dict(editions)}, "
            f"blockers {len(selection.blockers)}, alerts {len(selection.alerts)}")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("check-lists", help="validate the lists alone")
    commands.add_parser("digest", help="print one sha256 of the hand-edited lists")
    decide_cmd = commands.add_parser("decide", help="decide every book and edition of an export")
    decide_cmd.add_argument("--out", type=Path, required=True)
    decide_cmd.add_argument("--report-only", action="store_true", help="exit 0 even when there are blockers")
    record_cmd = commands.add_parser("record", help="register what the lists allow in an export; "
                                       "only for a published build: .github/scripts/record_sefaria_registry.sh")
    record_cmd.add_argument("--today", required=True, help="YYYY-MM-DD, for books that left the export")
    for command in (decide_cmd, record_cmd):
        command.add_argument("--export", type=Path, required=True)
        command.add_argument("--otzaria-library", type=Path,
                             help="a git clone of otzaria-library: its books and its author changes")
        command.add_argument("--otzaria-books", type=Path,
                             help="without a clone: file names of the packaged .txt books, one per line")
        command.add_argument("--author-changes", type=Path, help="without a clone: sefaria_author_changes.csv")
        command.add_argument("--preferred-versions", type=Path,
                             help="the importer's own preferred_versions.txt, when it is not in --lists")
    for command in commands.choices.values():
        command.add_argument("--lists", type=Path, default=RESOURCES)
    args = parser.parse_args(argv)

    try:
        lists = Lists(args.lists, getattr(args, "preferred_versions", None))
        if args.command == "check-lists":
            print(f"ok: {len(lists.registry)} registered books")
            return 0
        if args.command == "digest":
            print(digest(lists))
            return 0
        titles, changes = frozenset(), None
        if args.otzaria_library:
            titles, changes = read_otzaria_library(args.otzaria_library)
        if args.otzaria_books:
            titles = title_keys(read_file(args.otzaria_books).splitlines(), args.otzaria_books)
        if args.author_changes:
            changes = parse_author_changes(read_file(args.author_changes), args.author_changes)
        export = Export(args.export, changes)
        selection = decide(export, lists, titles)
    except SelectionError as error:
        print(f"::error::{error}")
        return 2
    print(summary(selection))
    for text in selection.alerts:
        print(f"::warning::{text}")
    for text in selection.blockers:
        print(f"::error::{text}")
    if args.command == "record":
        if selection.blockers:
            return 1
        (args.lists / REGISTRY).write_text(render_registry(record(export, selection, args.today)), encoding="utf-8")
        return 0
    args.out.write_text(json.dumps(as_json(selection), ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    return 1 if selection.blockers and not args.report_only else 0


if __name__ == "__main__":
    sys.exit(main())
