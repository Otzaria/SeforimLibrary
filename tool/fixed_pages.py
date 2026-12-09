"""Import reviewed fixed-page artifacts and report editions requiring a rebuild.

The layout generator is deliberately external. Recipes and reviewed artifacts are
library inputs; all published rows travel inside seforim.db and its normal deltas.
"""
import argparse
import hashlib
import json
from pathlib import Path
import sqlite3
import math
import re

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = json.loads((ROOT / "fixed-page-schema.json").read_text(encoding="utf-8"))
# Contract 2 signs every library table reachable from a declared book. Contract 3
# signs only the book identity and line content a layout consumes; a recipe opts in.
DEFAULT_CONTRACT = 2
CONTRACTS = (2, 3)
# Edition IDs name artifact files in an artifact directory, so they must be plain file names.
FILE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(value):
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def ensure_schema(db):
    for table in SCHEMA["tables"]:
        db.execute(table["ddl"])
    for statement in SCHEMA["indexes"]:
        db.execute(statement)


class SourceInputs:
    """Readers and Zstd contexts for one SQLite snapshot."""

    def __init__(self, db):
        self.db = db
        self.tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        self._shapes = {}
        self._decompressors = {}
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

    book_columns = [col for col in inputs.shape("book")[0] if col != "contentHash"]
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


def consumed_fingerprint(db, book_id, inputs=None):
    """Contract 3: the book identity and each decoded line, nothing derived from them."""
    inputs = inputs or SourceInputs(db)
    book = db.execute("SELECT id,title FROM book WHERE id=?", (book_id,)).fetchone()
    if book is None:
        raise ValueError(f"Missing source book {book_id}")
    hasher = hashlib.sha256()
    hasher.update(b"B" + canonical(list(book)).encode() + b"\n")
    rows = db.execute(f"SELECT l.lineIndex,l.heRef,{inputs.line_text} FROM line l {inputs.line_join} "
                      "WHERE l.bookId=? ORDER BY l.lineIndex,l.id", (book_id,))
    for index, reference, text in rows:
        hasher.update(b"L" + canonical([index, reference, inputs.decode(text)]).encode() + b"\n")
    return hasher.hexdigest()


def recipe_contract(recipe):
    contract = recipe.get("contract", DEFAULT_CONTRACT)
    if type(contract) is not int or contract not in CONTRACTS:
        raise ValueError(f"Recipe contract must be one of {list(CONTRACTS)}")
    return contract


def validate_recipe(spec):
    ids = spec["books"]
    if (not isinstance(ids, list) or not ids or any(type(v) is not int or v <= 0 for v in ids)
            or len(set(ids)) != len(ids)):
        raise ValueError("Each recipe needs distinct official source book IDs")
    recipe = spec["recipe"]
    if not isinstance(recipe, dict) or not all(recipe.get(k) for k in ("generator", "rules", "renderer", "fonts")):
        raise ValueError("Recipe must pin generator, rules, renderer and fonts")
    recipe_contract(recipe)
    return canonical({"recipe": recipe, "books": ids})


def input_state(db, spec, cache, inputs=None):
    encoded_recipe = validate_recipe(spec)
    contract = recipe_contract(spec["recipe"])
    book_fingerprint = consumed_fingerprint if contract == 3 else fingerprint
    inputs = inputs or SourceInputs(db)
    sources = []
    for book_id in spec["books"]:
        key = (contract, book_id)
        if key not in cache:
            cache[key] = book_fingerprint(db, book_id, inputs)
        sources.append([book_id, cache[key]])
    return digest(canonical({"contract": contract, "recipe": spec["recipe"], "inputs": sources})), encoded_recipe


def finite_number(value):
    return type(value) in (int, float) and math.isfinite(value)


def page_run_hashes(payload, allow_empty=False):
    if type(payload.get("v")) is not int or payload["v"] != 1:
        raise ValueError("Unsupported page format")
    for key in ("tract", "page"):
        if not isinstance(payload.get(key), str) or not payload[key]:
            raise ValueError("Invalid page identity")
    for key in ("w", "h"):
        value = payload.get(key)
        if type(value) not in (int, float) or not 0 < value < 100_000:
            raise ValueError("Invalid page dimensions")
    for key in ("boldEm", "leadEm"):
        value = payload.get(key)
        if not finite_number(value) or value <= 0:
            raise ValueError("Invalid page typography")
    elements = payload.get("els")
    if not isinstance(elements, list) or not (elements or allow_empty):
        raise ValueError("Empty or malformed page")

    expected = {}
    for element_index, element in enumerate(elements):
        if not isinstance(element, dict):
            raise ValueError("Invalid page element")
        classes = element.get("c")
        if not isinstance(classes, list) or not all(isinstance(c, str) for c in classes):
            raise ValueError("Invalid element classes")
        for field in ("r", "l", "t", "w", "h", "fs", "dw", "bw", "df", "ink"):
            value = element.get(field)
            if value is not None and not finite_number(value):
                raise ValueError(f"Invalid element geometry: {field}")
        for field in ("ta", "si", "jc", "short", "dk"):
            value = element.get(field)
            if value is not None and not isinstance(value, str):
                raise ValueError(f"Invalid element text metadata: {field}")
        for field in ("db", "so"):
            value = element.get(field)
            # Dart's native JSON decoder returns a double outside signed int64.
            if value is not None and (type(value) is not int or not -(1 << 63) <= value < (1 << 63)):
                raise ValueError(f"Invalid element integer metadata: {field}")
        runs = element.get("runs")
        if not isinstance(runs, list):
            raise ValueError("Invalid element runs")
        for run_index, run in enumerate(runs):
            if not isinstance(run, list) or len(run) not in (2, 3):
                raise ValueError("Invalid text run")
            text, flags = run[:2]
            if not isinstance(text, str) or not isinstance(flags, list) or not all(isinstance(f, str) for f in flags):
                raise ValueError("Invalid text run text or flags")
            if text:
                expected[element_index, run_index] = digest(text)
    return expected


def verify_source(db, source, source_ids, verified_sources, inputs):
    if not isinstance(source, dict):
        raise ValueError("A covered source must be an object")
    book_id = source.get("bookId")
    if type(book_id) is not int or book_id not in source_ids:
        raise ValueError("Undeclared source dependency")
    first, last = source.get("firstLine"), source.get("lastLine")
    if type(first) is not int or type(last) is not int or first < 0 or last < first:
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


def directory_artifact_path(artifact_dir, edition_id):
    """An artifact directory holds <edition id>.json."""
    if not FILE_ID.fullmatch(edition_id):
        raise ValueError(f"Edition id {edition_id!r} cannot name an artifact file")
    root = artifact_dir.resolve()
    path = (root / f"{edition_id}.json").resolve()
    if not path.is_relative_to(root):
        raise ValueError("Artifact leaves the artifact directory")
    if path.exists() and not path.is_file():
        raise ValueError(f"Artifact for {edition_id!r} in the artifact directory is not a file")
    if not path.exists():
        print(f"::notice::artifact directory has no {edition_id}.json; using the registry artifact, if any")
        return None
    return path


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


def store_edition(db, edition_id, title, recipe, state, built):
    db.execute("""
        INSERT INTO fixed_page_edition(id,title,formatVersion,recipeJson,inputHash,builtInputHash)
        VALUES (?,?,1,?,?,?)
        ON CONFLICT(id) DO UPDATE SET title=excluded.title, recipeJson=excluded.recipeJson,
            inputHash=excluded.inputHash, builtInputHash=excluded.builtInputHash
        WHERE title IS NOT excluded.title OR recipeJson IS NOT excluded.recipeJson
           OR inputHash IS NOT excluded.inputHash OR builtInputHash IS NOT excluded.builtInputHash
    """, (edition_id, title, canonical(recipe), state, built))


def read_artifact(path, previous_digest):
    """An unchanged artifact needs only a bounded streaming read, even for a whole volume."""
    with path.open("rb") as stream:
        if previous_digest:
            file_hash = hashlib.sha256()
            for block in iter(lambda: stream.read(1024 * 1024), b""):
                file_hash.update(block)
            if file_hash.hexdigest() == previous_digest:
                return None, previous_digest
            stream.seek(0)
        content = stream.read()
    # Bind the new receipt to exactly the bytes being parsed.
    artifact = json.loads(content)
    if not isinstance(artifact, dict):
        raise ValueError("An edition artifact must be an object")
    return artifact, hashlib.sha256(content).hexdigest()


def import_pages(db, edition_id, pages, current_hashes, inputs, empty_pages=frozenset()):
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
    for record in pages:
        payload = verify_page(db, record, current_hashes, verified_sources, inputs, empty_pages)
        key = (record["payload"]["tract"], record["payload"]["page"])
        if key in seen:
            raise sqlite3.IntegrityError(f"Duplicate page {key!r} in edition {edition_id!r}")
        seen.add(key)
        if not record["payload"]["els"]:
            empty_seen.add(key)
        ordinal = orders.get(key[0], 0)
        orders[key[0]] = ordinal + 1
        db.execute("""
            INSERT INTO fixed_page_page(editionId,volume,page,ordinal,payload,payloadSha256,coverageJson)
            VALUES (?,?,?,?,?,?,?)
            ON CONFLICT(editionId,volume,page) DO UPDATE SET ordinal=excluded.ordinal,
                payload=excluded.payload, payloadSha256=excluded.payloadSha256, coverageJson=excluded.coverageJson
            WHERE ordinal IS NOT excluded.ordinal OR payloadSha256 IS NOT excluded.payloadSha256
               OR coverageJson IS NOT excluded.coverageJson OR payload IS NOT excluded.payload
        """, (edition_id, *key, ordinal, payload, digest(payload), canonical(record["coverage"])))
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


def sync_edition(db, spec, base, previous_books, cache, inputs, artifact_dir=None):
    edition_id = spec["id"]
    title = spec.get("title")
    if not isinstance(title, str) or not title:
        raise ValueError(f"Missing title for edition {edition_id}")
    recipe = json.loads(validate_recipe(spec))
    empty_pages = declared_empty_pages(spec)
    empty_receipt = sorted([tract, page] for tract, page in empty_pages)
    # An artifact from the pinned artifact directory must match; a registry artifact may be stale.
    directory_artifact = directory_artifact_path(artifact_dir, edition_id) if artifact_dir is not None else None
    previous = db.execute("SELECT builtInputHash,recipeJson FROM fixed_page_edition WHERE id=?",
                          (edition_id,)).fetchone()
    built, old_recipe = (previous[0], json.loads(previous[1])) if previous else (None, {})
    current_hashes = {}
    missing = []
    for book_id in spec["books"]:
        row = db.execute("SELECT contentHash FROM book WHERE id=?", (book_id,)).fetchone()
        if row is None:
            missing.append(book_id)
        else:
            current_hashes[book_id] = row[0]
    if missing:
        known = set(previous_books) | set(old_recipe.get("books", []))
        if not set(missing).issubset(known):
            raise ValueError(f"Missing source book(s) for edition {edition_id}: {sorted(set(missing) - known)}")
        if directory_artifact is not None:
            raise ValueError(f"Artifact directory provides edition {edition_id}, whose source books are missing")
        state = digest(canonical({"missing": missing, "recipe": recipe}))
        store_edition(db, edition_id, title, recipe, state, None)
        return {"editionId": edition_id, "inputHash": state, "needsBuild": True, "missingBooks": missing}

    state, _ = input_state(db, spec, cache, inputs)
    stored_hashes = dict(db.execute(
        "SELECT bookId,contentHash FROM fixed_page_dependency WHERE editionId=?", (edition_id,)))
    page_count = db.execute("SELECT COUNT(*) FROM fixed_page_page WHERE editionId=?", (edition_id,)).fetchone()[0]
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
    path = directory_artifact
    if path is None and spec.get("artifact"):
        path = (base / spec["artifact"]).resolve()
        if not path.is_relative_to(base.resolve()):
            raise ValueError("Artifact leaves registry directory")
    if path is not None:
        # A changed empty-page declaration requires the pages to be verified again.
        can_reuse = (ready and isinstance(receipt, dict)
                     and receipt.get("emptyPages", []) == empty_receipt)
        artifact, artifact_hash = read_artifact(path, receipt.get("sha256") if can_reuse else None)
        if artifact is not None:
            if artifact.get("editionId") != edition_id:
                raise ValueError("Mismatched edition artifact")
            if artifact.get("inputHash") != state:
                if path == directory_artifact:
                    raise ValueError(f"Artifact directory copy of edition {edition_id} does not match its input state")
                artifact = None
            elif not isinstance(artifact.get("pages"), list) or not artifact["pages"]:
                raise ValueError("Empty or malformed edition artifact")
            else:
                receipt = {"sha256": artifact_hash, "pageCount": len(artifact["pages"])}
                if empty_receipt:
                    receipt["emptyPages"] = empty_receipt
    if receipt:
        recipe["reviewedArtifact"] = receipt
    store_edition(db, edition_id, title, recipe, state, state if artifact is not None else built)
    if artifact is not None:
        import_pages(db, edition_id, artifact["pages"], current_hashes, inputs, empty_pages)
        ready = True
    return {"editionId": edition_id, "inputHash": state, "needsBuild": not ready, "previousInputHash": previous[0] if previous else None}


def sync_locked(db, registry, base, previous_registry, artifact_dir=None):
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
    previous = registry_editions(previous_registry) if previous_registry is not None else {}
    cache, report = {}, []
    inputs = SourceInputs(db) if specs else None
    for edition_id, spec in specs.items():
        report.append(sync_edition(db, spec, base, previous.get(edition_id, {}).get("books", []), cache, inputs,
                                   artifact_dir))
    old_ids = {row[0] for row in db.execute("SELECT id FROM fixed_page_edition")}
    db.executemany("DELETE FROM fixed_page_edition WHERE id=?", ((x,) for x in old_ids - specs.keys()))
    return report


def sync(db, registry, base, previous_registry=None, artifact_dir=None):
    """Read the source snapshot, validate the asset and publish it in a single transaction."""
    if artifact_dir is not None and not Path(artifact_dir).is_dir():
        raise ValueError(f"Artifact directory {artifact_dir} does not exist")
    artifact_dir = Path(artifact_dir) if artifact_dir is not None else None
    db.execute("PRAGMA foreign_keys=ON")
    if not db.execute("PRAGMA foreign_keys").fetchone()[0]:
        raise ValueError("Fixed-page import requires foreign keys")
    if not db.in_transaction:
        with db:
            db.execute("BEGIN IMMEDIATE")
            return sync_locked(db, registry, base, previous_registry, artifact_dir)
    # Embedded callers own their outer transaction. A later failure must undo only this import.
    db.execute("SAVEPOINT import_fixed_pages")
    try:
        report = sync_locked(db, registry, base, previous_registry, artifact_dir)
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
                        help="Registry from the previous published release, to identify retired source books")
    parser.add_argument("--artifact-dir", type=Path,
                        help="Pinned artifact directory holding <edition id>.json; takes precedence over the registry")
    parser.add_argument("--report", required=True, type=Path)
    args = parser.parse_args()
    db = sqlite3.connect(args.db.resolve().as_uri() + "?mode=rw", uri=True)
    try:
        report = sync(db, args.registry, args.registry.parent, args.previous_registry, args.artifact_dir)
    finally:
        db.close()
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
