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

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = json.loads((ROOT / "fixed-page-schema.json").read_text(encoding="utf-8"))


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(value):
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def ensure_schema(db):
    for table in SCHEMA["tables"]:
        db.execute(table["ddl"])


def exists(db, name):
    return db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone() is not None


def decoder(db):
    dictionaries = [] if not exists(db, "zstd_dict") else list(db.execute("SELECT dict FROM zstd_dict"))
    def decode(value):
        if not isinstance(value, bytes):
            return value
        try:
            import zstandard
        except ImportError as error:
            raise RuntimeError("Compressed library inputs require zstandard") from error
        for row in dictionaries or [(None,)]:
            try:
                kwargs = {} if row[0] is None else {"dict_data": zstandard.ZstdCompressionDict(row[0])}
                return zstandard.ZstdDecompressor(**kwargs).decompress(value, max_output_size=16*1024*1024).decode("utf-8")
            except zstandard.ZstdError:
                continue
        raise ValueError("Unrecognised compressed source")
    return decode


def source_lines(db, book_id, first=None, last=None):
    decode = decoder(db)
    split = exists(db, "line_content")
    content = "c.content" if split else "l.content"
    join = "JOIN line_content c ON c.id=l.id" if split else ""
    where, args = "l.bookId=?", [book_id]
    if first is not None:
        where += " AND l.lineIndex BETWEEN ? AND ?"
        args += [first, last]
    return [[index, decode(text)] for index, text in db.execute(
        f"SELECT l.lineIndex,{content} FROM line l {join} WHERE {where} ORDER BY l.lineIndex", args)]


def fingerprint(db, book_id):
    book = db.execute("SELECT * FROM book WHERE id=?", (book_id,))
    columns = [c[0] for c in book.description]
    row = book.fetchone()
    if row is None:
        raise ValueError(f"Missing source book {book_id}")
    data = {"book": {c:v for c,v in zip(columns,row) if c != "contentHash"}, "lines": source_lines(db,book_id)}
    decode = decoder(db)
    for table, condition in [
        ("line", "bookId=?"),
        ("line_note", "lineId IN (SELECT id FROM line WHERE bookId=?)"),
        ("tocEntry", "bookId=?"), ("line_ref", "bookId=?"), ("line_dh", "bookId=?"),
        ("book_base_text", "bookId=? OR baseBookId=?"),
        ("default_commentator", "bookId=? OR commentatorBookId=?"),
        ("link", "sourceBookId=? OR targetBookId=?"),
        ("alt_toc_structure", "bookId=?"),
    ]:
        if not exists(db,table):
            continue
        cols = [r[1] for r in db.execute(f'PRAGMA table_info("{table}")')]
        selected = sorted(c for c in cols if not (table=="line" and c=="content"))
        query = ','.join('"'+c+'"' for c in selected)
        rows = db.execute(f'SELECT {query} FROM "{table}" WHERE {condition} ORDER BY {query}', [book_id]*condition.count('?'))
        data[table] = sorted([[decode(v) if c in ("body","content") else v for c,v in zip(selected,r)] for r in rows],key=canonical)
    # Link geometry can change without either endpoint changing.
    for table in ("link_anchor", "link_range", "link_coverage", "link_suppressed_side"):
        if exists(db, table) and exists(db,"link"):
            rows = db.execute(f'SELECT * FROM "{table}" WHERE linkId IN (SELECT id FROM link WHERE sourceBookId=? OR targetBookId=?)', (book_id,book_id))
            data[table] = sorted([list(r) for r in rows], key=canonical)
    selectors = {
        "line_toc": "lineId IN (SELECT id FROM line WHERE bookId=?)",
        "alt_toc_entry": "structureId IN (SELECT id FROM alt_toc_structure WHERE bookId=?)",
        "line_alt_toc": "lineId IN (SELECT id FROM line WHERE bookId=?)",
        "alt_toc_entry_number": "altTocEntryId IN (SELECT id FROM alt_toc_entry WHERE structureId IN (SELECT id FROM alt_toc_structure WHERE bookId=?))",
    }
    for table,where in selectors.items():
        if exists(db,table):
            data[table] = sorted([list(r) for r in db.execute(f'SELECT * FROM "{table}" WHERE {where}',(book_id,))],key=canonical)
    if exists(db,"tocText"):
        text_ids = set()
        for table in ("tocEntry","alt_toc_entry"):
            if exists(db,table):
                columns = [r[1] for r in db.execute(f'PRAGMA table_info("{table}")')]
                if "textId" in columns:
                    where = "bookId=?" if table=="tocEntry" else selectors[table]
                    text_ids.update(r[0] for r in db.execute(f'SELECT textId FROM "{table}" WHERE {where}',(book_id,)))
        data["tocText"] = [list(r) for text_id in sorted(text_ids) for r in db.execute("SELECT * FROM tocText WHERE id=?",(text_id,))]
    return digest(canonical(data))


def input_state(db, spec, cache):
    ids = spec["books"]
    if not ids or len(set(ids)) != len(ids) or any(type(v) is not int or v<=0 for v in ids):
        raise ValueError("Each recipe needs distinct official source book IDs")
    recipe = spec["recipe"]
    if not isinstance(recipe,dict) or not all(recipe.get(k) for k in ("generator", "rules", "renderer", "fonts")):
        raise ValueError("Recipe must pin generator, rules, renderer and fonts")
    inputs = []
    for book_id in ids:
        if book_id not in cache:
            cache[book_id] = fingerprint(db,book_id)
        inputs.append([book_id,cache[book_id]])
    return digest(canonical({"contract":1,"recipe":recipe,"inputs":inputs})), canonical({"recipe":recipe,"books":ids})


def verify_page(db, record, source_ids, verified_sources=None):
    payload = record["payload"]
    if type(payload.get("v")) is not int or payload["v"] != 1 or any(not isinstance(payload.get(k),str) or not payload[k] for k in ("tract","page")):
        raise ValueError("Unsupported page identity or format")
    if not all(type(payload.get(k)) in (int,float) and 0<payload[k]<100000 for k in ("w","h")):
        raise ValueError("Invalid page dimensions")
    def number(value):
        return type(value) in (int,float) and math.isfinite(value)
    if not all(number(payload.get(k)) and payload[k]>0 for k in ("boldEm","leadEm")):
        raise ValueError("Invalid page typography")
    if not isinstance(payload.get("els"),list) or not payload["els"]:
        raise ValueError("Empty or malformed page")
    expected = {}
    for i, element in enumerate(payload["els"]):
        if not isinstance(element.get("c"),list) or any(not isinstance(c,str) for c in element["c"]):
            raise ValueError("Invalid element classes")
        for field in ("r","l","t","w","h","fs","dw","bw","df","ink"):
            if field in element and element[field] is not None and not number(element[field]):
                raise ValueError("Invalid element geometry")
        if any(field in element and element[field] is not None and not isinstance(element[field],str) for field in ("ta","si","jc","short","dk")):
            raise ValueError("Invalid element text metadata")
        if any(field in element and element[field] is not None and type(element[field]) is not int for field in ("db","so")):
            raise ValueError("Invalid element integer metadata")
        if not isinstance(element.get("runs"),list): raise ValueError("Invalid element runs")
        for j, run in enumerate(element.get("runs",[])):
            if not isinstance(run,list) or len(run) not in (2,3) or not isinstance(run[0],str) or not isinstance(run[1],list) or any(not isinstance(f,str) for f in run[1]):
                raise ValueError("Invalid text run")
            if run[0]: expected[(i,j)] = digest(run[0])
    seen = set()
    for run in record["coverage"]:
        if any(type(run.get(k)) is not int or run[k] < 0 for k in ("element", "run")):
            raise ValueError("Invalid coverage run identity")
        key = (run["element"],run["run"])
        if key in seen or expected.get(key)!=run["textSha256"]:
            raise ValueError("Duplicate or changed covered run")
        seen.add(key)
        source = run.get("source")
        if (source is None) == (run.get("reviewedUnrestricted") is not True):
            raise ValueError("Every run requires exactly one reviewed source classification")
        if source:
            source_key = canonical(source)
            if verified_sources is not None and source_key in verified_sources:
                continue
            book_id = source["bookId"]
            if type(book_id) is not int or book_id not in source_ids:
                raise ValueError("Undeclared source dependency")
            title = db.execute("SELECT title FROM book WHERE id=?",(book_id,)).fetchone()
            if title is None or title[0]!=source["title"]:
                raise ValueError("Source identity changed")
            first,last = source["firstLine"],source["lastLine"]
            if type(first) is not int or type(last) is not int or first<0 or last<first:
                raise ValueError("Invalid source range")
            lines = source_lines(db,book_id,first,last)
            # Source hashes share the reader's ordered, compact JSON encoding.
            text = json.dumps(lines,ensure_ascii=False,separators=(",",":"))
            if len(lines)!=last-first+1 or digest(text)!=source["contentSha256"]:
                raise ValueError("Source content changed")
            if verified_sources is not None:
                verified_sources.add(source_key)
    if seen != expected.keys():
        raise ValueError("Incomplete source coverage")
    return canonical(payload)


def sync(db, registry, base):
    ensure_schema(db)
    specs = registry["editions"]
    ids = [s["id"] for s in specs]
    if len(ids)!=len(set(ids)) or any(not isinstance(v,str) or not v for v in ids):
        raise ValueError("Duplicate or empty edition identity")
    cache, report = {}, []
    for spec in specs:
        edition_id = spec["id"]
        missing = [b for b in spec["books"] if db.execute("SELECT 1 FROM book WHERE id=?",(b,)).fetchone() is None]
        if missing and db.execute("SELECT 1 FROM fixed_page_edition WHERE id=?",(edition_id,)).fetchone():
            state = digest(canonical({"missing":missing,"spec":spec}))
            db.execute("UPDATE fixed_page_edition SET inputHash=?,builtInputHash=NULL WHERE id=?",(state,edition_id))
            report.append({"editionId":edition_id,"inputHash":state,"needsBuild":True,"missingBooks":missing})
            continue
        state, recipe = input_state(db,spec,cache)
        previous = db.execute("SELECT builtInputHash FROM fixed_page_edition WHERE id=?",(edition_id,)).fetchone()
        db.execute("INSERT INTO fixed_page_edition VALUES (?,?,1,?,?,NULL) ON CONFLICT(id) DO UPDATE SET title=excluded.title,recipeJson=excluded.recipeJson,inputHash=excluded.inputHash",
                   (edition_id,spec["title"],recipe,state))
        artifact_path = spec.get("artifact")
        if artifact_path:
            path = (base/artifact_path).resolve()
            if not path.is_relative_to(base.resolve()): raise ValueError("Artifact leaves registry directory")
            artifact = json.loads(path.read_text(encoding="utf-8"))
            if artifact.get("inputHash") == state and all(not cache[b].startswith("missing:") for b in spec["books"]):
                if artifact.get("editionId")!=edition_id or not artifact.get("pages"):
                    raise ValueError("Empty or mismatched edition artifact")
                verified_sources = set()
                pages = [(r,verify_page(db,r,set(spec["books"]),verified_sources)) for r in artifact["pages"]]
                db.execute("DELETE FROM fixed_page_page WHERE editionId=?",(edition_id,))
                orders = {}
                for record,payload in pages:
                    p = record["payload"]; volume = p["tract"]
                    ordinal = orders.get(volume,0); orders[volume]=ordinal+1
                    db.execute("INSERT INTO fixed_page_page VALUES (?,?,?,?,?,?,?)",
                               (edition_id,volume,p["page"],ordinal,payload,digest(payload),canonical(record["coverage"])))
                db.execute("DELETE FROM fixed_page_dependency WHERE editionId=?",(edition_id,))
                for book_id in spec["books"]:
                    content_hash = db.execute("SELECT contentHash FROM book WHERE id=?",(book_id,)).fetchone()[0]
                    if not content_hash: raise ValueError("Source contentHash must be populated before importing pages")
                    db.execute("INSERT INTO fixed_page_dependency VALUES (?,?,?)",(edition_id,book_id,str(content_hash)))
                db.execute("UPDATE fixed_page_edition SET builtInputHash=? WHERE id=?",(state,edition_id))
        ready = db.execute("SELECT builtInputHash=inputHash AND EXISTS(SELECT 1 FROM fixed_page_page p WHERE p.editionId=e.id) FROM fixed_page_edition e WHERE id=?",(edition_id,)).fetchone()[0]
        report.append({"editionId":edition_id,"inputHash":state,"needsBuild":not bool(ready),"previousInputHash":previous[0] if previous else None})
    for (edition_id,) in db.execute("SELECT id FROM fixed_page_edition").fetchall():
        if edition_id not in ids:
            db.execute("DELETE FROM fixed_page_edition WHERE id=?",(edition_id,))
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db",required=True)
    parser.add_argument("--registry",default=str(ROOT/"fixed-pages/editions.json"))
    parser.add_argument("--report",required=True)
    args = parser.parse_args()
    registry = Path(args.registry)
    db = sqlite3.connect(args.db)
    try:
        db.execute("PRAGMA foreign_keys=ON")
        with db:
            report = sync(db,json.loads(registry.read_text(encoding="utf-8")),registry.parent)
        Path(args.report).write_text(json.dumps(report,ensure_ascii=False,indent=2)+"\n",encoding="utf-8")
    finally:
        db.close()


if __name__ == "__main__":
    main()
