"""Extract the bounded, published v41 sample used by issue 6006 verification.

Run against the release DB after verifying its compressed SHA256. This keeps
the published catalog and the 84 links around Shita Mekubetzet 8b/9a, their
endpoints, ranges, anchors, notes and heading ancestors. It is not a full build.
"""
import argparse
import hashlib
import json
from pathlib import Path
import sqlite3
from compression import zstd

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--db", type=Path, required=True)
parser.add_argument("--output", type=Path, required=True)
args = parser.parse_args()
out = args.output.resolve()
out.mkdir(parents=True, exist_ok=True)
target_path = out / "before.db"
if target_path.exists():
    raise SystemExit("before.db already exists; do not overwrite verification evidence")
source = sqlite3.connect(f"file:{args.db.resolve()}?mode=ro&immutable=1", uri=True)
source.row_factory = sqlite3.Row
assert dict(source.execute("SELECT key,value FROM schema_meta")) == {
    "db_version": "41", "db_schema_version": "7"}
link_ids = [6123788,6500897,6501302,6501483,6591963,6591971,6594493,6604952,
    7266476,7278575,7437642,7598340,7693362,7707451,8061826,8237634,8239199,
    8970989,9396099,9455756,9456563,9456571,9565832,9565835,9565837,9591026,
    9591364,9601398,9601881,9601883,9602030,9602031,9602032,9602035,9602038,
    9602039,9602041,9602043,9602045,9602048,9602146,9602182,9602184,9602208,
    9602210,9602212,9602215,9602218,9602220,9602223,9602226,9602360,9602361,
    9602420,9602421,9602447,9602527,9602528,9602529,9602602,9602606,9602607,
    10126626,10126627,10126628,11010382,11010383,11010404,11010405,11059475,
    12241816,12733574,12738617,12858829,13058189,13114932,13186034,13186226,
    13186228,13186230,13743816,13743969,13750944,13751134]

def selected(table, column, values):
    values = sorted(set(values))
    if not values:
        return []
    return source.execute(f'SELECT * FROM "{table}" WHERE "{column}" IN '
                          f'({",".join("?" for _ in values)})', values).fetchall()

links = selected("link", "id", link_ids)
ranges = selected("link_range", "linkId", link_ids)
anchors = selected("link_anchor", "linkId", link_ids)
assert len(links) == 84 and len(anchors) == 21 and len(ranges) == 15
# Include index317: the real nearby-note search from one-based line323 visits
# one-based lines318..328. Empty padding must not hide any candidate in that window.
boundary = source.execute("SELECT * FROM line WHERE bookId=2818 AND lineIndex BETWEEN 317 AND 347").fetchall()
assert len(boundary) == 31
line_ids = {r["id"] for r in boundary}
line_ids.update(r[k] for r in links for k in ("sourceLineId", "targetLineId"))
line_ids.update(r["endLineId"] for r in ranges)
toc_ids = set()
while True:
    previous = (len(line_ids), len(toc_ids))
    lines = selected("line", "id", line_ids)
    line_toc = selected("line_toc", "lineId", line_ids)
    toc_ids.update(r["tocEntryId"] for r in lines if r["tocEntryId"] is not None)
    toc_ids.update(r["tocEntryId"] for r in line_toc)
    headings = selected("tocEntry", "id", toc_ids)
    toc_ids.update(r["parentId"] for r in headings if r["parentId"] is not None)
    line_ids.update(r["lineId"] for r in headings if r["lineId"] is not None)
    if previous == (len(line_ids), len(toc_ids)):
        break

target = sqlite3.connect(target_path)
counts = {}
def copy_rows(table, rows):
    ddl = source.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()[0]
    target.execute(ddl)
    if rows:
        target.executemany(f'INSERT INTO "{table}" VALUES ({",".join("?" for _ in rows[0])})',
                           [tuple(row) for row in rows])
    counts[table] = len(rows)

for table in ["schema_meta", "source", "category", "category_closure", "author", "topic",
              "book", "book_author", "book_topic", "book_base_text", "connection_type", "zstd_dict"]:
    copy_rows(table, source.execute(f'SELECT * FROM "{table}"').fetchall())
copy_rows("tocText", selected("tocText", "id", [r["textId"] for r in headings]))
copy_rows("tocEntry", headings)
copy_rows("line", lines)
copy_rows("line_toc", line_toc)
copy_rows("line_content", selected("line_content", "id", line_ids))
copy_rows("line_note", selected("line_note", "lineId", line_ids))
copy_rows("link", links)
copy_rows("link_anchor", anchors)
copy_rows("link_range", ranges)
assert not target.execute("PRAGMA foreign_key_check").fetchall()
target.commit()
target.close()

dictionary = zstd.ZstdDict(source.execute("SELECT dict FROM zstd_dict").fetchone()[0])
def content(line_id):
    value = source.execute("SELECT content FROM line_content WHERE id=?", (line_id,)).fetchone()[0]
    return zstd.decompress(value, zstd_dict=dictionary).decode() if isinstance(value, bytes) else value

old8b, old9a = content(7139393), content(7139394)
assert hashlib.sha256(old8b.encode()).hexdigest() == "0f4a550477bbcdd5c49e138518b4bc924f7c3de50dc39bf5fc521f3d7b517e72"
assert hashlib.sha256(old9a.encode()).hexdigest() == "586a79566b07b071ad35838da329e47ccb68b73fc1306ce93a37eb8fe845c266"
assert not any(r["sourceLineId"] == 7139393 or r["targetLineId"] == 7139393 for r in links)
assert sum(r["sourceLineId"] == 7139394 or r["targetLineId"] == 7139394 for r in links) == 17

# Text for nearby-note resolution: all 31 original physical lines, with their
# absolute indices, plus empty padding. No missing line is presented as source.
content_rows = [{"id": r["id"], "lineIndex": r["lineIndex"], "heRef": r["heRef"],
                 "content": content(r["id"])} for r in boundary]
(out / "before-content.json").write_text(json.dumps({"bookId": 2818,
    "title": "שיטה מקובצת על כתובות", "totalLines": 2947, "lines": content_rows}, ensure_ascii=False, indent=2)+"\n")
proof = {
    "release": "https://github.com/Otzaria/SeforimLibrary/releases/tag/v41",
    "compressedSha256": "f768b8f871d51b3f97eac3a0c508a4d4b11f8620c42a2d5dc30da839ecd954ec",
    "sourceBytes": args.db.stat().st_size,
    "fixtureSha256": hashlib.sha256(target_path.read_bytes()).hexdigest(),
    "schemaVersion": 7, "version": 41, "counts": counts,
    "changedLineIds": [7139393, 7139394], "changedLineIndices": [322, 324],
    "linkIds": link_ids, "linksTouching9a1": 17,
    "scope": "Full published catalog; bounded 84 actual links, all their endpoints/anchors/ranges and heading ancestors. Allocator IDs are reconstructed from this sample, not the complete release build_state.db. The update projection is not a complete library build.",
}
(out / "provenance.json").write_text(json.dumps(proof, ensure_ascii=False, indent=2)+"\n")
source.close()
print(json.dumps({"output": str(out), "bytes": target_path.stat().st_size, "counts": counts,
                  "fixtureSha256": proof["fixtureSha256"]}, ensure_ascii=False))
