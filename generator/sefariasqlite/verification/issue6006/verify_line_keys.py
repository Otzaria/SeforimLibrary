"""Rule out duplicate-occurrence key changes in the one affected v41 book."""
import argparse
import hashlib
import json
from pathlib import Path
import sqlite3
from compression import zstd

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--db", type=Path, required=True)
parser.add_argument("--fixture", type=Path, required=True)
args = parser.parse_args()
before = json.loads((args.fixture / "before-content.json").read_text())
after = json.loads((args.fixture / "after-content.json").read_text())
digests = {}
for label, payload in (("before", before), ("after", after)):
    for row in payload["lines"]:
        if row["lineIndex"] in (322, 324):
            digests[f'{label}:{row["lineIndex"]}'] = hashlib.sha256(
                row["content"].encode()).hexdigest()
assert len(digests) == 4 and len(set(digests.values())) == 4
source = sqlite3.connect(f"file:{args.db.resolve()}?mode=ro&immutable=1", uri=True)
assert dict(source.execute("SELECT key,value FROM schema_meta")) == {
    "db_version": "41", "db_schema_version": "7"}
dictionary = zstd.ZstdDict(source.execute("SELECT dict FROM zstd_dict").fetchone()[0])
query = """SELECT l.id,l.lineIndex,c.content FROM line l
JOIN line_content c ON c.id=l.id WHERE l.bookId=? ORDER BY l.lineIndex"""
plan = [row[3] for row in source.execute("EXPLAIN QUERY PLAN " + query, (2818,))]
assert any("SEARCH l USING" in step for step in plan), plan
matches = {label: [] for label in digests}
count = 0
for line_id, index, value in source.execute(query, (2818,)):
    content = zstd.decompress(value, zstd_dict=dictionary) if isinstance(value, bytes) else value.encode()
    digest = hashlib.sha256(content).hexdigest()
    for label, expected in digests.items():
        if digest == expected:
            matches[label].append({"id": line_id, "lineIndex": index})
    count += 1
assert count == source.execute("SELECT totalLines FROM book WHERE id=2818").fetchone()[0] == 2947
assert matches["before:322"] == [{"id": 7139393, "lineIndex": 322}]
assert matches["before:324"] == [{"id": 7139394, "lineIndex": 324}]
assert not matches["after:322"] and not matches["after:324"]
source.close()
proof = {"status": "passed", "bookId": 2818, "scannedLines": count,
         "queryPlan": plan, "sha256": digests, "matches": matches}
(args.fixture / "line-key-occurrences.json").write_text(json.dumps(proof, indent=2) + "\n")
print(json.dumps({"status": "passed", "scannedLines": count, "matches": matches}))
