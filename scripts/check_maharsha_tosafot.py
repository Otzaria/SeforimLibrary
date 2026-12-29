"""Audit the reviewed Maharsha–Tosafot corrections against an extracted SefariaExport.

    python3 scripts/check_maharsha_tosafot.py <export-root> --report review.tsv
    python3 scripts/check_maharsha_tosafot.py <export-root> --rebuild > candidate.tsv

The first four columns are editorial decisions. Rebuild only regenerates the two
opening guards from those addresses. Review the diff before adopting any change.
The report places each stale text next to the proposed target for comparison.
"""

import argparse
import csv
import json
import re
from collections import Counter
from pathlib import Path

RESOURCE = (Path(__file__).resolve().parents[1] /
            "generator/sefariasqlite/src/jvmMain/resources/maharsha_tosafot.tsv")
COMMENT = "Chidushei Halachot on "
BASE = "Tosafot on "


def source_pairs(root):
    """Read only explicit commentary rows, independent of CSV order and file number."""
    needle = COMMENT.encode()
    for path in (root / "links").glob("links[0-9]*.csv"):
        with path.open("rb") as stream:
            # Like the importer, SefariaExport uses one physical line per CSV record.
            fields = next(csv.reader([next(stream).decode("utf-8-sig")]))
            matches = (line.decode("utf-8") for line in stream if needle in line)
            for row in csv.DictReader(matches, fieldnames=fields):
                if row["Conection Type"].lower() != "commentary":
                    continue
                first, second = row["Citation 1"], row["Citation 2"]
                if second.startswith(COMMENT):
                    first, second = second, first
                if first.startswith(COMMENT) and second.startswith(BASE):
                    yield first, second


def texts(root, directory, prefix, tractates):
    result = {}
    for tractate in tractates:
        title = prefix + tractate
        paths = list((root / "json/Talmud/Bavli" / directory).glob(f"*/{title}/merged.json"))
        if len(paths) != 1:
            raise ValueError(f"Expected one merged text for {title}, got {paths}")
        text = json.loads(paths[0].read_text(encoding="utf-8"))["text"]
        for index, amud in enumerate(text):
            daf = f"{index // 2 + 1}{'ab'[index % 2]}"
            for n, part in enumerate(amud, 1):
                ref = f"{title} {daf}:{n}"
                if prefix == COMMENT:
                    result[ref] = part
                else:
                    for k, segment in enumerate(part, 1):
                        result[f"{ref}:{k}"] = segment
    return result


def opening(text, length):
    # Match SefariaMaharshaTosafotCorrections and the importer's styled dibbur.
    return " ".join(re.sub(r"<[^>]+>|[.–-]", " ", text).split()[:length])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("export", type=Path)
    parser.add_argument("--report", type=Path, help="write a side-by-side TSV for review")
    parser.add_argument("--rebuild", action="store_true", help="emit regenerated guards to stdout")
    args = parser.parse_args()
    lines = RESOURCE.read_text(encoding="utf-8").splitlines()
    tractates = {line.split("\t")[0] for line in lines if line and not line.startswith("#")}
    comments = texts(args.export, "Acharonim on Talmud/Chidushei Halachot", COMMENT, tractates)
    bases = texts(args.export, "Rishonim on Talmud/Tosafot", BASE, tractates)
    pairs = set(source_pairs(args.export))
    seen = set()
    report = []
    counts = Counter()
    for line in lines:
        if not line or line.startswith("#"):
            if args.rebuild:
                print(line)
            continue
        tractate, address, old, new, *_ = line.split("\t")
        comment = f"{COMMENT}{tractate} {address}"
        stale = f"{BASE}{tractate} {old}"
        target = f"{BASE}{tractate} {new}"
        if comment in seen or (comment, stale) not in pairs or stale == target:
            raise ValueError(f"Duplicate, obsolete or unchanged correction: {line}")
        seen.add(comment)
        source = comments[comment]
        replacement = bases[target] if new != "-" else None
        if not source or (new != "-" and not replacement):
            raise ValueError(f"Missing text: {line}")
        row = [tractate, address, old, new, opening(source, 6), opening(replacement, 5) if replacement else "-"]
        generated = "\t".join(row)
        if args.rebuild:
            print(generated)
        elif generated != line:
            raise ValueError(f"Changed opening: {line}\nCurrent text: {generated}")
        counts["redirected" if replacement else "retired"] += 1
        if args.report:
            report.append([*row[:4], source, bases.get(stale, ""), replacement or ""])
    if args.report:
        with args.report.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream, delimiter="\t")
            writer.writerow(["tractate", "comment", "stale", "new", "Maharsha", "old Tosafot", "new Tosafot"])
            writer.writerows(report)
    if not args.rebuild:
        print(f"Verified {len(seen)} pairs: {counts['redirected']} redirected, {counts['retired']} retired.")


if __name__ == "__main__":
    main()
