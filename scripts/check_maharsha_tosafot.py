"""Audit the reviewed Maharsha–Tosafot corrections against an extracted SefariaExport.

    python3 scripts/check_maharsha_tosafot.py <export-root> --report review.tsv
    python3 scripts/check_maharsha_tosafot.py <export-root> --rebuild > candidate.tsv
    python3 scripts/check_maharsha_tosafot.py <export-root> --candidates suspects.tsv

The table records exact pairs selected by text matching and manual review.
Rebuild only regenerates the two
opening guards from those addresses. Review the diff before adopting any change.
The report places each stale text next to the proposed target for comparison.
"""

import argparse
import csv
import json
import re
from collections import Counter
from pathlib import Path

from maharsha_tosafot_candidates import suspect_pairs

RESOURCE = (Path(__file__).resolve().parents[1] /
            "generator/sefariasqlite/src/jvmMain/resources/maharsha_tosafot.tsv")
COMMENT = "Chidushei Halachot on "
BASE = "Tosafot on "


def source_pairs(root):
    """Read commentary and untyped pairs, independent of CSV endpoint order."""
    needle = COMMENT.encode()
    for path in (root / "links").glob("links[0-9]*.csv"):
        with path.open("rb") as stream:
            # Like the importer, SefariaExport uses one physical line per CSV record.
            fields = next(csv.reader([next(stream).decode("utf-8-sig")]))
            matches = (line.decode("utf-8") for line in stream if needle in line)
            for row in csv.DictReader(matches, fieldnames=fields):
                kind = row["Conection Type"].strip().lower()
                if kind not in ("commentary", "", "none"):
                    continue
                first, second = row["Citation 1"], row["Citation 2"]
                if second.startswith(COMMENT):
                    first, second = second, first
                if first.startswith(COMMENT) and second.startswith(BASE) and (
                    first.rsplit(" ", 1)[0][len(COMMENT):] == second.rsplit(" ", 1)[0][len(BASE):]
                ):
                    yield first, second, "commentary" if kind == "commentary" else "blank"


def texts(root, directory, prefix, tractates, *, allow_missing=False):
    result = {}
    for tractate in tractates:
        title = prefix + tractate
        paths = list((root / "json/Talmud/Bavli" / directory).glob(f"*/{title}/merged.json"))
        if not paths and allow_missing:
            continue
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
    parser.add_argument("--candidates", type=Path, help="write suspected uncovered pairs for review")
    parser.add_argument("--warn-on-drift", action="store_true", help="report obsolete or changed rules and continue")
    args = parser.parse_args()
    if args.rebuild and args.warn_on_drift:
        parser.error("--rebuild requires an unchanged set of source pairs")
    lines = RESOURCE.read_text(encoding="utf-8").splitlines()
    tractates = {line.split("\t")[0] for line in lines if line and not line.startswith("#")}
    pairs = set(source_pairs(args.export))
    if not pairs:
        raise ValueError("No Maharsha–Tosafot pairs found in the export")
    if args.candidates:
        tractates.update(comment.rsplit(" ", 1)[0][len(COMMENT):] for comment, _, _ in pairs)
    comments = texts(
        args.export, "Acharonim on Talmud/Chidushei Halachot", COMMENT, tractates, allow_missing=args.warn_on_drift,
    )
    bases = texts(
        args.export, "Rishonim on Talmud/Tosafot", BASE, tractates, allow_missing=args.warn_on_drift,
    )
    seen = set()
    applied = {}
    report = []
    counts = Counter()
    def drift(message):
        if not args.warn_on_drift:
            raise ValueError(message)
        print(f"Warning: {message}")

    for line in lines:
        if not line or line.startswith("#"):
            if args.rebuild:
                print(line)
            continue
        tractate, address, old, new, comment_opening, base_opening, *qualifier = line.split("\t")
        kind = "blank" if qualifier == ["blank"] else "commentary"
        if qualifier and qualifier != ["blank"]:
            raise ValueError(f"Unknown source type: {line}")
        comment = f"{COMMENT}{tractate} {address}"
        stale = f"{BASE}{tractate} {old}"
        target = f"{BASE}{tractate} {new}"
        pair = comment, stale, kind
        if pair in seen or stale == target:
            raise ValueError(f"Duplicate or unchanged correction: {line}")
        seen.add(pair)
        if pair not in pairs:
            drift(f"Source pair absent: {comment} -> {stale} ({kind})")
            counts["drift"] += 1
            continue
        source = comments.get(comment, "")
        replacement = bases.get(target, "") if new != "-" else None
        if not source or (new != "-" and not replacement):
            drift(f"Missing text: {line}")
            counts["drift"] += 1
            continue
        row = [tractate, address, old, new, opening(source, 6), opening(replacement, 5) if replacement else "-", *qualifier]
        generated = "\t".join(row)
        if args.rebuild:
            print(generated)
        elif generated != line:
            drift(f"Changed opening: {line}\nCurrent text: {generated}")
            counts["drift"] += 1
            continue
        counts["redirected" if replacement else "retired"] += 1
        applied[pair] = target if replacement else None
        if args.report:
            report.append([*row[:4], kind, source, bases.get(stale, ""), replacement or ""])
    if args.report:
        with args.report.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream, delimiter="\t")
            writer.writerow(["tractate", "comment", "stale", "new", "CSV type", "Maharsha", "old Tosafot", "new Tosafot"])
            writer.writerows(report)
    if args.candidates:
        effective_pairs = set()
        for pair in pairs:
            comment, old, kind = pair
            effective = applied.get(pair, old)
            if effective is not None:
                effective_pairs.add((comment, effective, kind))
        candidates = list(suspect_pairs(effective_pairs, comments, bases))
        with args.candidates.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream, delimiter="\t")
            writer.writerow(["comment", "effective", "CSV type", "candidate", "quotation",
                             "Maharsha", "effective Tosafot", "candidate Tosafot"])
            for comment, effective, kind, candidate, quote in candidates:
                writer.writerow([comment, effective, kind, candidate, quote, comments[comment],
                                 bases.get(effective, ""), bases[candidate]])
                print(f"Candidate: {comment} -> {effective} ({kind}); {candidate}: {quote}")
        print(f"Candidate pairs for review after known corrections: {len(candidates)}")
    if not args.rebuild:
        print(f"Checked {len(seen)} rules: {counts['redirected']} redirected, "
              f"{counts['retired']} retired, {counts['drift']} drifted.")


if __name__ == "__main__":
    main()
