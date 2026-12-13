"""Fail a release when a fixed-page edition that was ready in a previous release is no longer ready.

Readiness is the reader's own predicate, applied to every database. --previous-db
may be repeated (for example the latest release and the latest stable release);
an edition ready in any of them must be ready now, unless it is named in
--allow-regression. A ready edition whose requiredRenderer rose is only a warning:
older clients hide it, but newer ones still show it. Standard library only.
Exit status: 0 pass, 1 unapproved regression, 2 invalid input.
"""
import argparse
import json
from pathlib import Path
import re
import sqlite3
import sys

# Mirror of the reader's ready-edition predicate (integrated_page_database.dart), for a reader
# that knows fixed-page formats 1 and 2; a format 1 reader hides format 2 editions.
READY_EDITION = """
  e.formatVersion IN (1,2) AND e.builtInputHash=e.inputHash
  AND EXISTS(SELECT 1 FROM fixed_page_dependency d WHERE d.editionId=e.id)
  AND (SELECT COUNT(*) FROM fixed_page_dependency d WHERE d.editionId=e.id)
    = json_array_length(e.recipeJson,'$.books')
  AND NOT EXISTS(SELECT 1 FROM json_each(e.recipeJson,'$.books') j
    WHERE NOT EXISTS(SELECT 1 FROM fixed_page_dependency d
      WHERE d.editionId=e.id AND d.bookId=j.value))
  AND NOT EXISTS(SELECT 1 FROM fixed_page_dependency d LEFT JOIN book b ON b.id=d.bookId
    WHERE d.editionId=e.id AND (b.id IS NULL OR b.contentHash=0
      OR CAST(b.contentHash AS TEXT)<>d.contentHash))
"""
TABLES = ("fixed_page_edition", "fixed_page_dependency", "book")
REQUIRED_RENDERER = "json_extract(e.recipeJson,'$.reviewedArtifact.requiredRenderer')"
VERSION = re.compile(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)")


class GateError(Exception):
    """The gate cannot reach a verdict."""


def ready_editions(path):
    """IDs of the editions the reader would show; none for a database without fixed pages."""
    return set(ready_requirements(path))


def ready_requirements(path):
    """{edition ID: requiredRenderer or None} for the editions the reader would show."""
    if not Path(path).is_file():
        raise GateError(f"database {path} does not exist")
    try:
        db = sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True)
    except sqlite3.Error as error:
        raise GateError(f"cannot open {path}: {error}") from error
    try:
        present = {row[0] for row in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name IN (?,?,?)", TABLES)}
        if "fixed_page_edition" not in present:
            return {}
        if present != set(TABLES):
            raise GateError(f"{path} has fixed-page editions without {sorted(set(TABLES) - present)}")
        return dict(db.execute(f"SELECT e.id,{REQUIRED_RENDERER} FROM fixed_page_edition e WHERE {READY_EDITION}"))
    except sqlite3.Error as error:
        raise GateError(f"cannot read fixed-page editions from {path}: {error}") from error
    finally:
        db.close()


def parse_allowed(value):
    if not value:
        return set()
    allowed = [item.strip() for item in value.split(",")]
    if not all(allowed) or len(set(allowed)) != len(allowed):
        raise GateError("--allow-regression must be distinct, non-empty, comma-separated edition IDs")
    return set(allowed)


def version(value):
    match = VERSION.fullmatch(value) if isinstance(value, str) else None
    return tuple(map(int, match.groups())) if match else None


def renderer_raised(by_database, current):
    """Editions still ready whose requirement rose (or became unreadable) since a previous release."""
    raised = []
    for path, editions in by_database.items():
        for edition_id in sorted(editions.keys() & current.keys()):
            before, now = editions[edition_id], current[edition_id]
            if version(before) is not None and (version(now) is None or version(now) > version(before)):
                raised.append({"editionId": edition_id, "previous": before, "current": now, "database": path})
    return raised


def evaluate(previous_dbs, current_db, allowed):
    if isinstance(previous_dbs, (str, Path)):
        previous_dbs = [previous_dbs]
    by_database = {str(path): ready_requirements(path) for path in previous_dbs}
    previous = set().union(*by_database.values())
    current_requirements = ready_requirements(current_db)
    current = set(current_requirements)
    lost = previous - current
    return {
        "previousReadyByDatabase": {path: sorted(ready) for path, ready in by_database.items()},
        "previousReady": sorted(previous),
        "currentReady": sorted(current),
        "regressed": sorted(lost),
        "allowed": sorted(lost & allowed),
        "unapproved": sorted(lost - allowed),
        "unusedAllowances": sorted(allowed - lost),
        "rendererRaised": renderer_raised(by_database, current_requirements),
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--previous-db", required=True, type=Path, action="append",
                        help="Database of a previous release; repeat to compare against several")
    parser.add_argument("--db", required=True, type=Path, help="Database of this release")
    parser.add_argument("--allow-regression", default="",
                        help="Comma-separated edition IDs that may stop being ready in this release")
    parser.add_argument("--report", type=Path, help="Write the verdict as JSON")
    args = parser.parse_args(argv)
    try:
        result = evaluate(args.previous_db, args.db, parse_allowed(args.allow_regression))
    except GateError as error:
        print(f"::error::fixed-page readiness gate: {error}", file=sys.stderr)
        return 2
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"fixed-page readiness: {len(result['previousReady'])} ready before, "
          f"{len(result['currentReady'])} ready now, {len(result['regressed'])} no longer ready")
    for edition in result["allowed"]:
        print(f"::warning::fixed-page edition {edition} is no longer ready (allowed by --allow-regression)")
    for raised in result["rendererRaised"]:
        now = (f"needs renderer {raised['current']}" if version(raised["current"])
               else f"has no valid requiredRenderer ({raised['current']!r})")
        print(f"::warning::fixed-page edition {raised['editionId']} now {now} "
              f"(was {raised['previous']} in {raised['database']}); older clients will hide it")
    for edition in result["unusedAllowances"]:
        print(f"::notice::--allow-regression names {edition}, which did not regress")
    for edition in result["unapproved"]:
        print(f"::error::fixed-page edition {edition} was ready in the previous release and is not ready now",
              file=sys.stderr)
    return 1 if result["unapproved"] else 0


if __name__ == "__main__":
    sys.exit(main())
