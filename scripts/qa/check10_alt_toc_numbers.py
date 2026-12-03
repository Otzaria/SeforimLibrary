#!/usr/bin/env python3
"""בדיקה 10: מספרי פרקים (alt_toc_entry_number) — בלי יתומים, רק בערכים עליונים של
מבני "Chapters", בלי מספר משותף לפרקים שונים באותו מבנה."""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import open_db, die

MAX_LISTED = 20


def main():
    ap = argparse.ArgumentParser(description="בדיקה 10: מספרי פרקים בתוכן החלופי")
    ap.add_argument("--db", required=True)
    args = ap.parse_args()
    conn = open_db(args.db)

    if not conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'alt_toc_entry_number'").fetchone():
        die("הטבלה alt_toc_entry_number חסרה")

    orphans = conn.execute(
        "SELECT altTocEntryId FROM alt_toc_entry_number "
        "WHERE altTocEntryId NOT IN (SELECT id FROM alt_toc_entry)").fetchall()
    if orphans:
        die(f"{len(orphans)} מספרים לערכים שאינם קיימים, למשל {[r[0] for r in orphans[:MAX_LISTED]]}")

    misplaced = conn.execute(
        "SELECT n.altTocEntryId FROM alt_toc_entry_number n "
        "JOIN alt_toc_entry e ON e.id = n.altTocEntryId "
        "JOIN alt_toc_structure s ON s.id = e.structureId "
        "WHERE e.parentId IS NOT NULL OR s.key <> 'Chapters'").fetchall()
    if misplaced:
        die(f"{len(misplaced)} מספרים בערך שאינו פרק עליון במבנה Chapters, "
            f"למשל {[r[0] for r in misplaced[:MAX_LISTED]]}")

    # Inherited chapters can leave a chapter and return to it in a later run.
    # Every run copies the base chapter's exact, interned tocText (textId), so
    # repeated entries with that identity and number are valid. Do not normalize
    # titles here: different stored chapter names must still expose a collision.
    dup = conn.execute(
        "SELECT e.structureId, n.number FROM alt_toc_entry_number n "
        "JOIN alt_toc_entry e ON e.id = n.altTocEntryId "
        "GROUP BY e.structureId, n.number HAVING COUNT(DISTINCT e.textId) > 1").fetchall()
    if dup:
        die(f"{len(dup)} מספרים משותפים לפרקים שונים באותו מבנה, "
            f"למשל {[tuple(row) for row in dup[:MAX_LISTED]]}")
    bad = conn.execute("SELECT COUNT(*) FROM alt_toc_entry_number WHERE number < 1").fetchone()[0]
    if bad:
        die(f"{bad} מספרי פרק קטנים מ-1")
    total = conn.execute("SELECT COUNT(*) FROM alt_toc_entry_number").fetchone()[0]
    if total == 0:
        die("אין מספרי פרקים כלל")

    print(f"PASS: {total} מספרי פרקים, בלי יתומים ומספרים משותפים לפרקים שונים")
    sys.exit(0)


if __name__ == "__main__":
    main()
