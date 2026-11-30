"""Recoverable .next/.prev ledger swaps after a verified base publication.

The caller holds STATE/.lock. A fully prepared next generation is content sealed
before either rename. A crash at either rename is resolved by the same command.
"""
from __future__ import annotations
import argparse
import json
import os
from pathlib import Path
import shutil
import sys
from pipeline_state import atomic_json, fingerprint, sha256

RECEIPT = "transaction.json"


def content(directory):
    return {p.name: fingerprint(p) for p in sorted(directory.iterdir()) if p.name != RECEIPT}


def seal(directory, publication):
    published = json.loads(publication.read_text())
    ledger = json.loads((directory / "published.json").read_text())
    if published.get("published") is not True or published.get("tag") != ledger.get("published"):
        raise ValueError("ledger cannot commit before its exact base is published")
    declared = published.get("assets", {}).get(ledger.get("manifest"), {})
    if (not isinstance(ledger.get("manifest_sha256"), str)
            or declared.get("sha256") != ledger["manifest_sha256"]):
        raise ValueError("ledger manifest does not match the verified publication receipt")
    # Fsync ordinary data before committing the inventory. Cloned files still
    # need their destination metadata persisted before the parent rename.
    for path in directory.rglob("*"):
        if path.is_symlink():
            raise ValueError("ledger transaction cannot contain symlinks")
        if path.is_file():
            with path.open("rb") as stream:
                os.fsync(stream.fileno())
    # File fsync does not make nested directory entries durable. Persist children
    # before the sealed generation's root and the later parent rename.
    directories = sorted((p for p in directory.rglob("*") if p.is_dir()),
                         key=lambda p: len(p.parts), reverse=True)
    for path in [*directories, directory]:
        sync_parent(path)
    atomic_json(directory / RECEIPT, {"format": "otzaria-ledger-transaction-v1",
                "publication_sha256": sha256(publication), "tag": published["tag"],
                "files": content(directory)})


def valid(directory):
    try:
        receipt = json.loads((directory / RECEIPT).read_text())
        return (isinstance(receipt, dict)
                and receipt.get("format") == "otzaria-ledger-transaction-v1"
                and isinstance(receipt.get("files"), dict) and bool(receipt["files"])
                and isinstance(receipt.get("tag"), str) and bool(receipt["tag"])
                and isinstance(receipt.get("publication_sha256"), str)
                and len(receipt["publication_sha256"]) == 64
                and all(c in "0123456789abcdef" for c in receipt["publication_sha256"])
                and receipt["files"] == content(directory))
    except (OSError, ValueError, KeyError, TypeError):
        return False


def sync_parent(path):
    descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def commit(current):
    current = Path(current)
    next_path, previous = Path(str(current) + ".next"), Path(str(current) + ".prev")
    if next_path.exists():
        if not valid(next_path):
            if current.exists() and valid(current):
                return "incomplete_next_preserved"
            if not current.exists() and previous.exists() and valid(previous):
                os.replace(previous, current)
                sync_parent(current.parent)
                return "restored_previous"
            raise ValueError("uncommitted/damaged .next ledger preserved; no swap performed")
        if current.exists():
            if previous.exists():
                # A prior successful swap can leave its old generation behind.
                # Keep it until the new, independently checked .next exists.
                shutil.rmtree(previous)
            os.replace(current, previous)
            sync_parent(current.parent)
        os.replace(next_path, current)
        sync_parent(current.parent)
        if previous.exists():
            shutil.rmtree(previous)
            sync_parent(current.parent)
        return "committed"
    if not current.exists() and previous.exists():
        if not valid(previous):
            raise ValueError("only an unverified previous ledger remains; preserved for recovery")
        os.replace(previous, current)
        sync_parent(current.parent)
        return "restored_previous"
    return "unchanged"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    p = sub.add_parser("seal")
    p.add_argument("--next", type=Path, required=True)
    p.add_argument("--publication", type=Path, required=True)
    p = sub.add_parser("commit")
    p.add_argument("--ledger", type=Path, required=True)
    args = parser.parse_args()
    if args.action == "seal":
        seal(args.next, args.publication)
    else:
        print(commit(args.ledger))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError) as error:
        print(f"ledger transaction: {error}", file=sys.stderr)
        raise SystemExit(2)
