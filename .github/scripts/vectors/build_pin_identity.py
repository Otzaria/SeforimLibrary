"""Fingerprint build pins without independent G6 validation policy.

Only a simple, literal pin file is eligible. Unknown shell syntax falls back to
hashing every byte, so a future computed pin cannot accidentally evade build
invalidation. The full pin file always remains in the validation context.
"""
from __future__ import annotations

import hashlib
from pathlib import Path
import re
import sys

VALIDATION_KEYS = {"G6_FLOORS", "G6_QUERIES"}
ASSIGNMENT = re.compile(r"([A-Z][A-Z0-9_]*)=(.*)")
UNQUOTED = re.compile(r"[A-Za-z0-9_.,:/@+%=-]*")


def build_identity(content: bytes) -> str:
    """Return a conservative SHA-256 identity for generation-relevant pins."""
    try:
        text = content.decode("utf-8")
    except UnicodeDecodeError:
        return hashlib.sha256(content).hexdigest()
    normalized = []
    for line in text.splitlines(keepends=True):
        statement = line.rstrip("\r\n")
        if not statement.strip() or statement.lstrip().startswith("#"):
            normalized.append(line)
            continue
        match = ASSIGNMENT.fullmatch(statement)
        if match is None:
            return hashlib.sha256(content).hexdigest()
        key, value = match.groups()
        if value.startswith('"') and value.endswith('"'):
            literal = value[1:-1]
            # pins.env appends to FAMILY_MODEL_PROFILES. Self-reference is safe
            # for nonvalidation keys; no other expansion/computation is ignored.
            if key not in VALIDATION_KEYS:
                literal = re.sub(r"\$" + re.escape(key) + r"(?![A-Za-z0-9_])", "", literal)
            simple = not any(char in literal for char in ('"', "\\", "$", "`"))
        elif value.startswith("'") and value.endswith("'"):
            simple = "'" not in value[1:-1]
        else:
            simple = UNQUOTED.fullmatch(value) is not None
        if not simple:
            return hashlib.sha256(content).hexdigest()
        normalized.append(key + "=<validation-policy>\n" if key in VALIDATION_KEYS else line)
    return hashlib.sha256("".join(normalized).encode("utf-8")).hexdigest()


if __name__ == "__main__":
    print(build_identity(Path(sys.argv[1]).read_bytes()))
