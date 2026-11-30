"""Typed data handoff from a prepared family to its asynchronous publisher.

This is JSON, never shell source. Only the named local variables below may be
restored; paths must stay in the locked run/state directories supplied by caller.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
import sys
from pipeline_state import atomic_json

FIELDS = "name prefix codec threshold FAMILY FW RELEASE_TAG anchor STEM MANIFEST_SHA ID8 DELTA DELTA_STEM DELTA_SHA PLAN_IDENTITY PV PREV PREV_TAG PREV_RELEASE CHAIN_FROM ROTATION_FITTED ROTATION ROTATION_KEPT ROTATION_KEY PASSAGE_PACKAGE_CHECKSUM CONTEXT LEDGER_BYTES".split()
ARRAYS = ("DATA", "DELTA_DATA", "CHAIN")


def digest(body):
    return hashlib.sha256(json.dumps(body, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def read(path, work, state, source_root=None):
    document = json.loads(path.read_text())
    body = document["body"]
    if document.get("sha256") != digest(body) or body.get("format") != "otzaria-prepared-family-v1":
        raise ValueError("invalid prepared-family receipt")
    if set(body["values"]) != set(FIELDS) or set(body["arrays"]) != set(ARRAYS):
        raise ValueError("unexpected publisher variables")
    if not all(isinstance(v, str) and "\0" not in v for v in body["values"].values()):
        raise ValueError("publisher values must be text")
    if not all(isinstance(v, list) and all(isinstance(x, str) and "\0" not in x for x in v) for v in body["arrays"].values()):
        raise ValueError("publisher arrays must be text lists")
    values = body["values"]
    if any(not values[key] for key in ("FW", "FAMILY", "CONTEXT", "name", "prefix", "RELEASE_TAG", "STEM")):
        raise ValueError("publisher requires explicit nonempty paths and release names")
    if re.fullmatch(r"[0-9a-f]{8}", values["ID8"]) is None:
        raise ValueError("invalid ledger identity prefix")
    for key in ("MANIFEST_SHA", "PLAN_IDENTITY", "PASSAGE_PACKAGE_CHECKSUM"):
        if re.fullmatch(r"[0-9a-f]{64}", values[key]) is None:
            raise ValueError("invalid publisher content digest")
    if not body["arrays"]["DATA"] or values["DELTA"] not in ("", "1"):
        raise ValueError("publisher needs base data and an explicit delta decision")
    if any(re.fullmatch(r"[a-z0-9][a-z0-9-]*", values[key]) is None for key in ("name", "prefix")):
        raise ValueError("invalid family name/prefix")
    if re.fullmatch(r"otzaria-vectors-" + values["ID8"] + r"-v[0-9]+-base", values["STEM"]) is None:
        raise ValueError("base filename differs from its identity")
    if values["DELTA"] and (not values["PREV"] or not values["PV"].isdigit()
                            or re.fullmatch(r"[0-9a-f]{64}", values["DELTA_SHA"]) is None
                            or not body["arrays"]["DELTA_DATA"]):
        raise ValueError("delta decision lacks its authenticated predecessor/files")
    roots = [work.resolve(), state.resolve()]
    paths = [body["values"][key] for key in ("FAMILY", "FW", "PREV", "PREV_RELEASE", "ROTATION_KEPT", "CONTEXT")]
    paths += [x for values in body["arrays"].values() for x in values]
    for value in paths:
        if value and not any(Path(value).resolve().is_relative_to(root) for root in roots):
            raise ValueError("prepared-family path escapes locked work/state")
    rotation = body["values"]["ROTATION"]
    rotation_roots = roots + ([source_root.resolve()] if source_root else [])
    if rotation and not any(Path(rotation).resolve().is_relative_to(root) for root in rotation_roots):
        raise ValueError("rotation escapes locked state/work and reviewed sources")
    return body


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("write", "check", "values", "array"))
    parser.add_argument("--file", required=True, type=Path)
    parser.add_argument("--work", type=Path)
    parser.add_argument("--state", type=Path)
    parser.add_argument("--source-root", type=Path)
    parser.add_argument("--value", action="append", default=[])
    parser.add_argument("--data", action="append", default=[])
    parser.add_argument("--delta-data", action="append", default=[])
    parser.add_argument("--chain", action="append", default=[])
    parser.add_argument("--name", choices=ARRAYS)
    args = parser.parse_args()
    if args.action == "write":
        values = dict(value.split("=", 1) for value in args.value)
        if set(values) != set(FIELDS):
            parser.error("prepared-family handoff must supply every known field")
        body = {"format": "otzaria-prepared-family-v1", "values": values,
                "arrays": {"DATA": args.data, "DELTA_DATA": args.delta_data, "CHAIN": args.chain}}
        atomic_json(args.file, {"body": body, "sha256": digest(body)})
    else:
        if not args.work or not args.state:
            parser.error("read requires locked work/state roots")
        body = read(args.file, args.work, args.state, args.source_root)
        if args.action == "values":
            for key in FIELDS:
                sys.stdout.buffer.write(key.encode() + b"\0" + body["values"][key].encode() + b"\0")
        elif args.action == "array":
            if not args.name:
                parser.error("array requires --name")
            for value in body["arrays"][args.name]:
                sys.stdout.buffer.write(value.encode() + b"\0")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, TypeError) as error:
        print(f"publisher context: {error}", file=sys.stderr)
        raise SystemExit(2)
