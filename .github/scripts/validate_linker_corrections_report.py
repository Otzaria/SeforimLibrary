#!/usr/bin/env python3
"""Verify that a completed importer accounted for exactly the pinned reviewed registry."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path


STATUSES = {
    "applied", "already_satisfied", "stale", "missing", "ambiguous",
    "conflict", "unresolved_target", "scope_conflict",
}
SUCCESS = {"applied", "already_satisfied"}
RESULT_KEYS = {
    "id", "status", "reason", "expected_target_ref", "replacement_target_ref",
    "report_url", "matched_line_index", "relocated",
}


def read_json(path: Path) -> dict:
    def object_pairs(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate JSON key: " + key)
            result[key] = value
        return result

    value = json.loads(path.read_bytes().decode("utf-8"), object_pairs_hook=object_pairs)
    if not isinstance(value, dict):
        raise ValueError("expected JSON object: " + str(path))
    return value


def validate(report_path: Path, registry_path: Path) -> dict:
    report = read_json(report_path)
    registry = read_json(registry_path)
    if (set(registry) != {"schema_version", "corrections"}
            or type(registry["schema_version"]) is not int or registry["schema_version"] != 1
            or not isinstance(registry["corrections"], list)):
        raise ValueError("unknown corrections registry schema")
    if set(report) != {"schema_version", "registry_sha256", "import_completed", "counts", "needs_review", "results"}:
        raise ValueError("unknown corrections report keys")
    if type(report["schema_version"]) is not int or report["schema_version"] != 1 or report["import_completed"] is not True:
        raise ValueError("corrections report must be schema 1 from a completed import")
    digest = hashlib.sha256(registry_path.read_bytes()).hexdigest()
    if report["registry_sha256"] != digest:
        raise ValueError("corrections report does not identify the pinned registry bytes")
    if any(not isinstance(rule, dict) or not isinstance(rule.get("id"), str) for rule in registry["corrections"]):
        raise ValueError("invalid registry rule")
    rules = {rule["id"]: rule for rule in registry["corrections"]}
    if len(rules) != len(registry["corrections"]):
        raise ValueError("duplicate registry IDs")
    results = report["results"]
    if not isinstance(results, list) or len(results) != len(rules):
        raise ValueError("every registry ID requires exactly one result")
    seen = set()
    counts = dict.fromkeys(STATUSES, 0)
    for result in results:
        if not isinstance(result, dict) or set(result) != RESULT_KEYS:
            raise ValueError("unknown correction result keys")
        if not isinstance(result["id"], str):
            raise ValueError("invalid result ID")
        rule = rules.get(result["id"])
        if rule is None or result["id"] in seen:
            raise ValueError("unexpected or duplicate result ID")
        seen.add(result["id"])
        if not isinstance(result["status"], str) or result["status"] not in STATUSES:
            raise ValueError("unknown correction result status")
        for key in ("expected_target_ref", "replacement_target_ref"):
            if result[key] != rule[key]:
                raise ValueError("result differs from reviewed target: " + key)
        if result["report_url"] != rule["provenance"]["report_url"]:
            raise ValueError("result differs from reviewed report URL")
        if not isinstance(result["reason"], str) or not result["reason"]:
            raise ValueError("result requires a reason")
        index = result["matched_line_index"]
        if index is not None and (type(index) is not int or index < 0):
            raise ValueError("invalid matched_line_index")
        if type(result["relocated"]) is not bool or result["relocated"] != (
            index is not None and index != rule["source"]["line_index"]
        ):
            raise ValueError("incorrect relocation verdict")
        if result["status"] in SUCCESS and index is None:
            raise ValueError("successful correction requires a matched source")
        counts[result["status"]] += 1
    if report["counts"] != counts or any(type(v) is not int for v in report["counts"].values()):
        raise ValueError("corrections report counts differ from its results")
    review = sum(value for key, value in counts.items() if key not in SUCCESS)
    if type(report["needs_review"]) is not int or report["needs_review"] != review:
        raise ValueError("incorrect needs_review count")
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path)
    parser.add_argument("registry", type=Path)
    args = parser.parse_args()
    report = validate(args.report, args.registry)
    print("Approved LINKER corrections: " + json.dumps(report["counts"], sort_keys=True))
    if report["needs_review"]:
        print("::warning::Approved LINKER corrections need review: " + str(report["needs_review"]))


if __name__ == "__main__":
    main()
