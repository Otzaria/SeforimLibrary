#!/usr/bin/env python3
"""Evaluate delta-only economics without changing the current client contract.

Release format v1 supports a base package and deltas requiring an installed
base. It has no reviewed delta-only bootstrap/catalog capability in this
pipeline. Every currently supported publication therefore retains its base.
Claimed client capabilities are recorded as evidence, never interpreted as
permission to emit an unimplemented release format.
"""
import argparse
import hashlib
import json
import math
from pathlib import Path

import vector_shard as vs


def evaluate(release, base_bytes, delta_bytes=0, upload_rate=None, measurement_reference=None, capabilities=None):
    if (not isinstance(release, dict) or release.get("format") != "otzaria-vectors-release"
            or type(release.get("formatVersion")) is not int or release["formatVersion"] != 1):
        raise ValueError("publication requires the currently supported release format v1")
    if release.get("kind") != "base":
        raise ValueError("a valid base release is required before publication; a delta cannot bootstrap a client")
    if any(type(n) is not int or n < 0 for n in (base_bytes, delta_bytes)):
        raise ValueError("artifact byte counts must be nonnegative integers")
    if (upload_rate is None) != (measurement_reference is None) or (upload_rate is not None and
            (type(upload_rate) not in (int, float) or not math.isfinite(upload_rate) or upload_rate <= 0
             or not isinstance(measurement_reference, str) or not measurement_reference.strip())):
        raise ValueError("cost estimate requires a positive measured upload rate and its reference")
    result = {"format": "otzaria-publication-policy", "version": 1,
              "keep_full_base": True, "delta_only_allowed": False, "release_format_version": 1,
              "decision": "retain-base-for-current-clients", "delta_only_status": "deferred-client-format-change",
              "reason": "current catalog/client contract has no reviewed delta-only bootstrap capability",
              "required_before_reconsideration": ["versioned catalog declares a reachable verified base and complete delta chain",
                    "supported client builds verify and install that topology from an empty installation",
                    "old supported clients retain an explicit full-base fallback",
                    "chain length and download/recovery cost thresholds are measured, and G8 passes for every topology"],
              "uploaded_artifact_bytes": base_bytes + delta_bytes,
              "hypothetical_delta_only_bytes": delta_bytes,
              "hypothetical_bytes_saved": base_bytes,
              "cost_scope": "uploaded bytes only; excludes assembly, compression, catalog, and client reconstruction costs"}
    if capabilities is not None:
        encoded = json.dumps(capabilities, sort_keys=True, separators=(",", ":")).encode()
        result["unadopted_capabilities_sha256"] = hashlib.sha256(encoded).hexdigest()
        result["capability_note"] = "unreviewed capability declarations do not change the supported release schema"
    if upload_rate is not None:
        result.update(upload_measurement_reference=measurement_reference, measured_upload_bytes_per_second=upload_rate,
                      estimated_current_upload_s=(base_bytes + delta_bytes) / upload_rate,
                      hypothetical_delta_only_upload_s=delta_bytes / upload_rate,
                      hypothetical_upload_s_saved=base_bytes / upload_rate)
    return result


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--release-manifest", type=Path, required=True)
    ap.add_argument("--base-bytes", type=int, required=True)
    ap.add_argument("--delta-bytes", type=int, default=0)
    ap.add_argument("--measured-upload-bytes-per-second", type=float)
    ap.add_argument("--upload-measurement-reference")
    ap.add_argument("--client-capabilities", type=Path)
    ap.add_argument("--output", type=Path)
    ap.add_argument("--request-delta-only", action="store_true",
                    help="returns exit 2 under the current schema; does not remove or alter any artifact")
    a = ap.parse_args(argv)
    result = evaluate(json.loads(a.release_manifest.read_text()), a.base_bytes, a.delta_bytes,
                      a.measured_upload_bytes_per_second, a.upload_measurement_reference,
                      json.loads(a.client_capabilities.read_text()) if a.client_capabilities else None)
    if a.output:
        if a.output.resolve() in {p.resolve() for p in (a.release_manifest, a.client_capabilities) if p is not None}:
            ap.error("policy receipt must not overwrite an input")
        a.output.parent.mkdir(parents=True, exist_ok=True)
        vs.write_json_atomic(a.output, result)
    print(json.dumps(result))
    return 2 if a.request_delta_only else 0


if __name__ == "__main__":
    raise SystemExit(main())
