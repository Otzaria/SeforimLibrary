"""The identity vectors are built under, from the model alone: no search engine and no index.

    plan_identity.py --model model.json --passage-quantization Q [--codec C]

Prints {"identity", "identityDigest"} as the engine's `IndexVersion` writes and hashes it
(crates/engine/src/semantic/versioning.rs). The driver compares it with the identity build-plan
writes in the plan and with the one `assemble` writes in the release: neither rests on this copy.
"""
import argparse
import hashlib
import json
import sys
from pathlib import Path

LINE_TEXT_VERSION = 4   # build-plan's, over the database's lines
KEY_VERSION = 1
MODEL_FIELDS = ("family_id", "tokenizer_checksum", "embedding_dim", "pooling", "max_tokens", "query_max_tokens",
                "embedding_text_version", "normalization_version", "chunking_identity", "query_packages")


def identity_of(model, codec):
    store = {"backend_id": "otzaria-oxv", "store_format_version": 3 if codec == "rot192-i8i4" else 2,
             "vector_precision": codec}
    if codec == "rot192-i8i4" and model["family_id"] == "otzaria/Daas-P256-v1":
        store["vector_normalization"] = "rot-head-source-norm-v1"
    return {"text": {"line_text_version": LINE_TEXT_VERSION, "key_version": KEY_VERSION},
            "model": model, "store": store}


def digest_of(identity):
    model = dict(identity["model"])
    if model.get("query_packages"):
        model["query_packages"] = ",".join(sorted(
            f"{package['checksum']} {package['quantization']}" for package in model["query_packages"]))
    rows = [("text", identity["text"], ("line_text_version", "key_version")), ("model", model, MODEL_FIELDS),
            ("store", identity["store"], ("backend_id", "store_format_version", "vector_precision", "vector_normalization"))]
    text = "".join(f"{group}.{field}={values[field]}\n" for group, values, fields in rows
                   for field in fields if values.get(field) is not None)
    return hashlib.sha256(b"otzaria-vector-identity-v1\n" + text.encode()).hexdigest()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--model", type=Path, required=True)
    parser.add_argument("--passage-quantization", required=True)
    parser.add_argument("--codec", default="i8-sym-vec")
    args = parser.parse_args(argv)
    model = json.loads(args.model.read_text())
    unknown = set(model) - set(MODEL_FIELDS)
    if unknown:
        raise ValueError(f"{args.model} has fields the identity does not hash: {', '.join(sorted(unknown))}")
    if args.passage_quantization not in [package["quantization"] for package in model["query_packages"]]:
        raise ValueError(f"{args.model} names no {args.passage_quantization} package")
    identity = identity_of(model, args.codec)
    print(json.dumps({"identity": identity, "identityDigest": digest_of(identity)}, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError) as error:
        print(f"::error::plan identity: {error}", file=sys.stderr)
        raise SystemExit(1)
