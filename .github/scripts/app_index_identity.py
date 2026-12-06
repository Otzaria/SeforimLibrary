"""What an application tree, after its `flutter pub get`, makes of a search index, as JSON.

    app_index_identity.py <application-root>

Read inside the image the application was built in, where its pub cache is: the search
engine it resolved (.dart_tool/package_config.json, as the application's
tool/release/fetch_prebuilt_library_index.sh finds it) and that engine's own constants;
the application's version; and the semantic models it bundles (assets/semantic/*/model.json),
whose identity a vector release must carry for this application to install it.

    {"indexFormat", "indexSchemaVersion", "minReadableSchemaVersion", "lineTextVersion",
     "appVersion", "semanticModels": {<model dir>: {"familyId", "chunkingIdentity"}}}

chunkingIdentity is a string: it is a 64-bit integer, past what jq holds exactly.
"""

import json
import re
import sys
from pathlib import Path
from urllib.parse import unquote, urlparse

ENGINE = "otzaria_search_engine"
ENGINE_FILE = "rust/src/api/search_engine.rs"


def fail(message):
    print(f"::error::{message}", file=sys.stderr)
    sys.exit(1)


def engine_root(app):
    config_path = app / ".dart_tool" / "package_config.json"
    try:
        config = json.loads(config_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        fail(f"cannot read {config_path}: {error}")
    package = next((p for p in config.get("packages", []) if p.get("name") == ENGINE), None)
    if package is None:
        fail(f"{config_path} resolves no {ENGINE}")
    uri = package.get("rootUri", "")
    if uri.startswith("file:"):
        return Path(unquote(urlparse(uri).path))
    return (config_path.parent / unquote(uri)).resolve()


def engine_const(source, name):
    """The same parsing as the application's engine_index_schema.sh."""
    match = re.search(rf'^(?:pub(?:\([a-z]+\))? )?const {name}: [^=]+= "?([^";]+)"?;', source, re.M)
    return match.group(1) if match else None


def identity(app):
    app = Path(app)
    engine = engine_root(app) / ENGINE_FILE
    try:
        source = engine.read_text(encoding="utf-8")
    except OSError as error:
        fail(f"cannot read the search engine's {ENGINE_FILE}: {error}")
    index_format = engine_const(source, "INDEX_FORMAT")
    schema = engine_const(source, "INDEX_SCHEMA_VERSION")
    if not index_format or not (schema or "").isdigit():
        fail(f"cannot read INDEX_FORMAT / INDEX_SCHEMA_VERSION from {engine}")
    optional = {}
    for key, name in (("minReadableSchemaVersion", "MIN_READABLE_SCHEMA_VERSION"),
                      ("lineTextVersion", "LINE_TEXT_VERSION")):
        value = engine_const(source, name)
        optional[key] = int(value) if (value or "").isdigit() else None

    version = re.search(r"^version:\s*['\"]?([^'\"\s#]+)", (app / "pubspec.yaml").read_text(encoding="utf-8"), re.M)
    if not version:
        fail("pubspec.yaml states no version")

    models = {}
    for model in sorted((app / "assets" / "semantic").glob("*/model.json")):
        data = json.loads(model.read_text(encoding="utf-8"))
        if "family_id" not in data or "chunking_identity" not in data:
            fail(f"{model.relative_to(app)} has no family_id or chunking_identity")
        models[model.parent.name] = {"familyId": str(data["family_id"]),
                                     "chunkingIdentity": str(data["chunking_identity"])}
    required = [name for name in ("meivin-qa491-onnx", "meivin-qa491-windows-onnx") if name in models]
    catalog_path = app / "assets" / "semantic" / "catalog.json"
    if catalog_path.exists():
        catalog = json.loads(catalog_path.read_text(encoding="utf-8"))
        for profile in catalog["profiles"]:
            data = json.loads(profile["identityJson"])
            name = profile["id"]
            models[name] = {"familyId": str(data["family_id"]),
                            "chunkingIdentity": str(data["chunking_identity"]),
                            "releasePrefix": profile["vectorReleasePrefix"]}
            required.append(name)
    return {"indexFormat": index_format, "indexSchemaVersion": int(schema), **optional,
            "appVersion": version.group(1), "semanticModels": models,
            "requiredSemanticModels": required}


def main():
    if len(sys.argv) != 2:
        fail("usage: app_index_identity.py <application-root>")
    json.dump(identity(sys.argv[1]), sys.stdout, indent=2, sort_keys=True)
    print()


if __name__ == "__main__":
    main()
