"""Select the reviewed producers required by the application behind a released index.

The index's `indexFormat` names the search engine of that application. Vectors are built only for
otzaria_search, in the keyed layout it installs; an index of the engine before it is refused.
"""
import argparse
import json
import shlex
import sys
from pathlib import Path

INDEX_FORMAT = "otzaria_search"
# The formats of the engine before it: an index without the field is older than the field
OLD_ENGINE = (None, "otzaria-search-index")


def check_engine(provenance):
    index_format = provenance.get("indexFormat")
    if index_format in OLD_ENGINE:
        raise ValueError("the index is of an application with the old search engine, for which no vectors are "
                         f"built: they wait for the index of an application with {INDEX_FORMAT}")
    if index_format != INDEX_FORMAT:
        raise ValueError(f"the index is of an unknown format: {index_format!r}")


def select(provenance, configurations, dry_run_index=False):
    if provenance.get("channel") not in (("dry-run",) if dry_run_index else (None, "released")):
        raise ValueError(f"vectors require {'an index dry run' if dry_run_index else 'the released index'}")
    check_engine(provenance)
    configured = {entry.split(":")[0].rsplit("/", 1)[-1]: entry
                  for entry in configurations.split()}
    required = provenance.get("requiredSemanticModels")
    if not required or len(required) != len(set(required)):
        raise ValueError("the released application declares no unique required families")
    missing = set(required) - configured.keys()
    if missing:
        raise ValueError(f"no reviewed producer for released families: {', '.join(sorted(missing))}")
    for name in required:
        prefix = provenance.get("semanticModels", {}).get(name, {}).get("releasePrefix")
        if configured[name].split(":")[1] + "-" != prefix:
            raise ValueError(f"{name}: the producer's release prefix differs from the application")
    return " ".join(configured[name] for name in required)


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("provenance", type=Path)
    p.add_argument("configurations", nargs="?", help="FAMILY_CONFIGS; without it, only the engine is checked")
    p.add_argument("--dry-run-index", action="store_true", help="the provenance of an index dry run, and of nothing else")
    a = p.parse_args()
    provenance = json.loads(a.provenance.read_text())
    try:
        if a.configurations is None:
            check_engine(provenance)
            return 0
        families = select(provenance, a.configurations, a.dry_run_index)
    except ValueError as error:
        print(f"::error::{error}", file=sys.stderr)
        return 1
    print("OTZARIA_RELEASED_FAMILY_CONFIGS=" + shlex.quote(families))
    return 0


if __name__ == "__main__":
    sys.exit(main())
