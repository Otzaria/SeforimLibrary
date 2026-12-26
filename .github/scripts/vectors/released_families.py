"""Select the reviewed producers required by the application behind a released index.

The index's `indexFormat` also names the search engine of that application, and with it the
way the vectors are built and the layout they are published in (OTZARIA_INDEX_ENGINE).
"""
import argparse
import json
import shlex
from pathlib import Path

# An index from before the field was recorded is the old engine's.
ENGINES = {None: "old", "otzaria-search-index": "old", "otzaria_search": "new"}


def engine_of(provenance):
    index_format = provenance.get("indexFormat")
    if index_format not in ENGINES:
        raise ValueError(f"the index is of an unknown format: {index_format!r}")
    return ENGINES[index_format]


def select(provenance, configurations, keyed_prefixes="", dry_run_index=False):
    if provenance.get("channel") not in (("dry-run",) if dry_run_index else (None, "released")):
        raise ValueError(f"vectors require {'an index dry run' if dry_run_index else 'the released index'}")
    new = engine_of(provenance) == "new"
    configured = {entry.split(":")[0].rsplit("/", 1)[-1]: entry
                  for entry in configurations.split()}
    required = provenance.get("requiredSemanticModels")
    if required is None and not new:
        required = [name for name in configured if name.startswith("meivin-qa491")]
    if not required or len(required) != len(set(required)):
        raise ValueError("the released application declares no unique required families")
    missing = set(required) - configured.keys()
    if missing:
        raise ValueError(f"no reviewed producer for released families: {', '.join(sorted(missing))}")
    producers = {name: configured[name].split(":")[1] for name in required}
    if new:
        # That application installs the keyed layout alone
        keyed = dict(entry.split("=") for entry in keyed_prefixes.split())
        missing = set(required) - keyed.keys()
        if missing:
            raise ValueError(f"no KEYED_RELEASE_PREFIXES entry for released families: {', '.join(sorted(missing))}")
        producers = {name: keyed[name] for name in required}
    for name in required:
        prefix = provenance.get("semanticModels", {}).get(name, {}).get("releasePrefix")
        if (prefix or new) and producers[name] + "-" != prefix:
            raise ValueError(f"{name}: the producer's release prefix differs from the application")
    return " ".join(configured[name] for name in required)


def main():
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("provenance", type=Path)
    p.add_argument("configurations", nargs="?")
    p.add_argument("--keyed-prefixes", default="", help="KEYED_RELEASE_PREFIXES")
    p.add_argument("--dry-run-index", action="store_true", help="the provenance of an index dry run, and of nothing else")
    p.add_argument("--engine", action="store_true", help="print only the engine of the index, old or new")
    a = p.parse_args()
    provenance = json.loads(a.provenance.read_text())
    if a.engine:
        print(engine_of(provenance))
        return
    families = select(provenance, a.configurations, a.keyed_prefixes, a.dry_run_index)
    print("OTZARIA_RELEASED_FAMILY_CONFIGS=" + shlex.quote(families))
    if engine_of(provenance) == "new":
        print("OTZARIA_INDEX_ENGINE=new")


if __name__ == "__main__":
    main()
