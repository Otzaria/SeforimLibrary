"""Select the reviewed producers required by the application behind a released index."""
import argparse
import json
import shlex
from pathlib import Path


def select(provenance, configurations):
    if provenance.get("channel") not in (None, "released"):
        raise ValueError("vectors require the released index")
    configured = {entry.split(":")[0].rsplit("/", 1)[-1]: entry
                  for entry in configurations.split()}
    required = provenance.get("requiredSemanticModels")
    if required is None:
        required = [name for name in configured if name.startswith("meivin-qa491")]
    if not required or len(required) != len(set(required)):
        raise ValueError("the released application declares no unique required families")
    missing = set(required) - configured.keys()
    if missing:
        raise ValueError(f"no reviewed producer for released families: {', '.join(sorted(missing))}")
    for name in required:
        prefix = provenance.get("semanticModels", {}).get(name, {}).get("releasePrefix")
        if prefix and configured[name].split(":")[1] + "-" != prefix:
            raise ValueError(f"{name}: the producer's release prefix differs from the application")
    return " ".join(configured[name] for name in required)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("provenance", type=Path)
    p.add_argument("configurations")
    a = p.parse_args()
    families = select(json.loads(a.provenance.read_text()), a.configurations)
    print("OTZARIA_RELEASED_FAMILY_CONFIGS=" + shlex.quote(families))


if __name__ == "__main__":
    main()
