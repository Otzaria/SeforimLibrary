"""Hold a family's vector identity to what the released application installs.

    released_app_identity.py --provenance P --identity-file I --family NAME [--required]

P is the release's stored index provenance (build-library-index.yml); I is the family's
identity as `export_semantic_plan --identity-only` or plan_identity.py prints it. The index build records, from
the application revision it built for, the semantic models that application bundles
(assets/semantic/<family>/model.json: family_id, chunking_identity) and its engine's
LINE_TEXT_VERSION. The application refuses a vector release whose identity differs, so these
vectors are built, or found already published, only when they match: an application release
that changes them makes this refuse until pins.env follows, and one that changes nothing passes.

Exit 0: they match, or the provenance predates the record (a warning: nothing to hold them to);
a warning too when it states no lineTextVersion, the one part then not compared.
Exit 1: the index is not the released application's, or the identity differs, or --required
and the application bundles no such family.
"""

import argparse
import json
import sys


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--provenance", required=True)
    p.add_argument("--identity-file", required=True)
    p.add_argument("--family", required=True)
    p.add_argument("--required", action="store_true",
                   help="the family is one the application must bundle (FAMILY_CONFIGS)")
    p.add_argument("--dry-run-index", action="store_true", help="the provenance of an index dry run, and of nothing else")
    a = p.parse_args(argv)
    with open(a.provenance, encoding="utf-8") as handle:
        provenance = json.load(handle)
    channel = provenance.get("channel")
    if channel not in (("dry-run",) if a.dry_run_index else (None, "released")):
        print(f"::error::the stored index is a {channel} index, not {'a dry run' if a.dry_run_index else 'the released application'}'s: "
              "no vectors are built from it")
        return 1
    otzaria = provenance.get("otzaria") or {}
    app = f"{otzaria.get('releaseTag') or otzaria.get('ref') or '?'} @ {str(otzaria.get('sha', '?'))[:12]}"
    models = provenance.get("semanticModels")
    if models is None:
        print(f"::warning::the index provenance records no semantic models (built before they were "
              f"recorded, for {app}): {a.family} is not held to the application's identity")
        return 0
    bundled = models.get(a.family)
    if bundled is None:
        message = f"the application the index was built for ({app}) bundles no {a.family} model"
        if a.required:
            print(f"::error::{message}: these vectors would be for nobody")
            return 1
        print(f"::warning::{message}; built on request")
        return 0
    with open(a.identity_file, encoding="utf-8") as handle:
        identity = json.load(handle).get("identity")
    identity = identity if isinstance(identity, dict) else {}
    model, text = (identity.get(k) if isinstance(identity.get(k), dict) else {} for k in ("model", "text"))
    differences = []
    if str(model.get("family_id")) != str(bundled.get("familyId")):
        differences.append(f"family_id {model.get('family_id')} against {bundled.get('familyId')}")
    if str(model.get("chunking_identity")) != str(bundled.get("chunkingIdentity")):
        differences.append(f"chunking_identity {model.get('chunking_identity')} against {bundled.get('chunkingIdentity')}")
    line_text = provenance.get("lineTextVersion")
    if line_text is None:   # the new engine's index states what the application wrote in otzaria_index_meta.json
        print(f"::warning::the index provenance states no lineTextVersion: {a.family}'s line_text_version "
              f"{text.get('line_text_version')} is not held to the released application's")
    elif text.get("line_text_version") != line_text:
        differences.append(f"line_text_version {text.get('line_text_version')} against {line_text}")
    if differences:
        print(f"::error::{a.family} would not install in the released application {app}: "
              f"{'; '.join(differences)} (these vectors, then that application). "
              "Bring pins.env to the application's models before building or skipping.")
        return 1
    print(f"{a.family}: the identity of the released application {app}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
