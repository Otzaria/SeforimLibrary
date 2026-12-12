"""The search index slots of a database release: which to build, skip or promote.

A database release v<N>-<timestamp> stores up to one index per slot:

  * the released slot, under the names every application release reads
    (otzaria-library-index.tar.zst, or its .part-NNN + .manifest.json;
    otzaria-library-index.provenance.json; otzaria-library-index.source-catalog.json),
    built for the application release users get (Otzaria/otzaria releases/latest);
  * one candidate slot per engine index schema N, the same names with `-s<N>` after
    `otzaria-library-index`, built for any other revision. A candidate never touches
    the released slot.

    library_index_slots.py decide  --repo R --tag T --db-sha X --channel released|candidate
                                   --target-sha S --released-shas "A B"
    library_index_slots.py promote --repo R --tag T --db-sha X --released-shas "A B"
                                   --slot s<N> --release-tag APP_TAG --run-id ID

`decide` prints GITHUB_OUTPUT lines: action=build|skip|promote, slot=legacy|s<N>|"" and why.
A slot counts only when its provenance names this release, this exact database and the
revision, and the archive it names is the one on the release: the whole asset's GitHub
digest, or the manifest's sha256 and every part's digest and size.

`promote` turns a verified candidate built for the released revision into the released slot
without rebuilding: the old released assets are deleted, the archive (or its parts) and the
source catalog are renamed in place, and the manifest and the provenance (channel released)
are uploaded again under the released names, provenance last. The result is verified again.

gh is `$GH` (default gh).
"""

import argparse
import datetime
import json
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path

STEM = "otzaria-library-index"
PROVENANCE = re.compile(rf"^{STEM}(?:-s([1-9][0-9]*))?\.provenance\.json$")
SHA = re.compile(r"^[0-9a-f]{64}$")
COMMIT = re.compile(r"^[0-9a-f]{40}$")


class Refused(Exception):
    pass


def names(slot):
    stem = STEM if slot == "legacy" else f"{STEM}-{slot}"
    archive = f"{stem}.tar.zst"
    return {"archive": archive, "manifest": f"{archive}.manifest.json",
            "provenance": f"{stem}.provenance.json", "catalog": f"{stem}.source-catalog.json"}


def slot_of(provenance_name):
    match = PROVENANCE.match(provenance_name)
    if not match:
        return None
    return "legacy" if match.group(1) is None else f"s{match.group(1)}"


def owned(slot, asset_name):
    """Whether a release asset belongs to <slot>."""
    n = names(slot)
    return (asset_name in (n["archive"], n["provenance"], n["catalog"])
            or asset_name.startswith(n["archive"] + "."))


class GitHub:
    def __init__(self, repo):
        self.repo = repo
        self.gh = os.environ.get("GH", "gh")

    def run(self, *args, binary=False):
        done = subprocess.run([self.gh, *args], capture_output=True, timeout=600)
        if done.returncode != 0:
            raise Refused(f"gh {' '.join(args[:3])} failed: {done.stderr.decode(errors='replace').strip()}")
        return done.stdout if binary else done.stdout.decode()

    def release(self, tag):
        return json.loads(self.run("api", f"repos/{self.repo}/releases/tags/{tag}"))

    def asset_json(self, asset):
        raw = self.run("api", "-H", "Accept: application/octet-stream",
                       f"repos/{self.repo}/releases/assets/{asset['id']}", binary=True)
        try:
            return json.loads(raw)
        except ValueError as error:
            raise Refused(f"{asset['name']} is not JSON: {error}") from None

    def delete(self, asset):
        self.run("api", "-X", "DELETE", f"repos/{self.repo}/releases/assets/{asset['id']}")

    def rename(self, asset, name):
        self.run("api", "-X", "PATCH", f"repos/{self.repo}/releases/assets/{asset['id']}", "-f", f"name={name}")

    def upload(self, tag, paths):
        self.run("release", "upload", tag, *map(str, paths), "--repo", self.repo, "--clobber")


def digest_of(asset):
    digest = str(asset.get("digest") or "")
    return digest[len("sha256:"):] if digest.startswith("sha256:") else ""


def verify(gh, tag, slot, assets, provenance, db_sha):
    """Why <slot> does not hold a stored index of this release and database, or None."""
    n = names(slot)
    if provenance.get("schemaVersion") != 1:
        return "its provenance is not schemaVersion 1"
    if provenance.get("libraryReleaseTag") != tag:
        return f"its provenance names release {provenance.get('libraryReleaseTag')}"
    if provenance.get("seforimDbZstSha256") != db_sha:
        return "it was built from another database"
    if provenance.get("indexArchive") != n["archive"]:
        return f"its provenance names archive {provenance.get('indexArchive')}, not {n['archive']}"
    archive_sha = str(provenance.get("indexArchiveSha256") or "")
    if not SHA.match(archive_sha):
        return "its provenance states no archive sha256"
    if n["archive"] in assets:
        if digest_of(assets[n["archive"]]) != archive_sha:
            return f"{n['archive']} on the release is not the archive its provenance names"
        return None
    if n["manifest"] not in assets:
        return f"the release holds neither {n['archive']} nor its manifest"
    manifest = gh.asset_json(assets[n["manifest"]])
    if manifest.get("archive") != n["archive"] or manifest.get("sha256") != archive_sha:
        return f"{n['manifest']} does not describe the archive its provenance names"
    parts = manifest.get("parts") or []
    if not parts:
        return f"{n['manifest']} lists no parts"
    for part in parts:
        name = str(part.get("name", ""))
        if not re.fullmatch(re.escape(n["archive"]) + r"\.part-[0-9]+", name):
            return f"{n['manifest']} names an unexpected part {name}"
        asset = assets.get(name)
        if asset is None:
            return f"part {name} is missing from the release"
        if digest_of(asset) != part.get("sha256") or asset.get("size") != part.get("size"):
            return f"part {name} on the release is not the one its manifest names"
    return None


def stored(gh, tag, release, db_sha):
    """{slot: (provenance, why-not-or-None)} for every slot whose provenance is on the release."""
    assets = {a["name"]: a for a in release.get("assets", [])}
    found = {}
    for name, asset in assets.items():
        slot = slot_of(name)
        if slot is None:
            continue
        provenance = gh.asset_json(asset)
        found[slot] = (provenance, verify(gh, tag, slot, assets, provenance, db_sha))
    return assets, found


def built_for(provenance, shas):
    return str((provenance.get("otzaria") or {}).get("sha", "")) in shas


def built_from_published_binary(provenance, app_release, app_manifest):
    from released_app_bundle import same_binary, selection
    app = provenance.get("otzaria")
    receipt = app.get("releasedApp") if isinstance(app, dict) else None
    if not isinstance(receipt, dict):
        return False
    runtime = receipt.get("runtimeApp")
    source = receipt.get("sourceExpectation")
    if (not isinstance(runtime, dict) or not isinstance(runtime.get("fullVersion"), str)
            or not runtime["fullVersion"] or runtime["fullVersion"] != app.get("appVersion")
            or not isinstance(source, dict) or source.get("sha") != app.get("sha")
            or app.get("repository") != "Otzaria/otzaria" or app.get("releaseTag") != receipt.get("releaseTag")):
        return False
    try:
        expected = selection(app_release, app_manifest, receipt.get("architecture"))
        return same_binary(receipt, expected)
    except (TypeError, ValueError):
        return False


def candidates(found):
    """Candidate slots, highest schema first."""
    return sorted((s for s in found if s != "legacy"), key=lambda s: -int(s[1:]))


def decide(gh, tag, db_sha, channel, target, released, app_release=None, app_manifest=None):
    release = gh.release(tag)
    _, found = stored(gh, tag, release, db_sha)
    if channel == "released":
        provenance, why = found.get("legacy", (None, "the release holds no released index"))
        if why is None and not built_for(provenance, released):
            why = f"the released slot holds an index of {provenance['otzaria'].get('sha')}"
        if why is None and app_release is not None and not built_from_published_binary(provenance, app_release, app_manifest):
            why = "the stored index has no matching published application binary identity"
        if why is None:
            return "skip", "legacy", "the released slot already holds this revision's index of this database"
        if app_release is not None:
            # Candidate/source-built indexes predate the released-executable contract.
            return "build", "legacy", why
        for slot in candidates(found):
            candidate, not_held = found[slot]
            if not_held is None and built_for(candidate, released):
                return "promote", slot, f"candidate slot {slot} holds this revision's index of this database"
        return "build", "legacy", why
    for slot in candidates(found):
        provenance, why = found[slot]
        if why is None and built_for(provenance, {target}):
            return "skip", slot, f"candidate slot {slot} already holds this revision's index of this database"
    return "build", "", "no stored index of this revision and database"


def promote(gh, tag, db_sha, released, slot, release_tag, run_id, work):
    release = gh.release(tag)
    assets, found = stored(gh, tag, release, db_sha)
    if slot not in found:
        raise Refused(f"the release holds no candidate slot {slot}")
    provenance, why = found[slot]
    if why is not None:
        raise Refused(f"candidate slot {slot} does not verify: {why}")
    if not built_for(provenance, released):
        raise Refused(f"candidate slot {slot} was built for {provenance['otzaria'].get('sha')}, "
                      f"not the released revision ({' '.join(sorted(released))})")
    src, dst = names(slot), names("legacy")
    work = Path(work)
    uploads = []

    # The released names, rewritten before anything on the release changes.
    split = src["archive"] not in assets
    renames = [(src["archive"], dst["archive"])]
    if split:
        manifest = gh.asset_json(assets[src["manifest"]])
        renames = [(p["name"], dst["archive"] + p["name"][len(src["archive"]):]) for p in manifest["parts"]]
        manifest["archive"] = dst["archive"]
        for part in manifest["parts"]:
            part["name"] = dst["archive"] + part["name"][len(src["archive"]):]
        (work / dst["manifest"]).write_text(json.dumps(manifest, indent=2) + "\n")
        uploads.append(work / dst["manifest"])
    promoted = json.loads(json.dumps(provenance))
    promoted["indexArchive"] = dst["archive"]
    promoted["channel"] = "released"
    promoted["otzaria"] = dict(promoted.get("otzaria") or {}, releaseTag=release_tag)
    if promoted.get("sourceCatalogAsset") == src["catalog"]:
        promoted["sourceCatalogAsset"] = dst["catalog"]
    promoted["promotedBy"] = {
        "repository": gh.repo, "runId": str(run_id), "from": src["provenance"],
        "at": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    (work / dst["provenance"]).write_text(json.dumps(promoted, indent=2) + "\n")
    uploads.append(work / dst["provenance"])

    for name, asset in sorted(assets.items()):
        if owned("legacy", name):
            print(f"delete the old released {name}")
            gh.delete(asset)
    if src["catalog"] in assets:
        renames.append((src["catalog"], dst["catalog"]))
    for old, new in renames:
        print(f"rename {old} -> {new}")
        gh.rename(assets[old], new)
    print(f"upload {', '.join(p.name for p in uploads)}")
    gh.upload(tag, uploads)
    for name in (src["manifest"], src["provenance"]):
        if name in assets:
            print(f"delete the promoted candidate's {name}")
            gh.delete(assets[name])

    release = gh.release(tag)
    assets, found = stored(gh, tag, release, db_sha)
    provenance, why = found.get("legacy", (None, "no released provenance after the promotion"))
    if why is not None:
        raise Refused(f"the promoted released slot does not verify: {why}")
    print(f"promoted {slot} to the released slot of {tag} ({promoted['otzaria'].get('sha')}, {release_tag})")


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("action", choices=("decide", "promote"))
    p.add_argument("--repo", required=True)
    p.add_argument("--tag", required=True)
    p.add_argument("--db-sha", required=True)
    p.add_argument("--released-shas", required=True)
    p.add_argument("--channel", choices=("released", "candidate"))
    p.add_argument("--target-sha")
    p.add_argument("--slot")
    p.add_argument("--release-tag")
    p.add_argument("--run-id")
    p.add_argument("--app-release", type=Path)
    p.add_argument("--app-manifest", type=Path)
    a = p.parse_args(argv)
    released = set(a.released_shas.split())
    try:
        if not SHA.match(a.db_sha):
            raise Refused(f"database sha256 '{a.db_sha}' is not a sha256")
        if not released or not all(COMMIT.match(s) for s in released):
            raise Refused(f"released revisions '{a.released_shas}' are not commit SHAs")
        gh = GitHub(a.repo)
        if a.action == "decide":
            if not a.channel or not COMMIT.match(a.target_sha or ""):
                raise Refused("decide needs --channel and a --target-sha commit")
            if (a.channel == "released") != (a.target_sha in released):
                raise Refused(f"channel {a.channel} contradicts {a.target_sha} against the released revisions")
            if bool(a.app_release) != bool(a.app_manifest):
                raise Refused("published binary reuse needs both --app-release and --app-manifest")
            if a.app_release and a.channel != "released":
                raise Refused("published binary reuse is only valid for the released slot")
            app_release = json.loads(a.app_release.read_bytes()) if a.app_release else None
            app_manifest = a.app_manifest.read_bytes() if a.app_manifest else None
            action, slot, why = decide(gh, a.tag, a.db_sha, a.channel, a.target_sha, released, app_release, app_manifest)
            print(f"action={action}")
            print(f"slot={slot}")
            print(f"{action} ({slot or 'by schema'}): {why}", file=sys.stderr)
            return 0
        if not re.fullmatch(r"s[1-9][0-9]*", a.slot or "") or not a.release_tag or not a.run_id:
            raise Refused("promote needs --slot s<N>, --release-tag and --run-id")
        with tempfile.TemporaryDirectory() as work:
            promote(gh, a.tag, a.db_sha, released, a.slot, a.release_tag, a.run_id, work)
        return 0
    except (Refused, OSError, ValueError) as error:
        print(f"::error::{error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
