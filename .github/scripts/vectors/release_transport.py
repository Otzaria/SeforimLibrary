"""Idempotent release transport: immutable published assets and resumable drafts.

An existing name/size is insufficient. GitHub's SHA256 digest, or a streamed
download when that field is unavailable, must agree before an asset is reused.
"""
from __future__ import annotations
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
from urllib.parse import quote
from pipeline_state import atomic_json, sha256, append_event


def transient(message):
    return any(value in str(message).lower() for value in (
        "http 429", "http 500", "http 502", "http 503", "http 504", "timeout",
        "timed out", "connection reset", "unexpected eof", "secondary rate limit",
        "api rate limit exceeded"))


def valid_sha(value):
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def safe_name(value):
    if (not isinstance(value, str) or len(value) > 240
            or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", value) is None):
        raise ValueError("asset name must be a safe plain filename")
    return value


def object_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON property")
        result[key] = value
    return result


# The slowest transfer rate a release upload or download is given time for. A flat bound
# cut a 1.9 GB base off after 1,800 s at about 1 MB/s from the build machine (run
# 47689988227: "failed upload left a mismatched asset").
MIN_TRANSFER_BYTES_PER_S = 256 * 1024


class GitHub:
    def __init__(self, repo, executable="gh", attempts=4, timeout=1800):
        self.repo, self.executable, self.env = repo, executable, None
        self.attempts, self.timeout = attempts, timeout
        # Process-local only. Asset IDs identify immutable bytes; name/size alone
        # do not. Missing legacy metadata disables reuse of a downloaded digest.
        self._digest_cache = {}

    def transfer_timeout(self, size):
        """At least the flat bound, and long enough to move size bytes at the slowest rate."""
        return max(self.timeout, math.ceil(size / MIN_TRANSFER_BYTES_PER_S))

    def call(self, args, retry=True, timeout=None):
        attempts = self.attempts if retry else 1
        for attempt in range(attempts):
            try:
                done = subprocess.run([self.executable, *args], capture_output=True,
                                      text=True, timeout=timeout or self.timeout, env=self.env)
                if done.returncode == 0:
                    return done.stdout
                message = done.stderr.strip()
                # Authentication, malformed input and not-found are not transient.
                if not transient(message) or attempt + 1 == attempts:
                    raise RuntimeError(message or "GitHub command failed")
            except subprocess.TimeoutExpired:
                if attempt + 1 == attempts:
                    raise RuntimeError("GitHub transfer timed out") from None
            time.sleep(min(2 ** attempt, 16))
        raise AssertionError("unreachable")

    def release(self, tag):
        try:
            raw = self.call(["api", f"repos/{self.repo}/releases/tags/{quote(tag, safe='')}"])
        except RuntimeError as error:
            if "404" not in str(error) and "release not found" not in str(error).lower():
                raise
            value = self.draft(tag)
            if value is None:
                return None
        else:
            value = json.loads(raw)
        if "id" in value:
            if type(value["id"]) is not int or value["id"] <= 0:
                raise ValueError("release has an invalid id")
            assets, page = [], 1
            while True:
                part = json.loads(self.call([
                    "api", f"repos/{self.repo}/releases/{value['id']}/assets?per_page=100&page={page}"]))
                if not isinstance(part, list):
                    raise ValueError("invalid paginated asset response")
                assets.extend(part)
                if len(part) < 100:
                    break
                page += 1
            value["assets"] = assets
            value["_assets_complete"] = True
        return value

    def draft(self, tag):
        """The draft release that carries tag, or None.

        releases/tags/<tag> answers 404 for a draft: its tag does not exist until it is
        published. publish() creates the draft and then reads it back, so it is looked up in
        the release list, which shows drafts to a token that can push (as gh itself does).
        """
        found, page = [], 1
        while True:
            part = json.loads(self.call(["api", f"repos/{self.repo}/releases?per_page=100&page={page}"]))
            if not isinstance(part, list):
                raise ValueError("invalid paginated release response")
            found += [item for item in part if item.get("draft") is True and item.get("tag_name") == tag]
            if len(part) < 100:
                break
            page += 1
        if len(found) > 1:
            raise ValueError(f"{len(found)} draft releases carry the tag {tag}; preserve them for review")
        return found[0] if found else None

    def digest(self, tag, asset):
        digest = asset.get("digest") or ""
        if digest.startswith("sha256:") and valid_sha(digest[7:]):
            return digest[7:]
        key = None
        if (type(asset.get("id")) is int and asset["id"] > 0
                and type(asset.get("size")) is int and asset["size"] >= 0
                and isinstance(asset.get("name"), str)
                and isinstance(asset.get("updated_at"), str) and asset["updated_at"]
                and asset.get("state") == "uploaded"):
            key = (self.repo, tag, asset["id"], asset["name"], asset["size"],
                   asset["updated_at"], asset["state"])
            if key in self._digest_cache:
                return self._digest_cache[key]
        with tempfile.TemporaryDirectory(prefix="vector-asset-check-") as work:
            path = Path(work) / "asset"
            self.download(tag, asset, path)
            result = sha256(path)
        if key is not None:
            if len(self._digest_cache) >= 1024:
                del self._digest_cache[next(iter(self._digest_cache))]
            self._digest_cache[key] = result
        return result

    def download(self, tag, asset, path):
        """Retry into a fresh private path, never resume or trust an unverified prefix."""
        safe_name(asset["name"])
        path = Path(path)
        for attempt in range(self.attempts):
            with tempfile.TemporaryDirectory(prefix="asset-transfer-", dir=path.parent) as work:
                temporary = Path(work) / "download"
                try:
                    self.call(["release", "download", tag, "--repo", self.repo,
                               "--pattern", asset["name"], "--output", str(temporary)], retry=False,
                              timeout=self.transfer_timeout(asset["size"]))
                    if temporary.stat().st_size != asset["size"]:
                        raise ValueError("downloaded asset size differs from GitHub metadata")
                    declared = asset.get("digest") or ""
                    if declared.startswith("sha256:") and valid_sha(declared[7:]) and sha256(temporary) != declared[7:]:
                        raise ValueError("downloaded asset digest differs from GitHub metadata")
                    os.replace(temporary, path)
                    return
                except RuntimeError as error:
                    # A server-complete download may have ended with a client timeout.
                    declared = asset.get("digest") or ""
                    if (temporary.is_file() and temporary.stat().st_size == asset["size"]
                            and declared.startswith("sha256:") and valid_sha(declared[7:])
                            and sha256(temporary) == declared[7:]):
                        os.replace(temporary, path)
                        return
                    if not transient(error) or attempt + 1 == self.attempts:
                        raise
            time.sleep(min(2 ** attempt, 16))


def asset_map(info):
    if info is None:
        raise ValueError("release disappeared during publication")
    entries = info.get("assets", [])
    assets = {asset["name"]: asset for asset in entries}
    if len(assets) != len(entries):
        raise ValueError("release contains repeated asset names")
    return assets


def local_files(files):
    paths = [Path(path) for path in files]
    if not paths or len({path.name for path in paths}) != len(paths):
        raise ValueError("release files must have unique names and be nonempty")
    expected = {}
    for path in paths:
        safe_name(path.name)
        if path.is_symlink() or not path.is_file():
            raise ValueError("publication inputs must be regular files")
        before = path.stat()
        value = sha256(path)
        after = path.stat()
        if (before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (
                after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns):
            raise ValueError("publication input changed while being hashed")
        expected[path.name] = {"size": after.st_size, "sha256": value}
    return paths, expected


def matches(client, tag, remote, wanted):
    return (remote.get("size") == wanted["size"]
            and remote.get("state", "uploaded") == "uploaded"
            and client.digest(tag, remote) == wanted["sha256"])


def verify_assets(client, tag, info, expected, exact=True):
    actual = asset_map(info)
    if (exact and set(actual) != set(expected)) or not set(expected).issubset(actual):
        raise ValueError("release asset set differs from publication intent")
    for name, wanted in expected.items():
        if not matches(client, tag, actual[name], wanted):
            raise ValueError(f"final release digest mismatch: {name}")


def create_release(client, tag, title, target, notes, prerelease, marker, draft):
    with tempfile.TemporaryDirectory(prefix="vector-release-notes-") as work:
        description = Path(work) / "notes.md"
        description.write_text(notes.read_text(encoding="utf-8") + "\n" + marker + "\n", encoding="utf-8")
        arguments = ["release", "create", tag, "--repo", client.repo,
                     "--target", target, f"--prerelease={str(prerelease).lower()}",
                     "--latest=false", "--title", title, "--notes-file", str(description)]
        if draft:
            arguments.append("--draft")
        try:
            client.call(arguments, retry=False)
        except RuntimeError:
            # Reconcile a lost response; never blindly repeat a mutation.
            if client.release(tag) is None:
                raise
    info = client.release(tag)
    for _ in range(6):   # a new draft can take a few seconds to be listed
        if info is not None:
            break
        time.sleep(5)
        info = client.release(tag)
    if info is None:
        raise RuntimeError("release creation returned without a readable release")
    return info


def incomplete(asset):
    return asset.get("state", "uploaded") != "uploaded"


def discard_incomplete(client, tag, info):
    """Delete what a cut-off upload left in our own draft, and return the release as it is now.

    GitHub keeps the name of an asset whose upload never completed, and refuses every later
    upload of that name. The caller holds the pipeline state lease, so none of ours is still
    running. The draft is read again: only while it is the same unpublished draft, with the
    intent marker it had, is an incomplete asset deleted, by its ID. A complete asset stays,
    whatever its digest.
    """
    marker = re.search(r"<!-- otzaria-vector-intent:[0-9a-f]{64} -->", info.get("body") or "")
    latest = client.release(tag)
    for name, asset in asset_map(latest).items():
        if not incomplete(asset):
            continue
        # Every deletion is a separate mutation: a previous one may have raced a
        # publication or a policy edit. Never act on the list read before it.
        current = client.release(tag)
        if (current is None or marker is None or current.get("id") != info.get("id")
                or current.get("draft") is not True
                or any(current.get(key) != info.get(key) for key in ("target_commitish", "prerelease"))
                or marker.group() not in (current.get("body") or "")):
            raise ValueError(f"incomplete asset is not in an unchanged draft of this publisher: {name}")
        remaining = asset_map(current).get(name)
        if remaining is None or remaining.get("id") != asset.get("id") or not incomplete(remaining):
            continue
        try:
            client.call(["api", "--method", "DELETE",
                         f"repos/{client.repo}/releases/assets/{asset['id']}"], retry=False)
        except RuntimeError:
            # Reconcile a lost response, as for the other mutations.
            if any(left.get("id") == asset["id"] for left in client.release(tag)["assets"]):
                raise
        print(f"release transport: removed the incomplete upload of {name} from the draft {tag}", file=sys.stderr)
    return client.release(tag)


def upload_files(client, tag, info, paths, expected, allow_append, metrics, recover=False):
    if recover and any(map(incomplete, asset_map(info).values())):
        info = discard_incomplete(client, tag, info)
    assets = asset_map(info)
    # Detect all same-name conflicts before sending any new bytes.
    for name, wanted in expected.items():
        if name in assets and not matches(client, tag, assets[name], wanted):
            raise ValueError(f"existing asset has a different digest: {name}")
    for path in paths:
        wanted = expected[path.name]
        if path.name in assets:
            if metrics:
                append_event(metrics, {"phase": "upload", "asset": path.name,
                                      "cache_hit": True, "bytes": 0})
            continue
        if not info.get("draft") and not allow_append:
            raise ValueError("a published release is immutable and lacks a required asset")
        started = time.monotonic()
        for attempt in range(client.attempts):
            # A cooperating publisher owns the workflow/state lock. Still reject a
            # changed remote release between mutations: never rely on an old draft
            # snapshot after another actor has made that release public.
            latest = client.release(tag)
            if latest is None or any(latest.get(field) != info.get(field)
                                     for field in ("id", "target_commitish", "prerelease")):
                raise ValueError("release identity or target changed during upload")
            fresh = asset_map(latest)
            if path.name in fresh:
                if matches(client, tag, fresh[path.name], wanted):
                    break
                raise ValueError(f"interleaved upload has a different digest: {path.name}")
            if not allow_append:
                if not latest.get("draft"):
                    raise ValueError("release was published before its complete inventory; refusing to append")
                marker = re.search(r"<!-- otzaria-vector-intent:[0-9a-f]{64} -->", info.get("body") or "")
                if marker is None or marker.group() not in (latest.get("body") or ""):
                    raise ValueError("draft publication intent changed during upload")
                if set(fresh) - set(expected):
                    raise ValueError("draft gained assets outside this publication intent")
            elif latest.get("draft"):
                raise ValueError("shared backup release became a draft during upload")
            try:
                client.call(["release", "upload", tag, str(path), "--repo", client.repo], retry=False,
                            timeout=client.transfer_timeout(wanted["size"]))
                break
            except RuntimeError as error:
                current = client.release(tag)
                uploaded = asset_map(current).get(path.name)
                if uploaded is not None:
                    if matches(client, tag, uploaded, wanted):
                        break
                    if not recover or not incomplete(uploaded):
                        raise ValueError(f"failed upload left a mismatched asset: {path.name} ({error})") from error
                    discard_incomplete(client, tag, info)
                if not transient(error) or attempt + 1 == client.attempts:
                    raise
                time.sleep(min(2 ** attempt, 16))
        if metrics:
            append_event(metrics, {"phase": "upload", "asset": path.name,
                                  "bytes": wanted["size"], "wall_s": time.monotonic() - started,
                                  "cache_hit": False})


def recover_empty_draft(client, tag, info, marker, target, prerelease, notes):
    """Rebind our abandoned empty shell while the caller holds the pipeline lock.

    Never claim an unmarked draft or one containing any uploaded data. A fresh
    read before mutation and reconciliation afterwards protect against a changed
    shell; cooperating publishers must share the same existing global lease.
    """
    def empty_owned(value):
        return (value is not None and value.get("id") == info.get("id")
                and value.get("draft") is True and value.get("target_commitish") == target
                and value.get("prerelease") is prerelease and not asset_map(value)
                and re.search(r"<!-- otzaria-vector-intent:[0-9a-f]{64} -->", value.get("body") or ""))
    latest = client.release(tag)
    if not empty_owned(latest) or latest.get("body") != info.get("body"):
        raise ValueError("empty draft changed or is not owned by this vector publisher")
    with tempfile.TemporaryDirectory(prefix="vector-release-recovery-") as work:
        description = Path(work) / "notes.md"
        description.write_text(notes.read_text(encoding="utf-8") + "\n" + marker + "\n", encoding="utf-8")
        try:
            client.call(["release", "edit", tag, "--repo", client.repo,
                         "--notes-file", str(description)], retry=False)
        except RuntimeError:
            checked = client.release(tag)
            if not empty_owned(checked) or marker not in (checked.get("body") or ""):
                raise
    current = client.release(tag)
    if not empty_owned(current) or marker not in (current.get("body") or ""):
        raise ValueError("empty draft changed while recovering its publication intent")
    return current


def publish(client: GitHub, tag, title, target, notes: Path, prerelease: bool,
            files, receipt: Path, metrics: Path | None = None, stage_only=False, recover_empty=False, cloud=None):
    paths, expected = local_files(files)
    intent = {"format": "otzaria-vector-publication-v1", "repository": client.repo,
              "tag": tag, "target": target, "prerelease": prerelease, "assets": expected}
    intent_digest = hashlib.sha256(json.dumps(intent, sort_keys=True).encode()).hexdigest()
    marker = f"<!-- otzaria-vector-intent:{intent_digest} -->"
    info = client.release(tag)
    if info is None:
        info = create_release(client, tag, title, target, notes, prerelease, marker, draft=True)
    if info.get("draft") and marker not in (info.get("body") or ""):
        if not recover_empty:
            raise ValueError("existing draft has another publication identity; preserve it for review")
        info = recover_empty_draft(client, tag, info, marker, target, prerelease, notes)
    if info.get("target_commitish") != target or info.get("prerelease") is not prerelease:
        raise ValueError("existing release targets a different commit or prerelease policy")
    if set(asset_map(info)) - set(expected):
        raise ValueError("release contains unexpected assets; refusing to delete them")
    if cloud is not None and info.get("draft"):
        # The data assets, assembled in the cloud from a small delta. What it leaves undone,
        # upload_files does, under the same digests.
        from cloud_assembly import offload
        try:
            offload(client, tag, info, marker, target, expected, metrics=metrics, **cloud)
        except Exception as error:   # an optimization never fails the publication
            print(f"::warning::no cloud assembly of {tag}, uploading it in full: {error}", file=sys.stderr)
        info = client.release(tag)
    upload_files(client, tag, info, paths, expected, allow_append=False, metrics=metrics, recover=recover_empty)
    current = client.release(tag)
    if current is None or current.get("target_commitish") != target or current.get("prerelease") is not prerelease:
        raise ValueError("release target or policy changed before finalization")
    if current.get("draft") and marker not in (current.get("body") or ""):
        raise ValueError("draft publication intent changed before finalization")
    verify_assets(client, tag, current, expected)
    if current.get("draft") and not stage_only:
        try:
            client.call(["release", "edit", tag, "--repo", client.repo,
                         "--draft=false", "--latest=false"], retry=False)
        except RuntimeError:
            checked = client.release(tag)
            if checked is None or checked.get("draft"):
                raise
        current = client.release(tag)
        if current is None or current.get("draft"):
            raise RuntimeError("release still draft after publication")
        if current.get("target_commitish") != target or current.get("prerelease") is not prerelease:
            raise ValueError("published release target or policy differs from intent")
        verify_assets(client, tag, current, expected)
    result = {**intent, "intent_sha256": intent_digest,
              "published": not current.get("draft"), "staged": bool(current.get("draft"))}
    atomic_json(receipt, result)
    return result


def backup(client: GitHub, tag, title, target, notes, files, receipt, metrics=None):
    # A ledger release is a shared object store; only this namespace permits append.
    # Clients discover a completed family through its immutable manifest, uploaded last.
    if not tag.startswith("vectors-ledger-"):
        raise ValueError("backup append is restricted to vectors-ledger-* releases")
    from ledger_backup import RemoteCatalog, load_manifest, validate_manifest
    paths, expected = local_files(files)
    if not paths[-1].name.endswith(".ledger-manifest.json"):
        raise ValueError("backup publication requires its ledger manifest last")
    manifest, identity = load_manifest(paths[-1])
    if manifest["repository"] != client.repo or manifest["tag"] != tag:
        raise ValueError("backup manifest belongs to another repository/tag")
    catalog = RemoteCatalog(client)
    for (origin, name), (obj, _, _) in validate_manifest(manifest).items():
        if origin != tag:
            catalog.ensure(origin, name, obj["size"], obj["sha256"])
        elif name in expected and expected[name] != {"size": obj["size"], "sha256": obj["sha256"]}:
            raise ValueError("local backup object disagrees with its manifest")
    marker = "<!-- otzaria-ledger-object-store-v1 -->"
    info = client.release(tag)
    if info is None:
        info = create_release(client, tag, title, target, notes, True, marker, draft=False)
    if info.get("draft") or info.get("prerelease") is not True or info.get("target_commitish") != target:
        raise ValueError("shared backup release must be a published prerelease at the exact target")
    # Check a pre-existing manifest before appending any other objects.
    assets = asset_map(info)
    if paths[-1].name in assets and not matches(client, tag, assets[paths[-1].name], expected[paths[-1].name]):
        raise ValueError("existing family backup manifest has a different digest")
    objects = {name: wanted for name, wanted in expected.items() if name != paths[-1].name}
    if paths[:-1]:
        upload_files(client, tag, info, paths[:-1], objects, allow_append=True, metrics=metrics)
    # Re-check current and predecessor object digests before publishing the pointer.
    RemoteCatalog(client).objects(manifest)
    current = client.release(tag)
    upload_files(client, tag, current, paths[-1:], {paths[-1].name: expected[paths[-1].name]},
                 allow_append=True, metrics=metrics)
    final = client.release(tag)
    if final is None or final.get("draft") or final.get("prerelease") is not True or final.get("target_commitish") != target:
        raise ValueError("shared backup release changed its target/policy")
    verify_assets(client, tag, final, expected, exact=False)
    result = {"format": "otzaria-ledger-publication-v1", "repository": client.repo,
              "tag": tag, "target": target, "assets": expected, "published": True,
              "manifest": paths[-1].name, "manifest_sha256": identity[1],
              "retention_dependencies": manifest["retention_dependencies"],
              "chain_depth": manifest["chain_depth"]}
    atomic_json(receipt, result)
    return result


def read_small_json(client, tag, asset, work):
    if type(asset.get("size")) is not int or not 0 < asset["size"] <= 32 * 1024 * 1024:
        raise ValueError("release JSON asset has an invalid or excessive size")
    destination = work / safe_name(asset["name"])
    client.download(tag, asset, destination)
    # Hash downloaded metadata even when the API already supplies its digest.
    got = sha256(destination)
    if got != client.digest(tag, asset):
        raise ValueError("downloaded release JSON does not match its remote digest")
    value = json.loads(destination.read_bytes(), object_pairs_hook=object_pairs)
    if not isinstance(value, dict):
        raise ValueError("release report must be a JSON object")
    return value, {"size": destination.stat().st_size, "sha256": got}


def inspect(client, tag, target, identity_file, library_version, library_release_tag,
            min_recall_10=None, min_recall_50=None, passage_package=None,
            codec_params_sha256=None, discard=False):
    expectation = json.loads(Path(identity_file).read_bytes(), object_pairs_hook=object_pairs)
    if (not isinstance(expectation.get("identity"), dict)
            or not valid_sha(expectation.get("identityDigest"))
            or type(library_version) is not int or library_version <= 0):
        raise ValueError("inspect requires a full Rust-derived release identity and positive version")
    for value in (passage_package, codec_params_sha256):
        if value is not None and not valid_sha(value):
            raise ValueError("invalid expected passage/codec digest")
    for value in (min_recall_10, min_recall_50):
        if value is not None and (not math.isfinite(value) or not 0 <= value <= 1):
            raise ValueError("recall floors must be finite and in [0,1]")
    result = {"format": "otzaria-vector-inspection-v1", "repository": client.repo,
              "tag": tag, "target": target, "verified": False}
    info = client.release(tag)
    if info is None:
        return {**result, "status": "missing"}
    if info.get("target_commitish") != target:
        raise ValueError("existing release targets a different commit")
    if info.get("draft"):
        if (discard and any(map(incomplete, asset_map(info).values()))
                and "<!-- otzaria-vector-intent:" in (info.get("body") or "")):
            discard_incomplete(client, tag, info)
        return {**result, "status": "draft"}
    assets = asset_map(info)
    identity_digest = expectation["identityDigest"]
    stem = f"otzaria-vectors-{identity_digest[:8]}-v{library_version}-base"
    manifest_name = stem + ".manifest.json"
    required = {manifest_name, "gates.json", "validation.json"}
    if not required.issubset(assets):
        raise ValueError("published base lacks its required manifest or gate reports")
    with tempfile.TemporaryDirectory(prefix="vector-inspect-") as work:
        work = Path(work)
        manifest, manifest_asset = read_small_json(client, tag, assets[manifest_name], work)
        gates, gates_asset = read_small_json(client, tag, assets["gates.json"], work)
        validation, validation_asset = read_small_json(client, tag, assets["validation.json"], work)
    if (manifest.get("format") != "otzaria-vectors-release"
            or type(manifest.get("formatVersion")) is not int or manifest["formatVersion"] != 1
            or manifest.get("kind") != "base" or type(manifest.get("fromLibraryVersion")) is not int
            or manifest.get("fromLibraryVersion") != 0
            or type(manifest.get("toLibraryVersion")) is not int
            or manifest["toLibraryVersion"] != library_version
            or manifest.get("libraryReleaseTag") != library_release_tag
            or manifest.get("identity") != expectation["identity"]
            or manifest.get("identityDigest") != identity_digest):
        raise ValueError("published manifest identity, kind or version differs from this build")
    if passage_package is not None and manifest.get("provenance", {}).get("passage_package", {}).get("checksum") != passage_package:
        raise ValueError("published passages use a different model package")
    if codec_params_sha256 is not None and manifest.get("codecParamsSha256") != codec_params_sha256:
        raise ValueError("published base uses a different codec epoch")
    if not isinstance(manifest.get("segmentId"), str) or re.fullmatch(r"[0-9a-f]{32}", manifest["segmentId"]) is None:
        raise ValueError("published manifest has an invalid segment id")
    for field in ("packageDigest", "codecParamsSha256"):
        if not valid_sha(manifest.get(field)):
            raise ValueError("published manifest has an invalid segment/package/codec digest")
    segment = manifest.get("segment", {})
    if not valid_sha(segment.get("sha256")) or type(segment.get("size")) is not int or segment["size"] <= 0:
        raise ValueError("published manifest has an invalid uncompressed segment")
    if gates.get("segmentId") != manifest["segmentId"]:
        raise ValueError("assembly gates describe another segment")
    checked = {row["gate"]: row for row in gates.get("gates", [])}
    if len(checked) != len(gates.get("gates", [])) or set(checked) != {"G1", "G5", "G7", "G8", "G9", "G10"}:
        raise ValueError("assembly gate report is incomplete or duplicates a gate")
    for name, gate in checked.items():
        allowed = ("passed", "notApplicable") if name == "G10" else ("passed",)
        if gate.get("passed") is not True or gate.get("status") not in allowed:
            raise ValueError(f"published assembly gate is not passed: {name}")
    state = validation.get("set", {})
    counts = manifest.get("counts", {})
    if (type(counts.get("slots")) is not int or counts["slots"] <= 0
            or counts.get("tombstones") != 0 or counts.get("foreign") != 0):
        raise ValueError("published base has invalid slot/tombstone/foreign counts")
    if (validation.get("tool") != "validate_semantic_vectors"
            or type(validation.get("reportVersion")) is not int or validation.get("reportVersion") != 1
            or validation.get("passed") is not True or validation.get("skipped") != []
            or state.get("identityDigest") != identity_digest
            or any(type(state.get(field)) is not int for field in ("libraryVersion", "segments", "slotsDead", "slotsLive"))
            or state.get("libraryVersion") != library_version
            or state.get("libraryReleaseTag") != library_release_tag or state.get("segments") != 1
            or state.get("slotsDead") != 0 or state.get("slotsLive") != counts["slots"]):
        raise ValueError("published validation is incomplete, skipped or describes another set")
    checks = {row["gate"]: row for row in validation.get("gates", [])}
    if len(checks) != len(validation.get("gates", [])) or set(checks) != {"G3", "G4", "G6"}:
        raise ValueError("validation must contain exactly G3, G4 and G6")
    if any(row.get("status") != "passed" for row in checks.values()):
        raise ValueError("published validation contains a failed or skipped gate")
    recall = checks["G6"].get("metrics", {})
    if type(recall.get("queries")) is not int or recall["queries"] <= 0:
        raise ValueError("G6 checked no queries")
    for label, requested in (("10", min_recall_10), ("50", min_recall_50)):
        score, floor = recall.get("recallAt" + label), recall.get("minRecallAt" + label)
        if any(type(value) not in (int, float) or not math.isfinite(value) or not 0 <= value <= 1
               for value in (score, floor)) or score < max(floor, requested or 0):
            raise ValueError("G6 recall does not meet the recorded/current floor")
    files = manifest.get("files")
    if not isinstance(files, list) or not files:
        raise ValueError("published manifest declares no data assets")
    names = [safe_name(row["file"]) for row in files]
    # The keyed layout: the IVF index's parts in place of the segment's, beside the key files
    ivf = manifest.get("ivf")
    data, suffix = (ivf.get("index", {}), ".ivf.faiss.zst") if isinstance(ivf, dict) else (segment, ".oxv.zst")
    single = [stem + suffix]
    split = [stem + f"{suffix}.part-{index:03d}" for index in range(len(files))]
    if names != single and names != split:
        raise ValueError("published compressed parts are missing, duplicated or unordered")
    expected = {manifest_name: manifest_asset, "gates.json": gates_asset, "validation.json": validation_asset}
    if isinstance(ivf, dict):
        keyed = ["keys.olk", "keys.oka"] + ([stem + ".ivf.rot"] if ivf.get("rotation") else [])
        if not set(keyed).issubset(assets):
            raise ValueError("published keyed base lacks its key files or rotation")
        for name in keyed:
            expected[name] = {"size": assets[name]["size"], "sha256": client.digest(tag, assets[name])}
    for row in files:
        if (row.get("compression") != "zstd" or not valid_sha(row.get("sha256"))
                or type(row.get("size")) is not int or row["size"] <= 0
                or row.get("uncompressedSha256") != data.get("sha256")
                or row.get("uncompressedSize") != data.get("size")):
            raise ValueError("data asset declaration disagrees with the uncompressed segment or index")
        expected[row["file"]] = {"size": row["size"], "sha256": row["sha256"]}
    verify_assets(client, tag, info, expected)
    return {**result, "status": "verified", "verified": True, "identityDigest": identity_digest,
            "libraryVersion": library_version, "libraryReleaseTag": library_release_tag,
            "segmentId": manifest["segmentId"], "manifest": manifest_name,
            "manifest_sha256": manifest_asset["sha256"], "assets": expected,
            "published": True, "identity": manifest["identity"],
            "segment_sha256": segment["sha256"], "segment_size": segment["size"],
            "segment_id": manifest["segmentId"],
            "data_bytes": sum(row["size"] for row in files), "inference_performed": False}


def list_tags(client: GitHub):
    # Pagination is inside gh, so unrelated release families cannot hide the
    # previous base behind the historical --limit 200 cutoff.
    raw = client.call(["api", "--paginate", f"repos/{client.repo}/releases?per_page=100",
                       "--jq", '.[] | select(.draft | not) | .tag_name'])
    return raw


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action", choices=["publish", "backup", "inspect", "tags", "preflight"])
    p.add_argument("--repo", required=True)
    p.add_argument("--gh", default="gh")
    p.add_argument("--tag")
    p.add_argument("--title")
    p.add_argument("--target")
    p.add_argument("--notes", type=Path)
    p.add_argument("--prerelease", choices=["true", "false"], default="true")
    p.add_argument("--receipt", type=Path)
    p.add_argument("--metrics", type=Path)
    p.add_argument("--file", action="append", default=[])
    p.add_argument("--stage-only", action="store_true")
    p.add_argument("--recover-empty-draft", action="store_true",
                   help="recover our empty draft, or one a cut-off upload left an incomplete asset in; "
                        "caller must hold the pipeline state lease")
    p.add_argument("--discard-incomplete", action="store_true",
                   help="inspect: remove what a cut-off upload left in our draft; caller must hold the pipeline state lease")
    p.add_argument("--cloud-previous", type=Path,
                   help="publish: assemble the data assets in the cloud from the base this published.json names")
    p.add_argument("--cloud-segment", type=Path, help="the uncompressed segment of the data assets")
    p.add_argument("--cloud-previous-segment", type=Path, help="that base's segment, when it is kept here")
    p.add_argument("--zstd", default="zstd")
    p.add_argument("--threads", type=int, default=2)
    p.add_argument("--level", type=int, default=10)
    p.add_argument("--result", type=Path)
    p.add_argument("--identity-file", type=Path)
    p.add_argument("--library-version", type=int)
    p.add_argument("--library-release-tag")
    p.add_argument("--min-recall-10", type=float)
    p.add_argument("--min-recall-50", type=float)
    p.add_argument("--passage-package")
    p.add_argument("--codec-params-sha256")
    a = p.parse_args(argv)
    client = GitHub(a.repo, a.gh)
    if a.action == "tags":
        print(list_tags(client), end="")
    elif a.action == "preflight":
        info = json.loads(client.call(["api", f"repos/{a.repo}"]))
        permissions = info.get("permissions", {})
        if permissions and not any(permissions.get(x) for x in ("push", "maintain", "admin")):
            raise ValueError("connected credential has no repository write permission")
        if info.get("archived"):
            raise ValueError("cannot publish to an archived repository")
        print(json.dumps({"repository": a.repo, "permission_metadata_present": bool(permissions)}))
    elif a.action == "inspect":
        if not all((a.tag, a.target, a.identity_file, a.library_version, a.library_release_tag)):
            p.error("inspect requires tag, target, identity-file, library-version and library-release-tag")
        result = inspect(client, a.tag, a.target, a.identity_file, a.library_version,
                         a.library_release_tag, a.min_recall_10, a.min_recall_50,
                         a.passage_package, a.codec_params_sha256, a.discard_incomplete)
        if a.result:
            atomic_json(a.result, result)
        print(json.dumps(result, sort_keys=True))
    else:
        if not all((a.tag, a.title, a.target, a.notes, a.receipt)):
            p.error("publish/backup requires tag, title, target, notes and receipt")
        if a.action == "backup":
            if a.stage_only or a.prerelease != "true":
                p.error("backup uses a shared published prerelease shell, never stage-only")
            result = backup(client, a.tag, a.title, a.target, a.notes, a.file, a.receipt, a.metrics)
        else:
            cloud = None
            if a.cloud_previous and a.cloud_segment:
                cloud = {"state": a.cloud_previous, "segment": a.cloud_segment, "local": a.cloud_previous_segment,
                         "zstd": a.zstd, "threads": a.threads, "level": a.level}
            result = publish(client, a.tag, a.title, a.target, a.notes, a.prerelease == "true",
                             a.file, a.receipt, a.metrics, a.stage_only, a.recover_empty_draft, cloud)
        if a.result:
            atomic_json(a.result, result)
        print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, subprocess.SubprocessError) as error:
        print(f"release transport: {error}", file=sys.stderr)
        raise SystemExit(1)
