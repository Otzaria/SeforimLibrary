"""Dispatch a pinned private engine; accept only reviewed, input-bound artifacts."""
import argparse
import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import sqlite3
import subprocess
import tempfile
import time
import zipfile

ROOT = Path(__file__).resolve().parents[1]
PRIVATE_REPO = "Otzaria/tzurat-hadaf-data"
WORKFLOW = "build-mikraot-gedolot.yml"
APPROVAL_WORKFLOW = "approve-mikraot-gedolot.yml"
APPROVER = "palmoni5"
SHA = re.compile(r"[0-9a-f]{40}")
HASH = re.compile(r"[0-9a-f]{64}")
PENDING = 75


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def file_hash(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def request_id(value):
    return hashlib.sha256(canonical({k: v for k, v in value.items() if k != "requestId"})).hexdigest()


def validate_request(value):
    if value.get("protocolVersion") != 1 or value.get("mode") != "rebuild":
        raise ValueError("Unsupported private build request")
    if value.get("requestId") != request_id(value):
        raise ValueError("Build request fingerprint mismatch")
    engine, requester, source = value["engine"], value["requester"], value["source"]
    if engine["repo"] != PRIVATE_REPO or not SHA.fullmatch(engine["sha"]):
        raise ValueError("An exact private engine commit is required")
    if not re.fullmatch(r"engine-[A-Za-z0-9._-]+", engine["ref"]):
        raise ValueError("Private engine must use an immutable engine tag")
    if requester["repo"] != "Otzaria/SeforimLibrary" or not SHA.fullmatch(requester["headSha"]):
        raise ValueError("Unexpected requesting repository or commit")
    if not SHA.fullmatch(value.get("libraryCommit", "")):
        raise ValueError("An exact library implementation commit is required")
    if type(requester["runId"]) is not int or requester["runId"] < 1:
        raise ValueError("A requesting Actions run is required")
    if source["file"] != "source.db.zst" or not HASH.fullmatch(source["sha256"]):
        raise ValueError("Invalid source snapshot")
    if not HASH.fullmatch(source["registrySha256"]):
        raise ValueError("Invalid registry fingerprint")
    if not value["editions"] or len(set(value["editions"])) != len(value["editions"]):
        raise ValueError("Build editions must be nonempty and unique")
    if set(value["inputHashes"]) != set(value["editions"]) or any(
        not re.fullmatch(r"mikra-[a-z]+-complete", edition) or not HASH.fullmatch(pin)
        for edition, pin in value["inputHashes"].items()
    ):
        raise ValueError("Each requested edition needs its exact input hash")
    return value


def api(endpoint, payload=None, raw=False):
    args = ["gh", "api", endpoint]
    if payload is not None:
        args += ["--method", "POST", "--input", "-"]
    result = subprocess.run(args, input=canonical(payload) if payload is not None else None,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=120)
    if result.returncode:
        # gh masks authentication; do not print headers, environment or request tokens.
        raise RuntimeError(result.stderr.decode("utf-8", errors="replace").strip())
    if raw:
        return result.stdout
    return json.loads(result.stdout) if result.stdout.strip() else None


def prepare(db, registry_path, plan_path, lock_path, output, requester_repo, run_id, head_sha, library_sha):
    registry = json.loads(registry_path.read_text("utf-8"))
    plan = json.loads(plan_path.read_text("utf-8"))
    required = {r["editionId"]: r["inputHash"] for r in plan if r["needsBuild"]}
    # Other private engines may be registered independently; this bridge owns only this family.
    required = {k: v for k, v in required.items() if k.startswith("mikra-")}
    if not required:
        return None
    from mikraot_gedolot import export_engine_source
    import zstandard
    lock = json.loads(lock_path.read_text("utf-8"))
    output.mkdir(parents=True, exist_ok=False)
    snapshot = output / "source.db"
    export_engine_source(db, registry, snapshot)
    try:
        with snapshot.open("rb") as src, (output / "source.db.zst").open("wb") as dest:
            zstandard.ZstdCompressor(level=9).copy_stream(src, dest)
    finally:
        snapshot.unlink(missing_ok=True)
    shutil.copyfile(registry_path, output / "registry.json")
    request = {
        "protocolVersion": 1, "mode": "rebuild", "engine": lock, "libraryCommit": library_sha,
        "requester": {"repo": requester_repo, "runId": run_id, "headSha": head_sha},
        "source": {"file": "source.db.zst", "sha256": file_hash(output / "source.db.zst"),
                   "registrySha256": file_hash(output / "registry.json")},
        "editions": sorted(required), "inputHashes": required,
    }
    request["requestId"] = request_id(request)
    validate_request(request)
    (output / "request.json").write_bytes(canonical(request) + b"\n")
    return request


def safe_name(name):
    path = PurePosixPath(name)
    return (not path.is_absolute() and bool(path.parts) and ".." not in path.parts
            and "\\" not in name and ":" not in name and str(path) == name)


def trusted_run(run, request, workflow, *, manual=False):
    if (run.get("path", "").split("@")[0] != f".github/workflows/{workflow}"
            or run.get("event") != "workflow_dispatch" or run.get("status") != "completed"
            or run.get("conclusion") != "success" or run.get("head_sha") != request["engine"]["sha"]
            or run.get("head_branch") != request["engine"]["ref"]
            or run.get("head_repository", {}).get("full_name") != PRIVATE_REPO):
        raise ValueError("Approval run is not a successful pinned engine workflow")
    if manual and (run.get("actor", {}).get("login") != APPROVER
                   or run.get("triggering_actor", {}).get("login") != APPROVER):
        raise ValueError("Layout approval was not explicitly dispatched by the approver")


def validate_approval(receipt, request, run, build_run):
    candidate, approval = receipt.get("candidateReceipt", {}), receipt.get("approval", {})
    common = {"requestId": request["requestId"], "engineCommit": request["engine"]["sha"],
              "libraryCommit": request["libraryCommit"], "inputHashes": request["inputHashes"]}
    if (receipt.get("protocolVersion") != 2 or candidate.get("protocolVersion") != 1
            or any(receipt.get(key) != value or candidate.get(key) != value for key, value in common.items())
            or receipt.get("files") != candidate.get("files")
            or receipt.get("candidateDigest") != hashlib.sha256(canonical(candidate)).hexdigest()
            or not HASH.fullmatch(candidate.get("buildResultSha256", ""))
            or type(receipt.get("layoutChanged")) is not bool):
        raise ValueError("Approval belongs to different inputs, engine or candidate digest")
    for key in ("privateBuildRunId", "privateBuildRunAttempt"):
        if type(candidate.get(key)) is not int or candidate[key] < 1:
            raise ValueError("Invalid candidate build identity")
    if (candidate["privateBuildRunId"] != build_run.get("id")
            or candidate["privateBuildRunAttempt"] != build_run.get("run_attempt")
            or approval.get("buildRunId") != build_run.get("id")
            or approval.get("buildRunAttempt") != build_run.get("run_attempt")
            or approval.get("runId") != run.get("id") or approval.get("runAttempt") != run.get("run_attempt")):
        raise ValueError("Approval run or candidate build identity mismatch")
    trusted_run(build_run, request, WORKFLOW)
    if approval.get("kind") == "manual-dispatch":
        trusted_run(run, request, APPROVAL_WORKFLOW, manual=True)
        if approval.get("actor") != APPROVER:
            raise ValueError("Invalid explicit approver")
    elif approval.get("kind") == "unchanged-layout":
        trusted_run(run, request, WORKFLOW)
        if receipt["layoutChanged"] is not False or run["id"] != build_run["id"] or run["run_attempt"] != build_run["run_attempt"]:
            raise ValueError("A changed layout requires explicit manual approval")
    else:
        raise ValueError("Unsupported approval method")


def unpack_approved(raw, request, destination, *, run, build_run):
    validate_request(request)
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        names = archive.namelist()
        if len(set(names)) != len(names) or any(not safe_name(n) for n in names):
            raise ValueError("Unsafe or duplicate candidate path")
        if sum(i.file_size for i in archive.infolist()) > 1024 ** 3:
            raise ValueError("Candidate bundle exceeds one GiB")
        receipt = json.loads(archive.read("approved-receipt.json"))
        validate_approval(receipt, request, run, build_run)
        files = receipt["files"]
        if set(names) != set(files) | {"approved-receipt.json"} or "registry.json" not in files:
            raise ValueError("Approval does not cover the complete candidate")
        checked = {}
        for name, expected in files.items():
            if not HASH.fullmatch(expected) or name.endswith((".py", ".dart", ".db", ".yml", ".yaml")):
                raise ValueError("Unexpected public candidate content")
            data = archive.read(name)
            if hashlib.sha256(data).hexdigest() != expected:
                raise ValueError(f"Candidate content mismatch: {name}")
            checked[name] = data
        registry = json.loads(checked["registry.json"])
        specs = registry["editions"]
        if {s["id"] for s in specs} != set(request["editions"]):
            raise ValueError("Candidate edition set differs from the request")
        for spec in specs:
            if spec.get("artifact") not in files:
                raise ValueError("Candidate registry refers outside the reviewed bundle")
        if destination.exists():
            raise ValueError("Refusing to overwrite a candidate directory")
        destination.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=destination.parent) as temporary:
            staging = Path(temporary) / "bundle"
            staging.mkdir()
            for name, data in checked.items():
                target = staging / name
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(data)
            (staging / "approved-receipt.json").write_bytes(canonical(receipt) + b"\n")
            staging.rename(destination)
    return receipt


INPUT_FILES = ("registry.json", "request.json", "source.db.zst")


def input_tag(request):
    return f"fixed-page-input-{request['requestId']}"


def input_digests(directory, request):
    """The exact handoff files, checked against the fingerprints the request already carries."""
    validate_request(request)
    present = sorted(p.name for p in directory.iterdir())
    if present != list(INPUT_FILES):
        raise ValueError("Unexpected private input files")
    if _json((directory / "request.json").read_bytes()) != request:
        raise ValueError("Handoff request differs from the prepared request")
    digests = {name: file_hash(directory / name) for name in INPUT_FILES}
    if (digests["source.db.zst"] != request["source"]["sha256"]
            or digests["registry.json"] != request["source"]["registrySha256"]):
        raise ValueError("Source snapshot or registry fingerprint mismatch")
    return digests


def _release_assets(repo, tag):
    try:
        release = api(f"repos/{repo}/releases/tags/{tag}")
    except RuntimeError as error:
        if "HTTP 404" in str(error) or "Not Found" in str(error):
            return None
        raise
    if not release.get("prerelease"):
        raise ValueError(f"Release {tag} exists but is not a private-input prerelease")
    return {a["name"]: a.get("digest") for a in release.get("assets", [])}


def publish_input(directory, request, repo):
    """Hand the source snapshot over as an immutable, request-addressed prerelease.

    Weekly builds use no Actions artifacts. A rerun of the same request reuses an exact
    release and completes a partial one; any differing asset stops the build.
    """
    digests = input_digests(Path(directory), request)
    tag = input_tag(request)
    assets = _release_assets(repo, tag)
    if assets is None:
        subprocess.run(["gh", "release", "create", tag, "--repo", repo, "--prerelease",
                        "--target", request["requester"]["headSha"],
                        "--title", f"Fixed-page private input {request['requestId']}",
                        "--notes", "Source subset for one reviewed private layout build; removed after adoption."],
                       check=True, stdout=subprocess.DEVNULL, timeout=120)
        assets = {}
    if set(assets) - set(INPUT_FILES):
        raise ValueError(f"Release {tag} holds unexpected assets")
    for name, digest in assets.items():
        if digest is not None and digest != "sha256:" + digests[name]:
            raise ValueError(f"Release {tag} asset {name} differs from this request")
    missing = [str(Path(directory) / name) for name in INPUT_FILES if name not in assets]
    if missing:
        subprocess.run(["gh", "release", "upload", tag, "--repo", repo, *missing],
                       check=True, stdout=subprocess.DEVNULL, timeout=3600)
    final = _release_assets(repo, tag) or {}
    if final != {name: "sha256:" + digests[name] for name in INPUT_FILES}:
        raise ValueError(f"Release {tag} does not hold exactly this request's input")
    return tag


def withdraw_input(request, repo):
    """Remove the handoff once its reviewed layouts are adopted; a missing one is fine."""
    tag = input_tag(request)
    if _release_assets(repo, tag) is None:
        return False
    subprocess.run(["gh", "release", "delete", tag, "--repo", repo, "--cleanup-tag", "--yes"],
                   check=True, stdout=subprocess.DEVNULL, timeout=120)
    return True


def _approved_artifact(run, request, destination):
    repo = request["engine"]["repo"]
    assets = api(f"repos/{repo}/actions/runs/{run['id']}/artifacts?per_page=100")["artifacts"]
    name = f"approved-fixed-pages-{request['requestId']}-{run['run_attempt']}"
    assets = [a for a in assets if a["name"] == name and not a["expired"]
              and a.get("workflow_run", {}).get("id") == run["id"]]
    if not assets:
        return False
    if len(assets) != 1:
        raise ValueError("Completed approval has no unique approved bundle")
    raw = api(f"repos/{repo}/actions/artifacts/{assets[0]['id']}/zip", raw=True)
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        info = archive.getinfo("approved-receipt.json")
        if info.file_size > 1024 * 1024:
            raise ValueError("Approval receipt is too large")
        candidate = json.loads(archive.read(info))["candidateReceipt"]
    build_id, attempt = candidate["privateBuildRunId"], candidate["privateBuildRunAttempt"]
    if type(build_id) is not int or build_id < 1 or type(attempt) is not int or attempt < 1:
        raise ValueError("Invalid candidate build identity")
    build_run = (run if (build_id, attempt) == (run["id"], run["run_attempt"]) else
                 api(f"repos/{repo}/actions/runs/{build_id}/attempts/{attempt}"))
    unpack_approved(raw, request, destination, run=run, build_run=build_run)
    return True


def ensure(request, input_release, destination, wait_seconds=0):
    validate_request(request)
    if input_release != input_tag(request):
        raise ValueError("The private build may only read this request's own input release")
    repo, pin = request["engine"]["repo"], request["engine"]["sha"]
    tag = request["engine"]["ref"]
    commit = api(f"repos/{repo}/commits/{tag}")["sha"]
    if commit != pin:
        raise ValueError("Private engine tag moved from its reviewed commit")
    deadline, dispatched = time.monotonic() + wait_seconds, False
    while True:
        approvals = api(f"repos/{repo}/actions/workflows/{APPROVAL_WORKFLOW}/runs?event=workflow_dispatch&per_page=100")["workflow_runs"]
        for approval in approvals:
            if (approval["display_title"] != f"approve mikraot-gedolot {request['requestId']}"
                    or approval["head_sha"] != pin or approval["status"] != "completed"
                    or approval["conclusion"] != "success"):
                continue
            run = api(f"repos/{repo}/actions/runs/{approval['id']}")
            trusted_run(run, request, APPROVAL_WORKFLOW, manual=True)
            if _approved_artifact(run, request, destination):
                return True
        runs = api(f"repos/{repo}/actions/workflows/{WORKFLOW}/runs?event=workflow_dispatch&per_page=100")["workflow_runs"]
        matching = [r for r in runs if r["display_title"] == f"mikraot-gedolot {request['requestId']}" and r["head_sha"] == pin]
        if matching:
            run = matching[0]
            if run["status"] == "completed":
                if run["conclusion"] != "success":
                    raise RuntimeError(f"Private build failed: {run['html_url']}")
                run = api(f"repos/{repo}/actions/runs/{run['id']}")
                trusted_run(run, request, WORKFLOW)
                if _approved_artifact(run, request, destination):
                    return True
            print(f"Private build or layout review is pending: {run['html_url']}", flush=True)
        elif not dispatched:
            api(f"repos/{repo}/actions/workflows/{WORKFLOW}/dispatches", {
                "ref": tag, "inputs": {"request_id": request["requestId"],
                    "requester_run_id": str(request["requester"]["runId"]),
                    "input_release": input_release},
            })
            dispatched = True
            print(f"Requested private build {request['requestId']}", flush=True)
        if time.monotonic() >= deadline:
            return False
        time.sleep(min(15, max(0, deadline - time.monotonic())))


FAMILY = "mikraot-gedolot"
REVIEW_METADATA = ("approved-receipt.json", "bundle-manifest.json", "registry.json")


def bundle_path(name):
    """Repository location, under fixed-pages/, of a family bundle file; fonts/ is the shared store."""
    return name if name.startswith("fonts/") else f"{FAMILY}/{name}"


def _json(data):
    return json.loads(data.decode("utf-8") if isinstance(data, bytes) else data)


def embedded_fonts(spec):
    """{font file: pinned SHA-256} of the files an edition ships."""
    import fixed_pages as fp
    pins = spec["recipe"]["fonts"]
    return {file: pins[file] for file, _ in fp.declared_fonts(spec).values()}


def validate_bundle_manifest(manifest, data, request, specs):
    """The bundle's own manifest must describe exactly the reviewed bytes it travels with."""
    import fixed_pages as fp
    if manifest.get("version") != 1 or manifest.get("engineCommit") != request["engine"]["sha"]:
        raise ValueError("Bundle manifest belongs to a different engine or format")
    listed = manifest.get("files")
    if not isinstance(listed, dict) or set(listed) != set(data) - {"bundle-manifest.json"}:
        raise ValueError("Bundle manifest does not list exactly the reviewed files")
    for name, entry in listed.items():
        if entry != {"sha256": hashlib.sha256(data[name]).hexdigest(), "size": len(data[name])}:
            raise ValueError(f"Bundle manifest entry differs from the reviewed file: {name}")
        if name.startswith("fonts/") and not fp.FONT_FILE.fullmatch(name[len("fonts/"):]):
            raise ValueError(f"Bundle font path must be fonts/<font file>: {name}")
    editions = manifest.get("editions")
    ids = [entry.get("editionId") for entry in editions] if isinstance(editions, list) else None
    if ids is None or len(set(ids)) != len(ids) or set(ids) != set(specs):
        raise ValueError("Bundle manifest editions differ from the reviewed registry")
    for entry in editions:
        edition = entry["editionId"]
        artifact = specs[edition]["artifact"]
        if (entry.get("artifact") != artifact or entry.get("sha256") != listed[artifact]["sha256"]
                or entry.get("size") != listed[artifact]["size"]
                or entry.get("inputHash") != request["inputHashes"][edition]):
            raise ValueError(f"Bundle manifest edition {edition} differs from its reviewed artifact or input")


def read_reviewed(candidate, request):
    """Re-check an unpacked approved candidate byte for byte, including its own manifest."""
    import fixed_pages as fp
    validate_request(request)
    receipt_bytes = (candidate / "approved-receipt.json").read_bytes()
    receipt = _json(receipt_bytes)
    if receipt.get("requestId") != request["requestId"] or receipt.get("engineCommit") != request["engine"]["sha"]:
        raise ValueError("Candidate approval belongs to a different request")
    files = receipt.get("files")
    if not isinstance(files, dict) or not set(REVIEW_METADATA[1:]) <= set(files):
        raise ValueError("Reviewed candidate lacks its registry or bundle manifest")
    present = {path.relative_to(candidate).as_posix() for path in candidate.rglob("*") if path.is_file()}
    if present != set(files) | {"approved-receipt.json"}:
        raise ValueError("Reviewed candidate changed before import")
    data = {}
    for name, expected in files.items():
        if not safe_name(name) or name == "approved-receipt.json" or name.startswith("reviews/"):
            raise ValueError(f"Unexpected reviewed file {name!r}")
        content = (candidate / name).read_bytes()
        if hashlib.sha256(content).hexdigest() != expected:
            raise ValueError("Reviewed candidate changed before import")
        data[name] = content
    specs = fp.registry_editions(_json(data["registry.json"]))
    if set(specs) != set(request["editions"]):
        raise ValueError("Candidate edition set changed before import")
    shipped = {name for name in data if name.startswith("fonts/")}
    declared = set()
    for edition, spec in specs.items():
        if spec.get("artifact") != f"{edition}.json.zst" or spec["artifact"] not in data:
            raise ValueError(f"Candidate artifact of {edition} must be {edition}.json.zst inside the bundle")
        if spec["recipe"].get("generator") != request["engine"]["sha"]:
            raise ValueError(f"Candidate recipe of {edition} names a different engine commit")
        for file, pin in embedded_fonts(spec).items():
            name = f"fonts/{file}"
            if name not in data or hashlib.sha256(data[name]).hexdigest() != pin:
                raise ValueError(f"Candidate font {file} of {edition} is missing or differs from its pin")
            declared.add(name)
    if shipped != declared:
        raise ValueError("Candidate ships font files that no reviewed edition declares")
    artifacts = {spec["artifact"] for spec in specs.values()}
    for name in data:
        top = name.split("/", 1)[0]
        if not (name in REVIEW_METADATA or name in artifacts or name == "LICENSE"
                or top in ("fonts", "font-licenses")):
            raise ValueError(f"Reviewed file {name!r} has no place in the public tree")
    validate_bundle_manifest(_json(data["bundle-manifest.json"]), data, request, specs)
    return receipt, receipt_bytes, data, specs


def _prefixed(spec):
    return {**spec, "artifact": f"{FAMILY}/{spec['artifact']}"}


def _read_optional(path):
    return path.read_bytes() if path.is_file() else None


def load_family(root):
    """The adopted family registry, its review index and the active registry under fixed-pages/."""
    import fixed_pages as fp
    family_dir = root / FAMILY
    active_list = _json((root / "editions.json").read_bytes())
    active = fp.registry_editions(active_list)
    raw_registry = _read_optional(family_dir / "registry.json")
    family = fp.registry_editions(_json(raw_registry)) if raw_registry is not None else {}
    raw_manifest = _read_optional(family_dir / "bundle-manifest.json")
    manifest = _json(raw_manifest) if raw_manifest is not None else None
    if family and (manifest is None or manifest.get("kind") != "adopted"):
        raise ValueError("The adopted family registry has no adopted bundle manifest")
    if manifest is not None and manifest.get("kind") != "adopted":
        # A candidate-shaped manifest at the family root came from an earlier draft.
        manifest = None
    index = manifest["reviews"] if manifest else {}
    return active_list, active, family, index, manifest


def plan_adoption(root, candidate, request):
    """Compute, without writing, the exact fixed-pages/ changes that adopt a reviewed candidate.

    Returns {"write": {path: bytes}, "delete": [path]} with paths relative to fixed-pages/.
    Applying the same candidate twice yields an empty plan.
    """
    import fixed_pages as fp
    root = Path(root)
    receipt, receipt_bytes, data, updates = read_reviewed(Path(candidate), request)
    lock = _json((root / "private-engine.json").read_bytes())
    if lock != request["engine"]:
        raise ValueError("private-engine.json no longer pins the engine that built this candidate")
    active_list, active, family, index, _ = load_family(root)
    rid = request["requestId"]
    for edition, spec in active.items():
        if not edition.startswith("mikra-") or edition in updates:
            continue
        if edition in family:
            if spec != _prefixed(family[edition]):
                raise ValueError(f"editions.json and the adopted registry disagree on {edition}")
        elif "artifact" in spec:
            raise ValueError(f"editions.json publishes {edition} without reviewed provenance")
    for edition, spec in updates.items():
        registered = active.get(edition)
        if registered is not None and (registered.get("recipe") != spec["recipe"]
                                       or registered.get("books") != spec["books"]):
            raise ValueError(f"Registry entry of {edition} changed after its build was requested")
    if set(index) != set(family):
        raise ValueError("The adopted bundle manifest does not index every adopted edition")
    retired = set(family) - set(active) - set(updates)
    new_family = {k: v for k, v in family.items() if k not in retired} | updates
    new_index = {k: v for k, v in index.items() if k in new_family and k not in updates} | {k: rid for k in updates}
    new_active = []
    for spec in active_list["editions"]:
        new_active.append(_prefixed(updates[spec["id"]]) if spec["id"] in updates else spec)
    new_active += [_prefixed(updates[k]) for k in sorted(set(updates) - set(active))]
    fp.registry_editions({"editions": new_active})

    # One file per font name in the shared store: every edition must agree on its bytes.
    pins, owners = {}, {}
    for spec in new_active:
        for file, sha in embedded_fonts(spec).items():
            if pins.setdefault(file, sha) != sha:
                raise ValueError(f"Font {file} is pinned to different bytes by {owners[file]} and {spec['id']}; "
                                 "fonts/ holds one file per name, so rebuild them together")
            owners.setdefault(file, spec["id"])

    write, delete = {}, set()

    def put(path, content):
        if _read_optional(root / path) != content:
            write[path] = content

    for spec in updates.values():
        put(bundle_path(spec["artifact"]), data[spec["artifact"]])
    for edition, spec in family.items():
        if edition in retired or (edition in updates and updates[edition]["artifact"] != spec["artifact"]):
            delete.add(bundle_path(spec["artifact"]))
    for name, content in data.items():
        if name not in REVIEW_METADATA and name not in {s["artifact"] for s in updates.values()}:
            existing = _read_optional(root / bundle_path(name))
            # License texts are reviewed in this repository; a candidate may add, never rewrite them.
            if not name.startswith("fonts/") and existing is not None and existing != content:
                raise ValueError(f"Candidate {name} differs from the reviewed copy in the repository")
            put(bundle_path(name), content)
    old_fonts = {file for spec in family.values() for file in embedded_fonts(spec)}
    # Files the reviewed font manifest still lists remain conversion inputs.
    sources = _read_optional(root / FAMILY / "fonts.json")
    kept = {entry["file"] for entry in _json(sources)["files"]} if sources is not None else set()
    for file in old_fonts - pins.keys() - kept:
        if (root / "fonts" / file).is_file():
            delete.add(f"fonts/{file}")
    review = f"{FAMILY}/reviews/{rid}"
    for name in REVIEW_METADATA:
        put(f"{review}/{name}", receipt_bytes if name == "approved-receipt.json" else data[name])
    reviews_dir = root / FAMILY / "reviews"
    if reviews_dir.is_dir():
        for path in reviews_dir.rglob("*"):
            if path.is_file() and path.relative_to(reviews_dir).parts[0] not in set(new_index.values()):
                delete.add(path.relative_to(root).as_posix())
    # Earlier drafts kept a single receipt at the family root.
    if (root / FAMILY / "approved-receipt.json").is_file():
        delete.add(f"{FAMILY}/approved-receipt.json")
    family_registry = canonical({"editions": [new_family[k] for k in sorted(new_family)]}) + b"\n"
    put(f"{FAMILY}/registry.json", family_registry)
    put("editions.json", canonical({"editions": new_active}) + b"\n")

    def final(path):
        if path in delete:
            return None
        return write[path] if path in write else _read_optional(root / path)

    family_fonts = {file for spec in new_family.values() for file in embedded_fonts(spec)}
    owned = {f"{FAMILY}/registry.json", *(bundle_path(s["artifact"]) for s in new_family.values()),
             *(f"fonts/{file}" for file in family_fonts), *write}
    family_dir = root / FAMILY
    for directory in ("font-licenses", "reviews"):
        if (family_dir / directory).is_dir():
            owned.update(p.relative_to(root).as_posix() for p in (family_dir / directory).rglob("*") if p.is_file())
    if (family_dir / "LICENSE").is_file():
        owned.add(f"{FAMILY}/LICENSE")
    listed = {}
    for path in sorted(owned):
        content = final(path)
        if content is None or path == "editions.json" or path == f"{FAMILY}/bundle-manifest.json":
            continue
        name = path if path.startswith("fonts/") else path[len(FAMILY) + 1:]
        listed[name] = {"sha256": hashlib.sha256(content).hexdigest(), "size": len(content)}
    editions = []
    for edition in sorted(new_family):
        source = data["bundle-manifest.json"] if new_index[edition] == rid else final(
            f"{FAMILY}/reviews/{new_index[edition]}/bundle-manifest.json")
        if source is None:
            raise ValueError(f"Review {new_index[edition]} of {edition} is missing")
        entries = [e for e in _json(source)["editions"] if e["editionId"] == edition]
        if len(entries) != 1:
            raise ValueError(f"Review {new_index[edition]} does not describe {edition}")
        editions.append(entries[0])
    manifest = {"version": 1, "kind": "adopted", "paths": {"fonts/": "../fonts/"},
                "privateEngine": lock, "reviews": dict(sorted(new_index.items())),
                "editions": editions, "files": listed}
    put(f"{FAMILY}/bundle-manifest.json", canonical(manifest) + b"\n")
    return {"write": dict(sorted(write.items())), "delete": sorted(delete)}


def apply_adoption(root, plan):
    """Write the planned bytes atomically, then remove stale files and emptied review folders."""
    root = Path(root)
    for path, content in plan["write"].items():
        target = root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.with_name(target.name + ".partial")
        temporary.write_bytes(content)
        os.replace(temporary, target)
    for path in plan["delete"]:
        (root / path).unlink(missing_ok=True)
    reviews = root / FAMILY / "reviews"
    if reviews.is_dir():
        for directory in sorted((p for p in reviews.rglob("*") if p.is_dir()), reverse=True):
            if not any(directory.iterdir()):
                directory.rmdir()


def verify_adopted(root):
    """Check that the adopted family in fixed-pages/ is complete, self-describing and has no orphans."""
    import fixed_pages as fp
    root = Path(root)
    active_list, active, family, index, manifest = load_family(root)
    family_dir = root / FAMILY
    published = {k for k, spec in active.items() if k.startswith("mikra-") and "artifact" in spec}
    if manifest is None:
        if published or family:
            raise ValueError("Adopted editions have no adopted bundle manifest")
        return {"editions": 0, "files": 0}
    if published != set(family) or any(active[k] != _prefixed(family[k]) for k in family):
        raise ValueError("editions.json and the adopted registry disagree")
    if set(manifest["reviews"]) != set(family) or [e["editionId"] for e in manifest["editions"]] != sorted(family):
        raise ValueError("Adopted bundle manifest does not describe every adopted edition")
    if manifest.get("paths") != {"fonts/": "../fonts/"}:
        raise ValueError("Adopted bundle manifest has an unexpected path layout")
    listed = manifest["files"]
    for name, entry in listed.items():
        if not safe_name(name):
            raise ValueError(f"Unsafe adopted path {name!r}")
        path = root / bundle_path(name)
        if not path.is_file() or {"sha256": file_hash(path), "size": path.stat().st_size} != entry:
            raise ValueError(f"Adopted file differs from the bundle manifest: {name}")
    actual = set()
    for path in family_dir.rglob("*"):
        name = path.relative_to(family_dir).as_posix()
        # Documentation and R031 reference files beside the bundle are not adopted content.
        if path.is_file() and (name.endswith(".json.zst") or name in ("registry.json", "LICENSE")
                               or name.split("/", 1)[0] in ("reviews", "font-licenses")):
            actual.add(name)
    expected = {name for name in listed if not name.startswith("fonts/")}
    if actual != expected:
        raise ValueError(f"Unlisted or missing adopted files: {sorted(actual ^ expected)}")
    fonts = {}
    for spec in family.values():
        fonts.update(embedded_fonts(spec))
    if {f"fonts/{file}": sha for file, sha in fonts.items()} != {
            name: entry["sha256"] for name, entry in listed.items() if name.startswith("fonts/")}:
        raise ValueError("Adopted font listing differs from the editions' font pins")
    by_edition = {e["editionId"]: e for e in manifest["editions"]}
    for edition, rid in manifest["reviews"].items():
        review = family_dir / "reviews" / rid
        receipt = _json((review / "approved-receipt.json").read_bytes())
        if receipt.get("requestId") != rid:
            raise ValueError(f"Review folder {rid} holds a different approval")
        for name in REVIEW_METADATA[1:]:
            if file_hash(review / name) != receipt["files"].get(name):
                raise ValueError(f"Review {rid} metadata differs from its approval: {name}")
        spec = fp.registry_editions(_json((review / "registry.json").read_bytes())).get(edition)
        if spec != family[edition]:
            raise ValueError(f"Adopted {edition} differs from its reviewed registry entry")
        entries = [e for e in _json((review / "bundle-manifest.json").read_bytes())["editions"]
                   if e["editionId"] == edition]
        if entries != [by_edition[edition]] or receipt["files"].get(spec["artifact"]) != entries[0]["sha256"] \
                or listed.get(spec["artifact"], {}).get("sha256") != entries[0]["sha256"]:
            raise ValueError(f"Adopted artifact of {edition} is not the reviewed one")
        if receipt.get("engineCommit") != spec["recipe"]["generator"]:
            raise ValueError(f"Adopted {edition} was built by a different engine than its recipe pins")
    return {"editions": len(family), "files": len(listed)}


def import_reviewed(db_path, registry_path, candidate, request, report_path):
    """Import a reviewed candidate into the release database; persisting it to Git is `persist`."""
    import fixed_pages as fp
    # Refuse before touching the database if the candidate could not be adopted consistently.
    plan_adoption(registry_path.parent, candidate, request)
    current = json.loads(registry_path.read_text("utf-8"))
    additions = json.loads((candidate / "registry.json").read_text("utf-8"))
    existing, updates = fp.registry_editions(current), fp.registry_editions(additions)
    merged = {"editions": list((existing | updates).values())}
    db = sqlite3.connect(db_path.resolve().as_uri() + "?mode=rw", uri=True)
    try:
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("BEGIN IMMEDIATE")
        for edition, expected in request["inputHashes"].items():
            if fp.input_state(db, existing[edition], {})[0] != expected:
                raise ValueError("Library inputs changed while layout review was pending")
        report = fp.sync(db, merged, registry_path.parent, artifact_dir=candidate, font_dir=candidate / "fonts")
        if any(row["needsBuild"] for row in report):
            raise ValueError("Reviewed import left an edition incomplete")
        db.commit()
    except BaseException:
        db.rollback()
        raise
    finally:
        db.close()
    report_path.write_bytes(canonical(report) + b"\n")
    return report


def persist(root, candidate, request):
    """Adopt a reviewed candidate into fixed-pages/ so the change can be committed as is."""
    plan = plan_adoption(root, candidate, request)
    apply_adoption(root, plan)
    verify_adopted(root)
    if plan_adoption(root, candidate, request) != {"write": {}, "delete": []}:
        raise RuntimeError("Adoption is not idempotent")
    return plan


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("prepare")
    for name in ("db", "registry", "plan", "lock", "output"):
        p.add_argument(f"--{name}", required=True, type=Path)
    p.add_argument("--repo", default="Otzaria/SeforimLibrary")
    p.add_argument("--run-id", type=int, default=int(os.environ.get("GITHUB_RUN_ID", "0")))
    p.add_argument("--head-sha", required=True)
    p.add_argument("--library-sha", required=True)
    p = sub.add_parser("publish-input", help="Hand the source snapshot over as a prerelease")
    p.add_argument("--input", type=Path, required=True)
    p.add_argument("--repo", default="Otzaria/SeforimLibrary")
    p = sub.add_parser("withdraw-input", help="Delete the handoff prerelease after adoption")
    p.add_argument("--request", type=Path, required=True)
    p.add_argument("--repo", default="Otzaria/SeforimLibrary")
    p = sub.add_parser("ensure")
    p.add_argument("--request", type=Path, required=True)
    p.add_argument("--input-release", required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--wait-seconds", type=int, default=0)
    p = sub.add_parser("import-reviewed")
    for name in ("db", "registry", "candidate", "request", "report"):
        p.add_argument(f"--{name}", required=True, type=Path)
    p = sub.add_parser("persist", help="Write a reviewed candidate into fixed-pages/ for a commit")
    for name in ("root", "candidate", "request"):
        p.add_argument(f"--{name}", required=True, type=Path)
    p = sub.add_parser("verify-adopted", help="Check the adopted family under fixed-pages/")
    p.add_argument("--root", required=True, type=Path)
    args = parser.parse_args()
    if args.command == "prepare":
        request = prepare(args.db, args.registry, args.plan, args.lock, args.output,
                          args.repo, args.run_id, args.head_sha, args.library_sha)
        with open(os.environ.get("GITHUB_OUTPUT", os.devnull), "a", encoding="utf-8") as out:
            out.write(f"required={'true' if request else 'false'}\n")
            if request:
                out.write(f"request_id={request['requestId']}\n")
    elif args.command == "publish-input":
        request = json.loads((args.input / "request.json").read_text("utf-8"))
        tag = publish_input(args.input, request, args.repo)
        with open(os.environ.get("GITHUB_OUTPUT", os.devnull), "a", encoding="utf-8") as out:
            out.write(f"release={tag}\n")
    elif args.command == "withdraw-input":
        withdraw_input(json.loads(args.request.read_text("utf-8")), args.repo)
    elif args.command == "ensure":
        request = json.loads(args.request.read_text("utf-8"))
        if not ensure(request, args.input_release, args.output, args.wait_seconds):
            parser.exit(PENDING, "Private build/review pending. Resume after approval; no layout was published.\n")
    elif args.command == "import-reviewed":
        import_reviewed(args.db, args.registry, args.candidate,
                        json.loads(args.request.read_text("utf-8")), args.report)
    elif args.command == "persist":
        plan = persist(args.root, args.candidate, json.loads(args.request.read_text("utf-8")))
        print(canonical({"written": sorted(plan["write"]), "deleted": plan["delete"]}).decode("utf-8"))
    else:
        print(canonical(verify_adopted(args.root)).decode("utf-8"))


if __name__ == "__main__":
    main()
