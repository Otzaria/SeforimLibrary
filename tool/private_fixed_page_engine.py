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
# The pinned engine runs from this public repository, which has Actions minutes. Its workflow checks out
# the engine by the commit of the request, keeps the engine out of its logs, and uploads only the approved
# bundle, which is published anyway. RUNNER_TOKEN dispatches it; GH_TOKEN still reads the private tag.
RUNNER_REPO = "Otzaria/build-runner"
RUNNER_WORKFLOWS = {"rebuild": "build.yml", "book": "book.yml"}
RUNNER_APPROVAL = "approve.yml"
RUNNER_BRANCH = "main"
APPROVER = "palmoni5"
SHA = re.compile(r"[0-9a-f]{40}")
HASH = re.compile(r"[0-9a-f]{64}")
# What a request may build, by its mode: the tag of its engine, and its editions. "rebuild" is this family;
# "book" is any other registered edition (book_engines.py).
MODES = {"rebuild": (re.compile(r"engine-[A-Za-z0-9._-]+"), re.compile(r"mikra-[a-z]+-complete")),
         "book": (re.compile(r"books-[A-Za-z0-9._-]+"), re.compile(r"(?!mikra-)[a-z0-9][a-z0-9-]*"))}
PENDING = 75
# The most pages of one edition that may change without a person; the engine uses the same number.
SMALL_CHANGE_PAGES = 10
# What the engine writes for a new layout that passed every automatic check.
CHECKED_LAYOUT = "new-candidate-automated-qa-passed"


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def file_hash(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def request_id(value):
    return hashlib.sha256(canonical({k: v for k, v in value.items() if k != "requestId"})).hexdigest()


def validate_request(value):
    if value.get("protocolVersion") != 1 or value.get("mode") not in MODES:
        raise ValueError("Unsupported private build request")
    engine_ref, edition_id = MODES[value["mode"]]
    if value.get("requestId") != request_id(value):
        raise ValueError("Build request fingerprint mismatch")
    engine, requester, source = value["engine"], value["requester"], value["source"]
    if engine["repo"] != PRIVATE_REPO or not SHA.fullmatch(engine["sha"]):
        raise ValueError("An exact private engine commit is required")
    if not engine_ref.fullmatch(engine["ref"]):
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
        not edition_id.fullmatch(edition) or not HASH.fullmatch(pin)
        for edition, pin in value["inputHashes"].items()
    ):
        raise ValueError("Each requested edition needs its exact input hash")
    return value


def runner_api(endpoint, payload=None, raw=False):
    return api(f"repos/{RUNNER_REPO}/{endpoint}", payload, raw, os.environ.get("RUNNER_TOKEN"))


def api(endpoint, payload=None, raw=False, token=None):
    args = ["gh", "api", endpoint]
    if payload is not None:
        args += ["--method", "POST", "--input", "-"]
    result = subprocess.run(args, input=canonical(payload) if payload is not None else None,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=120,
                            env=os.environ | {"GH_TOKEN": token} if token else None)
    if result.returncode:
        # gh masks authentication; do not print headers, environment or request tokens.
        raise RuntimeError(result.stderr.decode("utf-8", errors="replace").strip())
    if raw:
        return result.stdout
    return json.loads(result.stdout) if result.stdout.strip() else None


ENGINE_KEYS = ("ref", "repo", "sha")


def read_lock(path):
    """private-engine.json: the engine that builds what needs building, and the editions it must lay out again.

    The lock never invalidates an artifact by itself. An edition is rebuilt when its own pinned recipe
    or sources changed, or when `rebuild` names it and its recipe differs from the locked engine's build recipe.
    """
    lock = _json(Path(path).read_bytes())
    if (not isinstance(lock, dict) or not set(ENGINE_KEYS) <= set(lock)
            or set(lock) - {*ENGINE_KEYS, "rebuild"}
            or not all(isinstance(lock[key], str) for key in ENGINE_KEYS)):
        raise ValueError(f"private-engine.json must hold exactly {', '.join(ENGINE_KEYS)} and an optional rebuild")
    rebuild = lock.get("rebuild", [])
    if ("rebuild" in lock and (not isinstance(rebuild, list) or not rebuild
                               or not all(isinstance(edition, str) and edition for edition in rebuild)
                               or len(set(rebuild)) != len(rebuild))):
        raise ValueError("private-engine.json rebuild must be a nonempty array of distinct edition IDs")
    return {key: lock[key] for key in ENGINE_KEYS}, list(rebuild)


def build_recipe(recipe, engine_sha):
    """The recipe of a rebuild by engine_sha: the pinned recipe, produced by that engine.

    Only the producing engine changes: generator, and the +revision of the renderer pin, which names it.
    Every other pin (rules, fonts, renderer release, page size, contract) is the reviewed one.
    """
    import fixed_pages as fp
    rebased = json.loads(json.dumps(recipe))
    rebased["generator"] = engine_sha
    rebased["renderer"] = f"{fp.version_text(fp.renderer_version(recipe['renderer']))}+{engine_sha}"
    return rebased


def build_spec(spec, engine_sha):
    """A registry entry as the engine engine_sha rebuilds it.

    A contract 3 Torah edition moves to contract 4 when it is rebuilt: each whole-Torah book it
    declares is then signed only for its own book of the Torah (mikraot_gedolot.torah_sections), and
    each book of the Prophets only for the chapters its haftarot read (mikraot_gedolot.haftarah_chapters).
    """
    from mikraot_gedolot import haftarah_chapters, torah_sections
    recipe = build_recipe(spec["recipe"], engine_sha)
    scopes = {"torahSections": torah_sections(spec), "chapters": haftarah_chapters(spec)}
    if any(scopes.values()) and recipe.get("contract") in (3, 4):
        recipe["contract"] = 4
        recipe.update({name: value for name, value in scopes.items() if value})
    return {**spec, "recipe": recipe}


def build_editions(registry, plan, engine, rebuild):
    """{edition: registry entry} of the editions to build, each rebased onto the locked engine.

    needsBuild was decided against each edition's own pinned recipe, so a moved lock alone builds nothing.
    """
    import fixed_pages as fp
    specs = fp.registry_editions(registry)
    # Other private engines may be registered independently; this bridge owns only this family.
    family = {k for k in specs if k.startswith("mikra-")}
    required = {r["editionId"] for r in plan if r["needsBuild"] and r["editionId"] in family}
    unknown = set(rebuild) - family
    if unknown:
        raise ValueError(f"private-engine.json rebuild names editions outside the registered family: {sorted(unknown)}")
    for edition in sorted(set(rebuild) - required):
        if specs[edition]["recipe"] == build_spec(specs[edition], engine["sha"])["recipe"]:
            # The same engine may still need to migrate an older input contract.
            print(f"::notice::{edition} was already built by {engine['ref']} with the requested recipe; "
                  "its rebuild entry has no effect")
        else:
            required.add(edition)
    return {edition: build_spec(specs[edition], engine["sha"]) for edition in sorted(required)}


def early_plan(db, registry):
    """The plan the release step will reach, from a fresh database and without writing to it; None if unknown.

    Between generation and that step only LINKER links, the line encoding and generation IDs change. Contract 3
    and 4 sign neither, unless a recipe names link types: any other registry waits for the release step.
    """
    import fixed_pages as fp
    from fixed_page_release_assets import current_states
    specs = {k: v for k, v in fp.registry_editions(registry).items() if k.startswith("mikra-")}
    pins = {edition: fp.release_asset_pin(spec) for edition, spec in specs.items()}
    if None in pins.values() or any(fp.recipe_contract(spec["recipe"]) < 3 or fp.recipe_links(spec["recipe"])
                                    for spec in specs.values()):
        return None
    states = current_states(db, specs)
    if None in states.values():
        return None
    return [{"editionId": edition, "inputHash": state, "needsBuild": state != pins[edition]["inputHash"]}
            for edition, state in states.items()]


def early_request(directory, expected, registry_sha):
    """The request already made from this run's fresh database, if it asks for exactly the same build."""
    try:
        request = validate_request(_json((directory / "request.json").read_bytes()))
        input_digests(directory, request)
    except (OSError, ValueError, KeyError, TypeError) as error:
        print(f"::notice::no reusable early layout request ({type(error).__name__})")
        return None
    if ({k: v for k, v in request.items() if k not in ("source", "requestId")} != expected
            or request["source"]["registrySha256"] != registry_sha):
        print("::warning::the early layout request asked for another build; requesting again")
        return None
    return request


def prepare(db, registry_path, plan_path, lock_path, output, requester_repo, run_id, head_sha, library_sha,
            reuse=None):
    import fixed_pages as fp
    registry = json.loads(registry_path.read_text("utf-8"))
    plan = json.loads(plan_path.read_text("utf-8"))
    engine, rebuild = read_lock(lock_path)
    builds = build_editions(registry, plan, engine, rebuild)
    if not builds:
        return None
    from mikraot_gedolot import export_engine_source, source_connection
    import zstandard
    planned = {r["editionId"]: r["inputHash"] for r in plan}
    specs = fp.registry_editions(registry)
    with source_connection(db) as source:
        cache, inputs = {}, fp.SourceInputs(source)
        for edition in builds:
            if fp.input_state(source, specs[edition], cache, inputs)[0] != planned.get(edition):
                raise ValueError(f"The build plan of {edition} belongs to other inputs than this database")
        required = {edition: fp.input_state(source, spec, cache, inputs)[0] for edition, spec in builds.items()}
    # The engine reads the rebased entries: its candidate recipes and input hashes name the engine that ran.
    handoff = {"editions": [builds.get(spec["id"], spec) for spec in registry["editions"]]}
    handed = canonical(handoff) + b"\n"
    request = {
        "protocolVersion": 1, "mode": "rebuild", "engine": engine, "libraryCommit": library_sha,
        "requester": {"repo": requester_repo, "runId": run_id, "headSha": head_sha},
        "editions": sorted(required), "inputHashes": required,
    }
    # source.db differs in the unsigned rows and the encoding, so its hash cannot match: the signed inputs decide.
    early = early_request(reuse, request, hashlib.sha256(handed).hexdigest()) if reuse is not None else None
    if early is not None:
        if output.exists():
            raise FileExistsError(output)
        reuse.rename(output)
        return early
    output.mkdir(parents=True, exist_ok=False)
    snapshot = output / "source.db"
    export_engine_source(db, handoff, snapshot)
    try:
        with snapshot.open("rb") as src, (output / "source.db.zst").open("wb") as dest:
            zstandard.ZstdCompressor(level=9).copy_stream(src, dest)
    finally:
        snapshot.unlink(missing_ok=True)
    (output / "registry.json").write_bytes(handed)
    request["source"] = {"file": "source.db.zst", "sha256": file_hash(output / "source.db.zst"),
                         "registrySha256": file_hash(output / "registry.json")}
    request["requestId"] = request_id(request)
    validate_request(request)
    (output / "request.json").write_bytes(canonical(request) + b"\n")
    return request


def safe_name(name):
    path = PurePosixPath(name)
    return (not path.is_absolute() and bool(path.parts) and ".." not in path.parts
            and "\\" not in name and ":" not in name and str(path) == name)


def runner_run(run, workflow, *, manual=False):
    """Accept a run of the public runner. The receipt, not the run, names the engine commit it checked out."""
    if (run.get("path", "").split("@")[0] != f".github/workflows/{workflow}"
            or run.get("event") != "workflow_dispatch" or run.get("status") != "completed"
            or run.get("conclusion") != "success" or run.get("head_branch") != RUNNER_BRANCH
            or run.get("head_repository", {}).get("full_name") != RUNNER_REPO):
        raise ValueError("Approval run is not a successful run of the build runner")
    if manual and (run.get("actor", {}).get("login") != APPROVER
                   or run.get("triggering_actor", {}).get("login") != APPROVER):
        raise ValueError("Layout approval was not explicitly dispatched by the approver")


def trusted_run(run, request, workflow, *, repo=PRIVATE_REPO):
    """Accept a run of the engine's own workflow at its pinned tag, as approve-import needs."""
    if (run.get("path", "").split("@")[0] != f".github/workflows/{workflow}"
            or run.get("event") != "workflow_dispatch" or run.get("status") != "completed"
            or run.get("conclusion") != "success" or run.get("head_sha") != request["engine"]["sha"]
            or run.get("head_branch") != request["engine"]["ref"]
            or run.get("head_repository", {}).get("full_name") != repo):
        raise ValueError("Approval run is not a successful pinned engine workflow")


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
    workflow = RUNNER_WORKFLOWS[request["mode"]]
    runner_run(build_run, workflow)
    if approval.get("kind") == "manual-dispatch":
        runner_run(run, RUNNER_APPROVAL, manual=True)
        if approval.get("actor") != APPROVER:
            raise ValueError("Invalid explicit approver")
    elif approval.get("kind") == "unchanged-layout":
        runner_run(run, workflow)
        if receipt["layoutChanged"] is not False or run["id"] != build_run["id"] or run["run_attempt"] != build_run["run_attempt"]:
            raise ValueError("A changed layout requires explicit manual approval")
    elif approval.get("kind") == "small-change":
        # Sealed by its own build: few pages changed since the edition the library publishes. No person saw them.
        runner_run(run, workflow)
        if receipt["layoutChanged"] is not True or run["id"] != build_run["id"] or run["run_attempt"] != build_run["run_attempt"]:
            raise ValueError("Only the build that compared a small change may approve it")
        editions = approval.get("editions")
        if not isinstance(editions, dict) or set(editions) != set(request["editions"]):
            raise ValueError("A small change must be compared in every requested edition")
        for entry in editions.values():
            pages = entry.get("changedPages")
            if (not HASH.fullmatch(entry.get("previousSha256") or "") or not isinstance(pages, list)
                    or len(pages) > SMALL_CHANGE_PAGES or any(type(page) is not int or page < 1 for page in pages)
                    or pages != sorted(set(pages))):
                raise ValueError("Too many pages changed for an automatic approval")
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
    assets = runner_api(f"actions/runs/{run['id']}/artifacts?per_page=100")["artifacts"]
    name = f"approved-fixed-pages-{request['requestId']}-{run['run_attempt']}"
    assets = [a for a in assets if a["name"] == name and not a["expired"]
              and a.get("workflow_run", {}).get("id") == run["id"]]
    if not assets:
        return False
    if len(assets) != 1:
        raise ValueError("Completed approval has no unique approved bundle")
    raw = runner_api(f"actions/artifacts/{assets[0]['id']}/zip", raw=True)
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        info = archive.getinfo("approved-receipt.json")
        if info.file_size > 1024 * 1024:
            raise ValueError("Approval receipt is too large")
        candidate = json.loads(archive.read(info))["candidateReceipt"]
    build_id, attempt = candidate["privateBuildRunId"], candidate["privateBuildRunAttempt"]
    if type(build_id) is not int or build_id < 1 or type(attempt) is not int or attempt < 1:
        raise ValueError("Invalid candidate build identity")
    build_run = (run if (build_id, attempt) == (run["id"], run["run_attempt"]) else
                 runner_api(f"actions/runs/{build_id}/attempts/{attempt}"))
    unpack_approved(raw, request, destination, run=run, build_run=build_run)
    return True


def approve_import(artifact, build_repo, digest, root, output):
    """Approve, as the approver, a candidate that the pinned engine built in the approver's copy of its repository.

    The Actions run of an exact engine commit cannot run other code, and GitHub signs the artifact
    it uploaded. So the build is trusted by its commit and digest wherever it ran, and the approval
    by the person who is signed in to gh and names the digest they reviewed. Writes OUTPUT/candidate
    and OUTPUT/request.json, ready for stage-release, publish-release and persist.
    """
    if build_repo != PRIVATE_REPO and not re.fullmatch(re.escape(APPROVER) + r"/[A-Za-z0-9._-]+", build_repo):
        raise ValueError("The build must run in the engine repository or in the approver's own copy")
    output = Path(output)
    if output.exists():
        raise ValueError("Refusing to overwrite a candidate directory")
    if api("user").get("login") != APPROVER:
        raise ValueError(f"Only {APPROVER} may approve a layout; sign in to gh as {APPROVER}")
    with zipfile.ZipFile(artifact) as archive:
        names = archive.namelist()
        if len(set(names)) != len(names) or any(not safe_name(n) for n in names):
            raise ValueError("Unsafe or duplicate candidate path")
        if sum(i.file_size for i in archive.infolist()) > 1024 ** 3:
            raise ValueError("Candidate bundle exceeds one GiB")
        data = {name: archive.read(name) for name in names}
    metadata = {"request.json", "candidate-receipt.json", "build-result.json"}
    files = {name.removeprefix("candidate/"): content for name, content in data.items() if name not in metadata}
    if not metadata <= set(data) or any(not name.startswith("candidate/") for name in set(data) - metadata):
        raise ValueError("The artifact is not a review candidate of the engine")
    request = validate_request(_json(data["request.json"]))
    candidate, engine = _json(data["candidate-receipt.json"]), request["engine"]
    if hashlib.sha256(canonical(candidate)).hexdigest() != digest:
        raise ValueError("The approved digest is not that of this candidate")
    if (candidate.get("files") != {name: hashlib.sha256(content).hexdigest() for name, content in files.items()}
            or candidate.get("buildResultSha256") != hashlib.sha256(data["build-result.json"]).hexdigest()):
        raise ValueError("Candidate changed after its receipt was made")
    result = _json(data["build-result.json"])
    if (result.get("status") != "candidate-ready" or result.get("requestId") != request["requestId"]
            or len(result.get("books", [])) != len(request["editions"])
            or any(book.get("qaStatus") != CHECKED_LAYOUT for book in result["books"])):
        raise ValueError("The candidate did not pass the automatic checks")
    if api(f"repos/{engine['repo']}/commits/{engine['ref']}")["sha"] != engine["sha"]:
        raise ValueError("Private engine tag moved from its reviewed commit")
    run_id, attempt = candidate.get("privateBuildRunId"), candidate.get("privateBuildRunAttempt")
    if type(run_id) is not int or run_id < 1 or type(attempt) is not int or attempt < 1:
        raise ValueError("Invalid candidate build identity")
    run = api(f"repos/{build_repo}/actions/runs/{run_id}/attempts/{attempt}")
    trusted_run(run, request, WORKFLOW, repo=build_repo)
    uploaded = api(f"repos/{build_repo}/actions/runs/{run_id}/artifacts?per_page=100")["artifacts"]
    if "sha256:" + file_hash(artifact) not in {a.get("digest") for a in uploaded
                                               if a["name"].startswith("candidate-fixed-pages-")}:
        raise ValueError("The artifact is not the one that this build uploaded")
    receipt = {"protocolVersion": 2, "requestId": request["requestId"], "engineCommit": engine["sha"],
               "libraryCommit": request["libraryCommit"], "inputHashes": request["inputHashes"],
               "candidateReceipt": candidate, "candidateDigest": digest, "files": candidate["files"],
               "layoutChanged": result.get("requiresApproval"),
               "approval": {"kind": "manual-import", "actor": APPROVER, "buildRepo": build_repo,
                            "buildRunId": run_id, "buildRunAttempt": attempt}}
    if type(receipt["layoutChanged"]) is not bool or any(
            candidate.get(key) != receipt[key] for key in ("requestId", "engineCommit", "libraryCommit", "inputHashes")):
        raise ValueError("Approval belongs to different inputs, engine or candidate digest")
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent) as temporary:
        staging = Path(temporary) / "import"
        for name, content in files.items():
            target = staging / "candidate" / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content)
        (staging / "candidate/approved-receipt.json").write_bytes(canonical(receipt) + b"\n")
        (staging / "request.json").write_bytes(data["request.json"])
        plan_adoption(root, staging / "candidate", request)
        staging.rename(output)
    return receipt


def ensure(request, input_release, destination, wait_seconds=0):
    validate_request(request)
    if input_release != input_tag(request):
        raise ValueError("The private build may only read this request's own input release")
    repo, pin = request["engine"]["repo"], request["engine"]["sha"]
    tag, workflow = request["engine"]["ref"], RUNNER_WORKFLOWS[request["mode"]]
    commit = api(f"repos/{repo}/commits/{tag}")["sha"]
    if commit != pin:
        raise ValueError("Private engine tag moved from its reviewed commit")
    deadline, dispatched, failed = time.monotonic() + wait_seconds, False, set()
    while True:
        approvals = runner_api(f"actions/workflows/{RUNNER_APPROVAL}/runs?event=workflow_dispatch&per_page=100")["workflow_runs"]
        for approval in approvals:
            if (approval["display_title"] != f"approve {request['requestId']}"
                    or approval["status"] != "completed"
                    or approval["conclusion"] != "success"):
                continue
            run = runner_api(f"actions/runs/{approval['id']}")
            runner_run(run, RUNNER_APPROVAL, manual=True)
            if _approved_artifact(run, request, destination):
                return True
        runs = runner_api(f"actions/workflows/{workflow}/runs?event=workflow_dispatch&per_page=100")["workflow_runs"]
        matching = [r for r in runs if r["display_title"] == f"build {request['requestId']}" and r["id"] not in failed]
        if matching and not dispatched and matching[0]["status"] == "completed" and matching[0]["conclusion"] != "success":
            # It failed before this call: a rerun of the release asks again, once.
            failed, matching = {r["id"] for r in matching}, []
        if matching:
            run = matching[0]
            if run["status"] == "completed":
                if run["conclusion"] != "success":
                    raise RuntimeError(f"Private build failed: {run['html_url']}")
                run = runner_api(f"actions/runs/{run['id']}")
                runner_run(run, workflow)
                if _approved_artifact(run, request, destination):
                    return True
            print(f"Private build or layout review is pending: {run['html_url']}", flush=True)
        elif not dispatched:
            runner_api(f"actions/workflows/{workflow}/dispatches", {
                "ref": RUNNER_BRANCH, "inputs": {"request_id": request["requestId"],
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
# Adopted artifacts are assets of immutable releases here, pinned by SHA-256 in editions.json.
EDITIONS_REPO = "Otzaria/tzurat-hadaf-editions"
# The first release reproduced R031 with engine-r031-v2 before this pipeline ran; it has no approval receipt.
SEED_ORIGIN = "frozen-r031-seed"
SEED_ENGINE = {"ref": "engine-r031-v2", "repo": PRIVATE_REPO, "sha": "d11026be8a46417d1a96e1cc001aa3e02a6d7c55"}
SEED_EVIDENCE = "mikraot-gedolot/docs/r031-reproduction.json"
SEED_METADATA = ("origin.json", "bundle-manifest.json", "registry.json")
SEED_CHECKED = ("pagesSha256", "payloadSequenceSha256", "pageCount", "inputSha256")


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


def release_tag(request):
    """The immutable editions release that carries the artifacts of one reviewed request."""
    return f"{FAMILY}-{request['requestId']}"


def decoded_digest(stream):
    """SHA-256 and size of the JSON inside a .json.zst artifact, bounded as the importer reads it."""
    import fixed_pages as fp
    import zstandard
    hasher, size = hashlib.sha256(), 0
    with zstandard.ZstdDecompressor(max_window_size=128 * 1024 * 1024).stream_reader(stream) as reader:
        while block := reader.read(1024 * 1024):
            size += len(block)
            if size > fp.MAX_ARTIFACT_BYTES:
                raise ValueError(f"An edition artifact exceeds {fp.MAX_ARTIFACT_BYTES} decoded bytes")
            hasher.update(block)
    return hasher.hexdigest(), size


def release_pin(tag, edition, data, entry):
    """editions.json's pin of one reviewed artifact, as an asset of the editions release `tag`."""
    decoded, _ = decoded_digest(io.BytesIO(data))
    if entry.get("decodedSha256", decoded) != decoded:
        raise ValueError(f"Bundle manifest of {edition} records a different decoded artifact")
    return {"repo": EDITIONS_REPO, "tag": tag, "name": f"{edition}.json.zst",
            "sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data),
            "decodedSha256": decoded, "inputHash": entry["inputHash"]}


def reviewed_part(spec):
    """Edition identity covered by artifact provenance; only active UI metadata may change independently."""
    return {key: value for key, value in spec.items() if key != "presentation"}


def with_declared_presentation(spec, active):
    """Use the current registry's UI metadata, including its removal, rather than a stale candidate's."""
    if active is None:
        return dict(spec)
    result = reviewed_part(spec)
    if "presentation" in active:
        result["presentation"] = active["presentation"]
    return result


def adopted_spec(spec, pin):
    """A reviewed registry entry as editions.json publishes it: pinned to a release asset, not to a path."""
    adopted = {k: v for k, v in spec.items() if k != "artifact"}
    adopted["releaseAsset"] = pin
    return adopted


def release_manifest(tag, origin, pins, page_counts, others):
    """manifest.json of an editions release: every asset with its exact bytes, and where it came from."""
    return {"version": 1, "family": FAMILY, "repo": EDITIONS_REPO, "tag": tag, "origin": origin,
            "editions": [{"editionId": edition, "pageCount": page_counts[edition],
                          **{k: pin[k] for k in ("name", "sha256", "bytes", "decodedSha256", "inputHash")}}
                         for edition, pin in sorted(pins.items())],
            "files": {name: {"sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)}
                      for name, data in sorted(others.items())}}


def seed_origin(tag, files):
    """The fixed provenance record of the first release, which reproduced R031 outside this pipeline."""
    return {"origin": SEED_ORIGIN, "release": {"repo": EDITIONS_REPO, "tag": tag}, "engine": SEED_ENGINE,
            "evidence": {"approvedReference": f"{FAMILY}/approved-r031.json",
                         "checked": list(SEED_CHECKED), "privateRepo": PRIVATE_REPO, "reproduction": SEED_EVIDENCE},
            "files": files}


def _read_optional(path):
    return path.read_bytes() if path.is_file() else None


def _put(root, write, path, content):
    if _read_optional(root / path) != content:
        write[path] = content


def load_family(root):
    """The adopted family registry, its review index and the active registry under fixed-pages/."""
    import fixed_pages as fp
    family_dir = root / FAMILY
    active_list = _json((root / "editions.json").read_bytes())
    active = fp.registry_editions(active_list)
    fp.check_groups(active)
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


def _put_bundle_files(root, write, data, skip):
    """Fonts, LICENSE and font licenses of a bundle; reviewed license texts are never rewritten."""
    for name, content in data.items():
        if name in skip:
            continue
        existing = _read_optional(root / bundle_path(name))
        if not name.startswith("fonts/") and existing is not None and existing != content:
            raise ValueError(f"Candidate {name} differs from the reviewed copy in the repository")
        _put(root, write, bundle_path(name), content)


def _complete_family(root, write, delete, family, new_family, new_index, new_active, lock):
    """Font store, review pruning, both registries and the adopted manifest, after the editions changed."""
    import fixed_pages as fp
    fp.check_groups(fp.registry_editions({"editions": new_active}))
    # One file per font name in the shared store: every edition must agree on its bytes.
    pins, owners = {}, {}
    for spec in new_active:
        for file, sha in embedded_fonts(spec).items():
            if pins.setdefault(file, sha) != sha:
                raise ValueError(f"Font {file} is pinned to different bytes by {owners[file]} and {spec['id']}; "
                                 "fonts/ holds one file per name, so rebuild them together")
            owners.setdefault(file, spec["id"])
    old_fonts = {file for spec in family.values() for file in embedded_fonts(spec)}
    # Files the reviewed font manifest still lists remain conversion inputs.
    sources = _read_optional(root / FAMILY / "fonts.json")
    kept = {entry["file"] for entry in _json(sources)["files"]} if sources is not None else set()
    for file in old_fonts - pins.keys() - kept:
        if (root / "fonts" / file).is_file():
            delete.add(f"fonts/{file}")
    reviews_dir = root / FAMILY / "reviews"
    if reviews_dir.is_dir():
        for path in reviews_dir.rglob("*"):
            if path.is_file() and path.relative_to(reviews_dir).parts[0] not in set(new_index.values()):
                delete.add(path.relative_to(root).as_posix())
    # Earlier drafts kept a single receipt at the family root.
    if (root / FAMILY / "approved-receipt.json").is_file():
        delete.add(f"{FAMILY}/approved-receipt.json")
    family_registry = canonical({"editions": [new_family[k] for k in sorted(new_family)]}) + b"\n"
    _put(root, write, f"{FAMILY}/registry.json", family_registry)
    _put(root, write, "editions.json", canonical({"editions": new_active}) + b"\n")

    def final(path):
        if path in delete:
            return None
        return write[path] if path in write else _read_optional(root / path)

    family_fonts = {file for spec in new_family.values() for file in embedded_fonts(spec)}
    owned = {f"{FAMILY}/registry.json", *(f"fonts/{file}" for file in family_fonts), *write}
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
        source = final(f"{FAMILY}/reviews/{new_index[edition]}/bundle-manifest.json")
        if source is None:
            raise ValueError(f"Review {new_index[edition]} of {edition} is missing")
        entries = [e for e in _json(source)["editions"] if e["editionId"] == edition]
        if len(entries) != 1:
            raise ValueError(f"Review {new_index[edition]} does not describe {edition}")
        editions.append(entries[0])
    manifest = {"version": 1, "kind": "adopted", "paths": {"fonts/": "../fonts/"},
                "privateEngine": lock, "reviews": dict(sorted(new_index.items())),
                "editions": editions, "files": listed}
    _put(root, write, f"{FAMILY}/bundle-manifest.json", canonical(manifest) + b"\n")


def check_small_change(receipt, active, pins):
    """A small change was measured from one published edition, so it may replace only that edition."""
    approval = receipt.get("approval", {})
    if approval.get("kind") != "small-change":
        return
    for edition, entry in approval["editions"].items():
        published = active.get(edition, {}).get("releaseAsset")
        # An edition that already pins this candidate was adopted by an earlier run.
        if published != pins[edition] and (published is None or published["sha256"] != entry["previousSha256"]):
            raise ValueError(f"The small change of {edition} was compared with another edition than the published one")


def _adoption(root, candidate, request):
    """The exact fixed-pages/ changes that adopt a reviewed candidate, and its release assets."""
    import fixed_pages as fp
    root = Path(root)
    receipt, receipt_bytes, data, reviewed = read_reviewed(Path(candidate), request)
    lock, _ = read_lock(root / "private-engine.json")
    if lock != request["engine"]:
        raise ValueError("private-engine.json no longer pins the engine that built this candidate")
    active_list, active, family, index, _ = load_family(root)
    rid, tag = request["requestId"], release_tag(request)
    entries = {e["editionId"]: e for e in _json(data["bundle-manifest.json"])["editions"]}
    pins = {edition: release_pin(tag, edition, data[spec["artifact"]], entries[edition])
            for edition, spec in reviewed.items()}
    updates = {edition: adopted_spec(spec, pins[edition]) for edition, spec in reviewed.items()}
    for edition, spec in active.items():
        if not edition.startswith("mikra-") or edition in updates:
            continue
        if edition in family:
            if reviewed_part(spec) != reviewed_part(family[edition]):
                raise ValueError(f"editions.json and the adopted registry disagree on {edition}")
        elif "artifact" in spec or "releaseAsset" in spec:
            raise ValueError(f"editions.json publishes {edition} without reviewed provenance")
    for edition, spec in updates.items():
        registered = active.get(edition)
        # The candidate is the registered entry rebuilt by the request's engine, and nothing else.
        if registered is not None and (build_spec(registered, request["engine"]["sha"])["recipe"] != spec["recipe"]
                                       or registered.get("books") != spec["books"]):
            raise ValueError(f"Registry entry of {edition} changed after its build was requested")
    check_small_change(receipt, active, pins)
    if set(index) != set(family):
        raise ValueError("The adopted bundle manifest does not index every adopted edition")
    retired = set(family) - set(active) - set(updates)
    new_family = {k: v for k, v in family.items() if k not in retired} | {
        k: reviewed_part(v) for k, v in updates.items()}
    new_index = {k: v for k, v in index.items() if k in new_family and k not in updates} | {k: rid for k in updates}
    declared = {k: with_declared_presentation(v, active.get(k)) for k, v in updates.items()}
    new_active = [declared.get(spec["id"], spec) for spec in active_list["editions"]]
    new_active += [declared[k] for k in sorted(set(updates) - set(active))]
    fp.registry_editions({"editions": new_active})

    write, delete = {}, set()
    artifacts = {spec["artifact"] for spec in reviewed.values()}
    _put_bundle_files(root, write, data, set(REVIEW_METADATA) | artifacts)
    review = f"{FAMILY}/reviews/{rid}"
    for name in REVIEW_METADATA:
        _put(root, write, f"{review}/{name}", receipt_bytes if name == "approved-receipt.json" else data[name])
    _complete_family(root, write, delete, family, new_family, new_index, new_active, lock)
    plan = {"write": dict(sorted(write.items())), "delete": sorted(delete)}
    origin = {"kind": "reviewed-request", "requestId": rid, "engine": request["engine"],
              "approvalReceiptSha256": hashlib.sha256(receipt_bytes).hexdigest()}
    assets = {pins[e]["name"]: data[spec["artifact"]] for e, spec in reviewed.items()}
    license = _read_optional(root / FAMILY / "LICENSE")
    others = {"LICENSE": license} if license is not None else {}
    manifest = release_manifest(tag, origin, pins, {e: entries[e]["pageCount"] for e in pins}, others)
    return plan, {"tag": tag, "assets": assets | others, "manifest": manifest}


def plan_adoption(root, candidate, request):
    """Compute, without writing, the exact fixed-pages/ changes that adopt a reviewed candidate.

    Returns {"write": {path: bytes}, "delete": [path]} with paths relative to fixed-pages/.
    Artifacts are not written: editions.json pins them as assets of release_tag(request).
    Applying the same candidate twice yields an empty plan.
    """
    return _adoption(root, candidate, request)[0]


def write_release(output, assets, manifest):
    """The exact files of one editions release, ready for publish-release."""
    output = Path(output)
    output.mkdir(parents=True, exist_ok=False)
    for name, data in assets.items():
        if isinstance(data, Path):
            shutil.copyfile(data, output / name)
        else:
            (output / name).write_bytes(data)
    (output / "manifest.json").write_bytes(canonical(manifest) + b"\n")
    return output


def stage_release(root, candidate, request, output):
    """Stage the release that must exist, unchanged, before the adoption PR pins its assets."""
    _, release = _adoption(root, candidate, request)
    write_release(output, release["assets"], release["manifest"])
    return release["tag"]


def _editions_release(repo, tag):
    try:
        return api(f"repos/{repo}/releases/tags/{tag}")
    except RuntimeError as error:
        if "HTTP 404" not in str(error) and "Not Found" not in str(error):
            raise
    # A draft release has no tag yet; only the release list shows it.
    for release in api(f"repos/{repo}/releases?per_page=100"):
        if release.get("tag_name") == tag and release.get("draft"):
            return release
    return None


def publish_release(staging, repo, tag):
    """Publish a staged editions release once, as a draft completed and then made final.

    A rerun reuses an identical release and completes its draft; a differing or extra asset stops it.
    """
    staging = Path(staging)
    paths = sorted(staging.iterdir())
    if any(not path.is_file() for path in paths):
        raise ValueError("A staged editions release holds only files")
    expected = {path.name: "sha256:" + file_hash(path) for path in paths}
    manifest = _json((staging / "manifest.json").read_bytes()) if "manifest.json" in expected else {}
    if manifest.get("repo") != repo or manifest.get("tag") != tag:
        raise ValueError("The staged release manifest names a different repository or tag")
    listed = {e["name"] for e in manifest["editions"]} | set(manifest["files"]) | {"manifest.json"}
    if listed != set(expected):
        raise ValueError("The staged release does not hold exactly the files its manifest lists")
    release = _editions_release(repo, tag)
    if release is None:
        subprocess.run(["gh", "release", "create", tag, "--repo", repo, "--draft", "--title", tag,
                        "--notes", "Reviewed fixed-page layouts. Otzaria/SeforimLibrary pins every asset by SHA-256 "
                                   "in fixed-pages/editions.json; never edit or replace them."],
                       check=True, stdout=subprocess.DEVNULL, timeout=120)
        # The release list can lag a fresh draft for a few seconds.
        for delay in (0, 2, 5, 10, 20):
            time.sleep(delay)
            release = _editions_release(repo, tag)
            if release is not None:
                break
        else:
            raise RuntimeError(f"Release {tag} was not created")
    if release.get("prerelease"):
        raise ValueError(f"Release {tag} is a prerelease, not an editions release")
    assets = {a["name"]: a.get("digest") for a in release.get("assets", [])}
    if set(assets) - set(expected):
        raise ValueError(f"Release {tag} holds unexpected assets")
    for name, digest in assets.items():
        if digest is not None and digest != expected[name]:
            raise ValueError(f"Release {tag} asset {name} differs from the staged one")
    missing = [str(staging / name) for name in expected if name not in assets]
    if missing and not release.get("draft"):
        raise ValueError(f"Published release {tag} lacks assets; it cannot be completed in place")
    if missing:
        subprocess.run(["gh", "release", "upload", tag, "--repo", repo, *missing],
                       check=True, stdout=subprocess.DEVNULL, timeout=3600)
    if release.get("draft"):
        subprocess.run(["gh", "release", "edit", tag, "--repo", repo, "--draft=false"],
                       check=True, stdout=subprocess.DEVNULL, timeout=120)
    final = _editions_release(repo, tag)
    if (final is None or final.get("draft") or final.get("prerelease")
            or {a["name"]: a.get("digest") for a in final.get("assets", [])} != expected):
        raise ValueError(f"Release {tag} does not hold exactly the staged assets")
    return tag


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


def approved_r031(root, edition):
    """The approved-r031.json record of one edition."""
    baseline = _json((Path(root) / FAMILY / "approved-r031.json").read_bytes())
    records = [b for b in baseline["books"].values() if b.get("editionId") == edition]
    if len(records) != 1:
        raise ValueError(f"approved-r031.json does not describe {edition}")
    return records[0]


def _check_r031(root, edition, spec, entry):
    """A frozen seed is accepted only for the exact approved R031 pages, recipe and engine."""
    approved = approved_r031(root, edition)
    if entry.get("historicalR031") is not True or any(entry.get(k) != approved[k] for k in SEED_CHECKED):
        raise ValueError(f"The frozen R031 seed of {edition} does not reproduce approved-r031.json")
    recipe = spec["recipe"]
    fonts = _read_optional(Path(root) / FAMILY / "fonts.json")
    compose = _json(fonts).get("composeFonts") if fonts is not None else None
    if (recipe.get("generator") != SEED_ENGINE["sha"] or recipe.get("fonts") != approved["fontPins"]
            or recipe.get("composeFonts") != compose
            or recipe.get("rules") != {"approvedTypographySha256": approved["approvedTypographySha256"]}
            or sorted(spec["books"]) != sorted(approved["books"])):
        raise ValueError(f"The frozen R031 seed of {edition} has a recipe other than the approved one")


def _seed_review(root, review, edition, spec):
    """The reviewed registry entry and bundle manifest entry of an edition the frozen R031 seed adopted."""
    import fixed_pages as fp
    if sorted(p.name for p in review.iterdir()) != sorted(SEED_METADATA):
        raise ValueError("The frozen R031 seed folder holds unexpected files")
    files = {name: file_hash(review / name) for name in SEED_METADATA[1:]}
    origin = _json((review / "origin.json").read_bytes())
    tag = origin.get("release", {}).get("tag") if isinstance(origin.get("release"), dict) else None
    if not isinstance(tag, str) or origin != seed_origin(tag, files) or spec["releaseAsset"]["tag"] != tag:
        raise ValueError("The frozen R031 seed record is not the expected one")
    manifest = _json((review / "bundle-manifest.json").read_bytes())
    if manifest.get("engineCommit") != SEED_ENGINE["sha"]:
        raise ValueError("The frozen R031 seed was built by a different engine")
    entries = [e for e in manifest["editions"] if e["editionId"] == edition]
    reviewed = fp.registry_editions(_json((review / "registry.json").read_bytes())).get(edition)
    if len(entries) != 1 or reviewed is None:
        raise ValueError(f"The frozen R031 seed does not describe {edition}")
    if manifest.get("files", {}).get(entries[0]["artifact"], {}).get("sha256") != entries[0]["sha256"]:
        raise ValueError(f"The frozen R031 seed manifest lists another artifact for {edition}")
    _check_r031(root, edition, spec, entries[0])
    return reviewed, entries[0]


def verify_adopted(root):
    """Check that the adopted family in fixed-pages/ is complete, self-describing and has no orphans."""
    import fixed_pages as fp
    root = Path(root)
    active_list, active, family, index, manifest = load_family(root)
    family_dir = root / FAMILY
    published = {k for k, spec in active.items()
                 if k.startswith("mikra-") and ("artifact" in spec or "releaseAsset" in spec)}
    if manifest is None:
        if published or family:
            raise ValueError("Adopted editions have no adopted bundle manifest")
        return {"editions": 0, "files": 0}
    if published != set(family) or any(
            reviewed_part(active[k]) != reviewed_part(family[k]) for k in family):
        raise ValueError("editions.json and the adopted registry disagree")
    for edition, spec in family.items():
        if "artifact" in spec or fp.release_asset_pin(spec) is None:
            raise ValueError(f"Adopted {edition} must be pinned to a release asset, not stored in the tree")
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
        # An artifact in the tree is always an orphan: editions.json pins release assets.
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
        spec = family[edition]
        pin = spec["releaseAsset"]
        review = family_dir / "reviews" / rid
        if rid == SEED_ORIGIN:
            reviewed, entry = _seed_review(root, review, edition, spec)
        else:
            receipt = _json((review / "approved-receipt.json").read_bytes())
            if receipt.get("requestId") != rid:
                raise ValueError(f"Review folder {rid} holds a different approval")
            for name in REVIEW_METADATA[1:]:
                if file_hash(review / name) != receipt["files"].get(name):
                    raise ValueError(f"Review {rid} metadata differs from its approval: {name}")
            reviewed = fp.registry_editions(_json((review / "registry.json").read_bytes())).get(edition)
            entries = [e for e in _json((review / "bundle-manifest.json").read_bytes())["editions"]
                       if e["editionId"] == edition]
            if reviewed is None or len(entries) != 1:
                raise ValueError(f"Review {rid} does not describe {edition}")
            entry = entries[0]
            if receipt["files"].get(reviewed["artifact"]) != entry["sha256"]:
                raise ValueError(f"Adopted artifact of {edition} is not the reviewed one")
            if receipt.get("engineCommit") != spec["recipe"]["generator"]:
                raise ValueError(f"Adopted {edition} was built by a different engine than its recipe pins")
            if pin["tag"] != f"{FAMILY}-{rid}":
                raise ValueError(f"Adopted {edition} is pinned to another release than its review's")
        if adopted_spec(reviewed_part(reviewed), pin) != spec:
            raise ValueError(f"Adopted {edition} differs from its reviewed registry entry")
        if (entry != by_edition[edition] or pin["repo"] != EDITIONS_REPO or pin["name"] != reviewed["artifact"]
                or entry.get("artifact") != reviewed["artifact"] or pin["sha256"] != entry["sha256"]
                or pin["bytes"] != entry["size"] or pin["inputHash"] != entry["inputHash"]
                or entry.get("decodedSha256", pin["decodedSha256"]) != pin["decodedSha256"]):
            raise ValueError(f"Release asset pin of {edition} is not the reviewed artifact")
    return {"editions": len(family), "files": len(listed)}


def check_release_asset(path, edition, entry):
    """Decode one artifact and check the identity, inputs and page sequence its manifest entry records."""
    import fixed_pages as fp
    with Path(path).open("rb") as stream:
        decoded, size = decoded_digest(stream)
    if decoded != entry["decodedSha256"] or size != entry.get("decodedSize", size):
        raise ValueError(f"Decoded artifact of {edition} differs from its manifest")
    artifact, _ = fp.read_artifact(Path(path), None, decoded)
    pages = artifact.get("pages")
    if (artifact.get("editionId") != edition or artifact.get("inputHash") != entry["inputHash"]
            or artifact.get("formatVersion", fp.DEFAULT_FORMAT) != entry.get("formatVersion", fp.DEFAULT_FORMAT)
            or not isinstance(pages, list)
            or len(pages) != entry["pageCount"]):
        raise ValueError(f"Artifact of {edition} has another identity, input or page count")
    if "artifactPayloadSequenceSha256" in entry:
        sequence = hashlib.sha256()
        for ordinal, record in enumerate(pages):
            payload = record["payload"]
            sequence.update(fp.canonical([payload["tract"], payload["page"], ordinal,
                                          fp.digest(fp.canonical(payload))]).encode() + b"\n")
        if sequence.hexdigest() != entry["artifactPayloadSequenceSha256"]:
            raise ValueError(f"Page sequence of {edition} differs from its manifest")


def verify_release(root, assets):
    """Check downloaded release assets against the pins and reviewed manifests in fixed-pages/."""
    import fixed_pages as fp
    root = Path(root)
    verify_adopted(root)
    _, _, family, _, manifest = load_family(root)
    by_edition = {e["editionId"]: e for e in manifest["editions"]} if manifest else {}
    for edition, spec in sorted(family.items()):
        pin = fp.release_asset_pin(spec)
        path = Path(assets) / pin["name"]
        if not path.is_file() or path.stat().st_size != pin["bytes"] or file_hash(path) != pin["sha256"]:
            raise ValueError(f"Release asset {pin['name']} is missing or differs from its pin")
        check_release_asset(path, edition, by_edition[edition])
    return {"editions": len(family)}


def seed_frozen(root, bundle, tag, output):
    """Adopt the converted R031 bundle as the family's first editions release, with its own provenance.

    No approval receipt exists for it: the frozen pages were reproduced by engine-r031-v2 outside this
    pipeline. The seed record binds every edition to approved-r031.json and to that evidence instead.
    """
    import fixed_pages as fp
    root, bundle = Path(root), Path(bundle)
    if not fp.RELEASE_TAG.fullmatch(tag):
        raise ValueError(f"Invalid release tag {tag!r}")
    # The seed is bound to SEED_ENGINE through its manifest and recipes, whichever engine the lock selects now.
    lock, _ = read_lock(root / "private-engine.json")
    manifest_bytes = (bundle / "bundle-manifest.json").read_bytes()
    registry_bytes = (bundle / "registry.json").read_bytes()
    manifest = _json(manifest_bytes)
    listed = manifest.get("files", {})
    present = {p.relative_to(bundle).as_posix() for p in bundle.rglob("*") if p.is_file()}
    if present != set(listed) | {"bundle-manifest.json"}:
        raise ValueError("The seed bundle does not hold exactly the files its manifest lists")
    for name, entry in listed.items():
        if not safe_name(name) or {"sha256": file_hash(bundle / name), "size": (bundle / name).stat().st_size} != entry:
            raise ValueError(f"Seed bundle file differs from its manifest: {name}")
    if manifest.get("version") != 1 or manifest.get("engineCommit") != SEED_ENGINE["sha"]:
        raise ValueError("The seed bundle was not built by the R031 engine")
    reviewed = fp.registry_editions(_json(registry_bytes))
    active_list, active, family, index, _ = load_family(root)
    # A family that is still only the frozen seed may be re-encoded into a new release, e.g. a newer format.
    reseed = bool(family)
    if reseed:
        if set(index.values()) != {SEED_ORIGIN} or set(index) != set(family):
            raise ValueError("Only a family that is still the frozen R031 seed can be seeded again")
        if any(spec["releaseAsset"]["tag"] == tag for spec in family.values()):
            raise ValueError(f"The frozen R031 seed is already pinned to {tag}; a new seed needs a new release")
    entries = {e["editionId"]: e for e in manifest["editions"]}
    if set(reviewed) != {k for k in active if k.startswith("mikra-")} or set(entries) != set(reviewed):
        raise ValueError("The seed bundle and editions.json declare different editions")
    updates, assets = {}, {}
    for edition, spec in reviewed.items():
        declared, entry = active[edition], entries[edition]
        name = f"{edition}.json.zst"
        if reseed:
            if edition not in family:
                raise ValueError(f"{edition} is not part of the frozen R031 seed")
            # The new declaration must equal the new seed apart from the asset pins it replaces.
            declared = {k: v for k, v in declared.items() if k not in ("releaseAsset", "productionReceipt")}
            if spec.get("productionReceipt") != family[edition].get("productionReceipt"):
                raise ValueError(f"The new seed of {edition} has another production receipt")
        if "artifact" in declared or "releaseAsset" in declared:
            raise ValueError(f"{edition} is already published")
        declaration = {k: v for k, v in spec.items() if k not in ("artifact", "productionReceipt")}
        if reviewed_part(declaration) != reviewed_part(declared):
            raise ValueError(f"The seed registry entry of {edition} differs from its declaration")
        if spec["artifact"] != name or entry.get("artifact") != name or listed[name]["sha256"] != entry["sha256"] \
                or listed[name]["size"] != entry["size"]:
            raise ValueError(f"The seed manifest of {edition} lists another artifact")
        _check_r031(root, edition, spec, entry)
        check_release_asset(bundle / name, edition, entry)
        pin = {"repo": EDITIONS_REPO, "tag": tag, "name": name, "sha256": entry["sha256"], "bytes": entry["size"],
               "decodedSha256": entry["decodedSha256"], "inputHash": entry["inputHash"]}
        updates[edition] = adopted_spec(reviewed_part(spec), pin)
        assets[name] = bundle / name

    write, delete = {}, set()
    data = {name: (bundle / name).read_bytes() for name in listed
            if name == "LICENSE" or name.startswith(("fonts/", "font-licenses/"))}
    _put_bundle_files(root, write, data, set())
    review = f"{FAMILY}/reviews/{SEED_ORIGIN}"
    _put(root, write, f"{review}/bundle-manifest.json", manifest_bytes)
    _put(root, write, f"{review}/registry.json", registry_bytes)
    files = {"bundle-manifest.json": hashlib.sha256(manifest_bytes).hexdigest(),
             "registry.json": hashlib.sha256(registry_bytes).hexdigest()}
    _put(root, write, f"{review}/origin.json", canonical(seed_origin(tag, files)) + b"\n")
    declared = {k: with_declared_presentation(v, active[k]) for k, v in updates.items()}
    new_active = [declared.get(spec["id"], spec) for spec in active_list["editions"]]
    _complete_family(root, write, delete, family, updates, {k: SEED_ORIGIN for k in updates}, new_active, lock)
    origin = {"kind": SEED_ORIGIN, "engine": SEED_ENGINE, "evidence": seed_origin(tag, files)["evidence"]}
    pins = {edition: spec["releaseAsset"] for edition, spec in updates.items()}
    release = release_manifest(tag, origin, pins, {e: entries[e]["pageCount"] for e in pins},
                               {"LICENSE": (root / FAMILY / "LICENSE").read_bytes()})
    write_release(output, assets | {"LICENSE": (root / FAMILY / "LICENSE").read_bytes()}, release)
    apply_adoption(root, {"write": write, "delete": sorted(delete)})
    verify_adopted(root)
    return {"written": sorted(write), "deleted": sorted(delete), "tag": tag}


def import_reviewed(db_path, registry_path, candidate, request, report_path):
    """Import a reviewed candidate into the release database; persisting it to Git is `persist`."""
    import fixed_pages as fp
    # Refuse before touching the database if the candidate could not be adopted consistently.
    plan_adoption(registry_path.parent, candidate, request)
    current = json.loads(registry_path.read_text("utf-8"))
    additions = json.loads((candidate / "registry.json").read_text("utf-8"))
    existing, updates = fp.registry_editions(current), fp.registry_editions(additions)
    # A candidate entry is imported from its own artifact; a pin it copied from editions.json does not apply.
    updates = {k: with_declared_presentation(
        {key: value for key, value in spec.items() if key != "releaseAsset"}, existing.get(k))
        for k, spec in updates.items()}
    merged = {"editions": list((existing | updates).values())}
    db = sqlite3.connect(db_path.resolve().as_uri() + "?mode=rw", uri=True)
    try:
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("BEGIN IMMEDIATE")
        for edition, expected in request["inputHashes"].items():
            # prepare signed each requested entry as the request's engine rebuilds it.
            if fp.input_state(db, build_spec(existing[edition], request["engine"]["sha"]), {})[0] != expected:
                raise ValueError("Library inputs changed while layout review was pending")
        report = fp.sync(db, merged, registry_path.parent, artifact_dir=candidate, font_dir=candidate / "fonts")
        # Another registered book may be missing with permission; the readiness gate decides about it.
        if any(row["needsBuild"] for row in report if row["editionId"].startswith("mikra-")):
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
    """Adopt a reviewed candidate into fixed-pages/ so the change can be committed as is.

    The editions release (stage-release, publish-release) must already hold the pinned assets.
    """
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
    p.add_argument("--reuse", type=Path, help="Keep the early request in this directory if it asks for the same build")
    p = sub.add_parser("early-plan", help="Plan from a freshly generated database, read-only")
    for name in ("db", "registry", "output"):
        p.add_argument(f"--{name}", required=True, type=Path)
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
    p = sub.add_parser("approve-import", help="Approve a candidate built in the approver's copy of the engine repository")
    p.add_argument("--artifact", type=Path, required=True, help="The candidate-fixed-pages-* zip, as GitHub serves it")
    p.add_argument("--build-repo", required=True)
    p.add_argument("--digest", required=True, help="The candidate digest in the summary of the reviewed run")
    p.add_argument("--root", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p = sub.add_parser("import-reviewed")
    for name in ("db", "registry", "candidate", "request", "report"):
        p.add_argument(f"--{name}", required=True, type=Path)
    p = sub.add_parser("persist", help="Write a reviewed candidate into fixed-pages/ for a commit")
    for name in ("root", "candidate", "request"):
        p.add_argument(f"--{name}", required=True, type=Path)
    p = sub.add_parser("verify-adopted", help="Check the adopted family under fixed-pages/")
    p.add_argument("--root", required=True, type=Path)
    p = sub.add_parser("stage-release", help="Stage the editions release a reviewed candidate's pins point to")
    for name in ("root", "candidate", "request", "output"):
        p.add_argument(f"--{name}", required=True, type=Path)
    p = sub.add_parser("publish-release", help="Publish a staged editions release, once and unchanged")
    p.add_argument("--staging", type=Path, required=True)
    p.add_argument("--tag", required=True)
    p.add_argument("--repo", default=EDITIONS_REPO)
    p = sub.add_parser("seed-frozen", help="Adopt the converted R031 bundle as the first editions release")
    for name in ("root", "bundle", "output"):
        p.add_argument(f"--{name}", required=True, type=Path)
    p.add_argument("--tag", required=True)
    p = sub.add_parser("verify-release", help="Check downloaded release assets against the adopted pins")
    p.add_argument("--root", required=True, type=Path)
    p.add_argument("--assets", required=True, type=Path)
    args = parser.parse_args()
    if args.command == "prepare":
        request = prepare(args.db, args.registry, args.plan, args.lock, args.output,
                          args.repo, args.run_id, args.head_sha, args.library_sha, args.reuse)
        with open(os.environ.get("GITHUB_OUTPUT", os.devnull), "a", encoding="utf-8") as out:
            out.write(f"required={'true' if request else 'false'}\n")
            if request:
                out.write(f"request_id={request['requestId']}\n")
    elif args.command == "early-plan":
        plan = early_plan(args.db, json.loads(args.registry.read_text("utf-8")))
        args.output.write_bytes(canonical(plan or []) + b"\n")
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
    elif args.command == "approve-import":
        receipt = approve_import(args.artifact, args.build_repo, args.digest, args.root, args.output)
        print(f"mikraot-gedolot-{receipt['requestId']}")
    elif args.command == "import-reviewed":
        import_reviewed(args.db, args.registry, args.candidate,
                        json.loads(args.request.read_text("utf-8")), args.report)
    elif args.command == "persist":
        plan = persist(args.root, args.candidate, json.loads(args.request.read_text("utf-8")))
        print(canonical({"written": sorted(plan["write"]), "deleted": plan["delete"]}).decode("utf-8"))
    elif args.command == "stage-release":
        tag = stage_release(args.root, args.candidate, json.loads(args.request.read_text("utf-8")), args.output)
        with open(os.environ.get("GITHUB_OUTPUT", os.devnull), "a", encoding="utf-8") as out:
            out.write(f"tag={tag}\n")
        print(tag)
    elif args.command == "publish-release":
        print(publish_release(args.staging, args.repo, args.tag))
    elif args.command == "seed-frozen":
        print(canonical(seed_frozen(args.root, args.bundle, args.tag, args.output)).decode("utf-8"))
    elif args.command == "verify-release":
        print(canonical(verify_release(args.root, args.assets)).decode("utf-8"))
    else:
        print(canonical(verify_adopted(args.root)).decode("utf-8"))


if __name__ == "__main__":
    main()
