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


def ensure(request, artifact_id, destination, wait_seconds=0):
    validate_request(request)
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
                    "input_artifact_id": str(artifact_id)},
            })
            dispatched = True
            print(f"Requested private build {request['requestId']}", flush=True)
        if time.monotonic() >= deadline:
            return False
        time.sleep(min(15, max(0, deadline - time.monotonic())))


def import_reviewed(db_path, registry_path, candidate, request, report_path):
    import fixed_pages as fp
    validate_request(request)
    receipt = json.loads((candidate / "approved-receipt.json").read_text("utf-8"))
    if receipt["requestId"] != request["requestId"]:
        raise ValueError("Candidate approval belongs to a different request")
    for name, expected in receipt["files"].items():
        if not safe_name(name) or file_hash(candidate / name) != expected:
            raise ValueError("Reviewed candidate changed before import")
    current = json.loads(registry_path.read_text("utf-8"))
    additions = json.loads((candidate / "registry.json").read_text("utf-8"))
    existing, updates = fp.registry_editions(current), fp.registry_editions(additions)
    if set(updates) != set(request["editions"]):
        raise ValueError("Candidate edition set changed before import")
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
    # Retain exactly the reviewed public files so the refresh can be committed to Git.
    for name in receipt["files"]:
        target = registry_path.parent / (name if name.startswith("fonts/") else f"mikraot-gedolot/{name}")
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(candidate / name, target)
    for spec in updates.values():
        spec["artifact"] = f"mikraot-gedolot/{spec['artifact']}"
    registry_path.write_bytes(canonical({"editions": list((existing | updates).values())}) + b"\n")
    report_path.write_bytes(canonical(report) + b"\n")
    receipt_path = registry_path.parent / "mikraot-gedolot/approved-receipt.json"
    receipt_path.write_bytes(canonical(receipt) + b"\n")
    return report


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
    p = sub.add_parser("ensure")
    p.add_argument("--request", type=Path, required=True)
    p.add_argument("--artifact-id", type=int, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--wait-seconds", type=int, default=0)
    p = sub.add_parser("import-reviewed")
    for name in ("db", "registry", "candidate", "request", "report"):
        p.add_argument(f"--{name}", required=True, type=Path)
    args = parser.parse_args()
    if args.command == "prepare":
        request = prepare(args.db, args.registry, args.plan, args.lock, args.output,
                          args.repo, args.run_id, args.head_sha, args.library_sha)
        with open(os.environ.get("GITHUB_OUTPUT", os.devnull), "a", encoding="utf-8") as out:
            out.write(f"required={'true' if request else 'false'}\n")
            if request:
                out.write(f"request_id={request['requestId']}\n")
    elif args.command == "ensure":
        request = json.loads(args.request.read_text("utf-8"))
        if not ensure(request, args.artifact_id, args.output, args.wait_seconds):
            parser.exit(PENDING, "Private build/review pending. Resume after approval; no layout was published.\n")
    else:
        import_reviewed(args.db, args.registry, args.candidate,
                        json.loads(args.request.read_text("utf-8")), args.report)


if __name__ == "__main__":
    main()
