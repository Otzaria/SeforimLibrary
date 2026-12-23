"""Stateful local GitHub protocol fake for workflow orchestration tests only."""
import fnmatch
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
import time


def main(args):
    if args == ["--version"]:
        print("gh version 2.0.0 (stub)")
        return 0
    with Path(os.environ["CALLS"]).open("a") as log:
        log.write("gh " + " ".join(args) + "\n")
    uploaded = Path(os.environ["UPLOADED"])
    remote = Path(str(uploaded) + ".d")
    assets = Path(os.environ["ASSETS"])

    def option(name, default=None):
        return args[args.index(name) + 1] if name in args else default

    def meta_path(tag):
        return remote / tag / ".release.json"

    def stored(tag):
        path = meta_path(tag)
        return json.loads(path.read_text()) if path.is_file() else None

    def exists(tag):
        configured = os.environ.get("EXISTING", "").split()
        return (stored(tag) is not None or (assets / tag).is_dir()
                or tag in os.environ.get("PUBLISHED_TAGS", "").split()
                or "1" in configured or tag in configured)

    def info(tag):
        if not exists(tag):
            return None
        row = stored(tag) or {"tag_name": tag, "draft": False, "body": "",
                              "prerelease": tag.startswith("vectors"),
                              "target_commitish": os.environ.get("TAG_COMMIT", "c66256253b25c0aa0b13d04e399647496f3b0bee")}
        root = remote / tag if stored(tag) is not None else assets / tag
        listed = []
        overrides = {}
        if uploaded.exists():
            for line in uploaded.read_text().splitlines():
                fields = line.split("\t")
                if len(fields) == 3 and fields[0] == tag:
                    overrides[fields[1]] = int(fields[2])
        for n, path in enumerate(sorted(root.glob("*"))):
            if not path.is_file() or path.name.startswith("."):
                continue
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            listed.append({"id": n + 1, "name": path.name,
                           "size": overrides.get(path.name, path.stat().st_size),
                           "digest": None if os.environ.get("NO_DIGEST") else "sha256:" + digest})
        row["assets"] = listed
        if not os.environ.get("NO_PUBLISHED_AT"):
            row["published_at"] = "2026-09-30T21:38:29Z" if not row["draft"] else None
        return row

    if args[0] == "api":
        endpoint = next((a for a in args[1:] if a.startswith("repos/")), "")
        if "/commits/" in endpoint:
            print(os.environ.get("TAG_COMMIT", "c66256253b25c0aa0b13d04e399647496f3b0bee"))
            return 0
        if "/releases/tags/" in endpoint:
            value = info(endpoint.split("/releases/tags/", 1)[1])
            # As GitHub: a draft has no tag until it is published, so it is not found by tag.
            if value is None or value["draft"]:
                print("HTTP 404: release not found", file=sys.stderr)
                return 1
            print(json.dumps(value))
            return 0
        if "/releases?" in endpoint and "--jq" not in args:
            # One page of the release list, drafts included, as GitHub shows it to a pusher.
            page = int(endpoint.split("&page=", 1)[1]) if "&page=" in endpoint else 1
            known = set(os.environ.get("PUBLISHED_TAGS", "").split())
            known.update(p.parent.name for p in remote.glob("*/.release.json"))
            rows = [row for row in (info(tag) for tag in sorted(known)) if row is not None]
            print(json.dumps(rows if page == 1 else []))
            return 0
        if "/releases?" in endpoint:
            tags = set(os.environ.get("PUBLISHED_TAGS", "").split())
            tags.update(p.parent.name for p in remote.glob("*/.release.json") if not json.loads(p.read_text())["draft"])
            print("\n".join(sorted(tags)))
            return 0
        if "/actions/runs/" in endpoint:
            print(Path(os.environ["INDEX_RUNS"], endpoint.rsplit("/", 1)[1], "run.json").read_text())
            return 0
        if endpoint.count("/") == 2:
            print(json.dumps({"permissions": {"push": not bool(os.environ.get("GH_UNAUTHENTICATED"))}, "archived": False}))
            return 0
        print("stub gh: api " + endpoint, file=sys.stderr)
        return 90
    if args[:2] == ["auth", "status"]:
        return 1 if os.environ.get("GH_UNAUTHENTICATED") else 0
    if args[:2] == ["release", "list"]:
        print("\n".join(os.environ.get("PUBLISHED_TAGS", "").split()))
        return 0
    if args[:2] == ["run", "download"]:
        shutil.copytree(Path(os.environ["INDEX_RUNS"], args[2], option("--name")), option("--dir"), dirs_exist_ok=True)
        return 0
    command, tag = args[1:3]
    if command == "view":
        value = info(tag)
        if value is None:
            return 1
        if option("--json") == "assets":
            print("\n".join(f'{a["name"]}\t{a["size"]}' for a in value["assets"]))
        elif option("--json") in ("isDraft", "isDraft,url"):
            print(str(value["draft"]).lower())
        return 0
    if command == "download":
        source = remote / tag if stored(tag) is not None else assets / tag
        patterns = [args[i + 1] for i, arg in enumerate(args) if arg == "--pattern"] or ["*"]
        directory = Path(option("--dir", "."))
        destination = option("--output")
        directory.mkdir(parents=True, exist_ok=True)
        for pattern in patterns:
            matched = [p for p in source.glob("*") if p.is_file() and not p.name.startswith(".") and fnmatch.fnmatch(p.name, pattern)]
            if not matched:
                print("no assets match the file pattern", file=sys.stderr)
                return 1
            for path in matched:
                shutil.copyfile(path, Path(destination) if destination else directory / path.name)
        return 0
    if command == "create":
        if exists(tag):
            print("release already exists", file=sys.stderr)
            return 1
        notes = Path(option("--notes-file")).read_text()
        Path(str(uploaded) + ".notes." + tag).write_text(notes)
        path = meta_path(tag)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({"tag_name": tag, "draft": "--draft" in args,
            "body": notes, "target_commitish": option("--target"),
            "prerelease": next((a.split("=", 1)[1] == "true" for a in args if a.startswith("--prerelease=")), False)}))
        return 0
    if command == "upload":
        path = Path(args[3])
        if os.environ.get("UPLOAD_WAIT_FOR") and tag == os.environ.get("UPLOAD_WAIT_TAG"):
            deadline=time.monotonic()+float(os.environ.get("UPLOAD_WAIT_SECONDS","10"))
            while not Path(os.environ["UPLOAD_WAIT_FOR"]).is_file():
                if time.monotonic()>=deadline:
                    print("fixture upload barrier timed out",file=sys.stderr)
                    return 1
                time.sleep(0.01)
        if path.name == os.environ.get("FAIL_UPLOAD"):
            print("fixture interrupted upload", file=sys.stderr)
            return 1
        size = path.stat().st_size
        if path.name == os.environ.get("SHORT_UPLOAD") and os.environ.get("SHORT_UPLOAD_TO", tag) == tag:
            size -= 1
        target = remote / tag / path.name
        target.parent.mkdir(parents=True, exist_ok=True)
        if target.exists() and "--clobber" not in args:
            print("asset already exists", file=sys.stderr)
            return 1
        shutil.copyfile(path, target)
        with uploaded.open("a") as stream:
            stream.write(f"{tag}\t{path.name}\t{size}\n")
        return 0
    if command == "edit":
        row = stored(tag)
        if row is None:
            return 1
        if "--draft=false" in args:
            row["draft"] = False
        meta_path(tag).write_text(json.dumps(row))
        return 0
    if command == "delete":
        shutil.rmtree(remote / tag, ignore_errors=True)
        return 0
    print("stub gh: " + " ".join(args), file=sys.stderr)
    return 90


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
