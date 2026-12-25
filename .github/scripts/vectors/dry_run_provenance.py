"""The provenance of an index dry run, for a dry run of the vectors before that index is released.

    dry_run_provenance.py --repo R --run-id ID --tag TAG --out FILE [--gh gh]

Only a successful run of this repository's own build-library-index.yml is read, only its dry-run
artifact, and only for the library release it names. A publishing run never comes here: the
workflow's gate and the driver refuse the run id in any mode but dry-run.
"""
import argparse
import json
from pathlib import Path
import subprocess
import sys
import tempfile

WORKFLOW = ".github/workflows/build-library-index.yml"
ARTIFACT = "library-index-dry-run-log"


def fetch(gh, repo, run_id, tag):
    if not run_id.isdecimal():
        raise ValueError(f"'{run_id}' is not the id of a workflow run")
    run = json.loads(subprocess.run([gh, "api", f"repos/{repo}/actions/runs/{run_id}"], check=True, stdout=subprocess.PIPE).stdout)
    if run["path"] != WORKFLOW or run["conclusion"] != "success":
        raise ValueError(f"run {run_id} of {repo} is a {run['conclusion']} run of {run['path']}, not a successful one of {WORKFLOW}")
    with tempfile.TemporaryDirectory() as directory:
        subprocess.run([gh, "run", "download", run_id, "--repo", repo, "--name", ARTIFACT, "--dir", directory], check=True)
        found = list(Path(directory).rglob("*.provenance.json"))
        if len(found) != 1:
            raise ValueError(f"{ARTIFACT} of run {run_id} holds {len(found)} provenance files, not one")
        content = found[0].read_text()
    provenance = json.loads(content)
    if provenance.get("channel") != "dry-run":
        raise ValueError(f"the index of run {run_id} is a {provenance.get('channel')} index, not a dry run's")
    if provenance.get("libraryReleaseTag") != tag:
        raise ValueError(f"the index of run {run_id} is of {provenance.get('libraryReleaseTag')}, not of {tag}")
    return content


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    for name in ("repo", "run-id", "tag"):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--gh", default="gh")
    args = parser.parse_args(argv)
    args.out.write_text(fetch(args.gh, args.repo, args.run_id, args.tag))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError) as error:
        print(f"::error::index dry run: {error}", file=sys.stderr)
        raise SystemExit(1)
