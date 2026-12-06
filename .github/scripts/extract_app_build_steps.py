"""Write out, verbatim, the build_linux steps of Otzaria/otzaria that the index build replays.

Every step of a raw build must be one this script knows as replayed, mirrored or skipped; any drift fails.
<workflow> is .github/workflows/build-and-announce.yml inside a tree of the application: the
files it reads besides the workflow (`--inputs`) are found relative to that tree.

    extract_app_build_steps.py <workflow> <out-dir> <arch>
    extract_app_build_steps.py --fingerprints <workflow>
    extract_app_build_steps.py --inputs
"""

import hashlib
import json
import os
import re
import sys
from pathlib import Path

import yaml

# file stem -> exact step name; run verbatim, in this order.
REPLAYED = {
    "wpe-script": "Prepare WPE bundling script (shared)",
    "pub-deps": "Prepare Flutter dependencies for Linux release",
    "cargokit-options": "Build the search engine inside the compatibility container",
    "patch-inappwebview": "Patch inappwebview_linux theme_color for WPE 2.48",
    "verify-wpe-platform": "Verify WPE SDK (WPEPlatform) was used, not FDO/system",
    "verify-glibc": "Verify search engine glibc compatibility",
    "bundle-wpe": "Bundle WPE runtime into main bundle (raw + FULL)",
    "verify-wpe-runtime": "Verify WPE runtime in packaged artifacts",
}

FLUTTER_BUILD = "Build Flutter Linux app (with retry)"
WPE_DOWNLOAD = "Download prebuilt WPE runtime SDK"

# Reproduced by build-library-index.yml itself; pinned by fingerprint of the comment-free run.
# WPE_DOWNLOAD is not: the builder image fetches the SDK itself, so only its version and digests matter.
MIRRORED_RUN = {
    "Prepare container base tools": "b996259b07b684be56e7cc529cfb4f1712c3381f19e732bc41e383b2ab63b67b",
    "Add cargo to PATH and verify toolchain": "ccd2ca002cdeb025b85eace91b76b9c430c8459f11d07fc991221d30f6a4f879",
    "Install Linux build dependencies": "afad8660067a7909e955667c2cabd3782c2a5f889664f1bdc1604fa5daaa11cc",
    "Find and prepare Linux packages": "21a48f84f5ae62a1db74bf93c6d9f81ab22f3cbcb80a5fd993ba76586c50c7b1",
}
# Both arches set Flutter up through the application's own composite action, which installs
# the Flutter fork pinned in SDK_MANIFEST (x86_64 caches it, aarch64 does not).
SETUP_FLUTTER = "./.github/actions/setup-flutter"
SETUP_FLUTTER_STEPS = ("Set up Flutter", "Set up Flutter (aarch64, from git)")
FLUTTER_VERSION = "3.50.1"
# The index build runs no checkout action, so its release (`@ref`) is free to move; Rust's
# `@stable` names the toolchain itself and stays pinned. A local action has no `@ref`: its
# content is pinned in MIRRORED_FILES instead.
MIRRORED_USES = {
    "Clone repository": {
        "uses": "actions/checkout",
        "with": {"ref": "${{ needs.bump_version.outputs.sha }}"},
    },
    "Set up Flutter": {
        "if": "matrix.arch != 'aarch64'",
        "uses": SETUP_FLUTTER,
        "with": {"flutter-version": FLUTTER_VERSION},
    },
    "Set up Flutter (aarch64, from git)": {
        "if": "matrix.arch == 'aarch64'",
        "uses": SETUP_FLUTTER,
        "with": {"flutter-version": FLUTTER_VERSION},
    },
    "Install Rust (stable) with rustup": {"uses": "dtolnay/rust-toolchain@stable"},
}
UNPINNED_ACTION_REF = {"Clone repository"}
# Where the SDK and pub caches live; the builder image keeps neither.
FLUTTER_CACHE_INPUTS = {"cache", "cache-suffix"}

# Application files the builder image and the index build reproduce instead of running;
# pinned by fingerprint of their comment-free text. The composite action installs the SDK
# (mirrored by the builder image) and warms the SQLite hook cache with
# tool/ci/prepare_sqlite.py (run by the index build itself, so not pinned here).
MIRRORED_FILES = {
    ".github/actions/setup-flutter/action.yml":
        "d920d53604dfaf93bb91a8fa345e5a2de5b19023da095d31ebd13486b41613f8",
    "tool/ci/setup_flutter_sdk.py":
        "a8c0d87e932f11947cba2685fac5f3ce32b5b52aabfc68cca0558baeef01d911",
}
# Which fork, at which revision, on which upstream release; checked against the builder image's pins.
SDK_MANIFEST = ".github/otzaria-sdk.json"
WORKFLOW = ".github/workflows/build-and-announce.yml"

# The comment-free run of FLUTTER_BUILD; the index build runs it once.
FLUTTER_BUILD_RUN = """set -eo pipefail
tries=0
: > "$GITHUB_WORKSPACE/build_linux.log"
until [ $tries -ge 3 ]
do
if flutter build linux --verbose "--dart-define=OTZARIA_BUILD_COMMIT=$(git rev-parse --short=12 HEAD)" 2>&1 | tee -a "$GITHUB_WORKSPACE/build_linux.log"; then
break
fi
tries=$((tries+1))
echo "flutter build linux failed. retry $tries/3 after short sleep..."
sleep 15
done
if [ $tries -ge 3 ]; then
echo "::error::flutter build linux failed after 3 attempts"
exit 1
fi"""
FLUTTER_BUILD_ENV = {
    "CC": "clang",
    "CXX": "clang++",
    "CFLAGS": "-Wno-error=unknown-warning-option",
    "CXXFLAGS": "-Wno-error=unknown-warning-option",
}

# The job environment; the index build passes the /opt/wpe-sdk and arch-derived values itself.
JOB_ENV = {
    "RUSTUP_HOME": "${{ github.workspace }}/.rustup",
    "CARGO_HOME": "${{ github.workspace }}/.cargo",
    "DEBIAN_FRONTEND": "noninteractive",
    "FLUTTER_BUILD_DIR": "build/linux/${{ matrix.arch == 'aarch64' && 'arm64' || 'x64' }}/release",
    "PKG_CONFIG_PATH": "/opt/wpe-sdk/lib/pkgconfig",
    "LD_LIBRARY_PATH": "/opt/wpe-sdk/lib",
    "LIBRARY_PATH": "/opt/wpe-sdk/lib",
    "JAVA_HOME": "/usr/lib/jvm/java-17-openjdk-${{ matrix.arch == 'aarch64' && 'arm64' || 'amd64' }}",
    # Read only by the rpm signing step; the index build signs nothing.
    "SIGN_LINUX": "${{ github.event_name == 'workflow_dispatch' && secrets.LINUX_RPM_SIGNING_KEY != '' }}",
}
CONTAINER = {"image": "debian:bookworm-slim"}

# The raw bundle is complete once this step has copied it; nothing after it is pinned.
RAW_BUNDLE_STEP = "Find and prepare Linux packages"

# Every step up to RAW_BUNDLE_STEP that runs in a successful raw build, in order.
# R = replayed, M = mirrored, S = skipped (secrets, caches, data the index never reads).
STEPS = [
    ("Prepare container base tools", "M"),
    ("Clone repository", "M"),
    ("Set up Flutter", "M"),
    ("Set up Flutter (aarch64, from git)", "M"),
    ("Create Google Calendar Credentials", "S"),
    ("Install Rust (stable) with rustup", "M"),
    ("Add cargo to PATH and verify toolchain", "M"),
    ("Cache cargo registry and git", "S"),
    ("Install Linux build dependencies", "M"),
    (WPE_DOWNLOAD, "M"),
    ("Prepare WPE bundling script (shared)", "R"),
    ("Download bundled plugins for Linux packages", "S"),
    ("Fetch biographies data", "S"),
    ("Prepare Flutter dependencies for Linux release", "R"),
    ("Build the search engine inside the compatibility container", "R"),
    ("Patch inappwebview_linux theme_color for WPE 2.48", "R"),
    (FLUTTER_BUILD, "M"),
    ("Verify WPE SDK (WPEPlatform) was used, not FDO/system", "R"),
    ("Verify search engine glibc compatibility", "R"),
    ("Bundle WPE runtime into main bundle (raw + FULL)", "R"),
    ("Verify WPE runtime in packaged artifacts", "R"),
    (RAW_BUNDLE_STEP, "M"),
]

ARCHES = ("x86_64", "aarch64")
_TOKEN = re.compile(r"\s*(?:(\|\||&&|==|!=|!|\(|\))|'([^']*)'|(matrix\.target|matrix\.arch)"
                    r"|(success|failure|always|cancelled)\(\)|(env\.[A-Za-z_][A-Za-z0-9_]*)\b)")
# A successful run: the only one that leaves a raw bundle behind.
_STATUS = {"success": True, "failure": False, "always": True, "cancelled": False}


class _Unknown:
    """An `env.` value: known only at run time (secrets, events), so it may decide nothing."""


UNKNOWN = _Unknown()


def runs_for_raw(condition, arch):
    """Evaluate a step `if:` for target raw on `arch` in a successful run; refuse anything else.

    An `env.` operand is unknown: a condition stands only where the matrix decides it whatever
    that value is (`matrix.target == 'rpm' && env.X == 'true'` is false for raw); one whose
    outcome depends on it is refused like any other unclassifiable condition.
    """
    if condition is None:
        return True
    if isinstance(condition, bool):
        return condition
    text = str(condition).strip()
    if text.startswith("${{") and text.endswith("}}"):
        text = text[3:-2].strip()
    tokens, pos = [], 0
    while pos < len(text):
        match = _TOKEN.match(text, pos)
        if not match or match.end() == pos:
            fail(f"cannot classify the step condition '{condition}' for the raw build")
        op, literal, variable, status, env = match.groups()
        if op:
            tokens.append(("op", op))
        elif literal is not None:
            tokens.append(("val", literal))
        elif variable:
            tokens.append(("val", "raw" if variable == "matrix.target" else arch))
        elif env:
            tokens.append(("val", UNKNOWN))
        else:
            tokens.append(("val", _STATUS[status]))
        pos = match.end()

    def parse(i, level):
        # level 0: ||, 1: &&, 2: == !=, 3: unary
        if level == 3:
            kind, value = tokens[i] if i < len(tokens) else (None, None)
            if (kind, value) == ("op", "!"):
                operand, i = parse(i + 1, 3)
                return (UNKNOWN if operand is UNKNOWN else not operand), i
            if (kind, value) == ("op", "("):
                inner, i = parse(i + 1, 0)
                if i >= len(tokens) or tokens[i] != ("op", ")"):
                    fail(f"cannot classify the step condition '{condition}' for the raw build")
                return inner, i + 1
            if kind != "val":
                fail(f"cannot classify the step condition '{condition}' for the raw build")
            return value, i + 1
        left, i = parse(i, level + 1)
        ops = {0: ("||",), 1: ("&&",), 2: ("==", "!=")}[level]
        while i < len(tokens) and tokens[i][0] == "op" and tokens[i][1] in ops:
            op = tokens[i][1]
            right, i = parse(i + 1, level + 1)
            known = [bool(v) for v in (left, right) if v is not UNKNOWN]
            if op == "||":
                left = True if any(known) else UNKNOWN if len(known) < 2 else False
            elif op == "&&":
                left = False if not all(known) else UNKNOWN if len(known) < 2 else True
            elif UNKNOWN in (left, right) and all(isinstance(v, str) or v is UNKNOWN
                                                   for v in (left, right)):
                left = UNKNOWN
            elif not (isinstance(left, str) and isinstance(right, str)):
                fail(f"cannot classify the step condition '{condition}' for the raw build")
            else:
                left = (left == right) if op == "==" else (left != right)
        return left, i

    value, end = parse(0, 0)
    if end != len(tokens) or not isinstance(value, bool):
        fail(f"cannot classify the step condition '{condition}' for the raw build")
    return value


def raw_steps(job):
    """The steps of a successful raw build, up to and including RAW_BUNDLE_STEP."""
    names = [step.get("name") for step in job["steps"]]
    if names.count(RAW_BUNDLE_STEP) != 1:
        fail(f"build_linux has {names.count(RAW_BUNDLE_STEP)} steps named '{RAW_BUNDLE_STEP}', expected 1")
    region = job["steps"][: names.index(RAW_BUNDLE_STEP) + 1]
    return [s.get("name") for s in region if any(runs_for_raw(s.get("if"), a) for a in ARCHES)]


WPE_SHA_EXPR = re.compile(
    r"^\$\{\{ matrix\.arch == 'aarch64' && '([0-9a-f]{64})' \|\| '([0-9a-f]{64})' \}\}$"
)


def fail(message):
    print(f"::error::{message}", file=sys.stderr)
    sys.exit(1)


def normalized(run):
    lines = (line.strip() for line in (run or "").splitlines())
    return "\n".join(line for line in lines if line and not line.startswith("#"))


def fingerprint(run):
    return hashlib.sha256(normalized(run).encode("utf-8")).hexdigest()


def pin(env_name):
    value = os.environ.get(env_name, "")
    if not value:
        fail(f"{env_name} is not set")
    return value


def build_linux(workflow):
    with open(workflow, encoding="utf-8") as handle:
        doc = yaml.safe_load(handle)
    job = (doc.get("jobs") or {}).get("build_linux")
    if not job or not job.get("steps"):
        fail(f"{workflow} has no build_linux job")
    return job


def check_structure(job):
    names = raw_steps(job)
    expected = [name for name, _ in STEPS]
    if names != expected:
        added = [n for n in names if n not in expected]
        removed = [n for n in expected if n not in names]
        fail(f"the steps of a raw build changed (added {added}, removed {removed}, or reordered); "
             "classify them in extract_app_build_steps.py")
    matrix = (job.get("strategy") or {}).get("matrix") or {}
    if "raw" not in (matrix.get("target") or []) or not set(ARCHES) <= set(matrix.get("arch") or []):
        fail(f"build_linux no longer builds raw for {ARCHES}: {matrix}")
    if job.get("env") != JOB_ENV:
        fail(f"build_linux job environment changed: {job.get('env')}")
    if job.get("container") != CONTAINER:
        fail(f"build_linux container changed: {job.get('container')}")


def app_root(workflow):
    """The application tree <workflow> sits in, as .github/workflows/<file>."""
    path = Path(workflow).resolve()
    if path.parent.name != "workflows" or path.parent.parent.name != ".github":
        fail(f"{workflow} is not a workflow inside an application tree (.github/workflows/)")
    return path.parent.parent.parent


def read_app_file(root, relative):
    path = Path(root) / relative
    if not path.is_file():
        fail(f"the application has no {relative}, which the index build mirrors")
    return path.read_text(encoding="utf-8")


def check_sdk_manifest(root):
    """The Flutter the setup action installs is the one the builder image pins."""
    try:
        manifest = json.loads(read_app_file(root, SDK_MANIFEST))
    except ValueError as error:
        fail(f"{SDK_MANIFEST} is not JSON: {error}")
    if manifest.get("schemaVersion") != 1 or manifest.get("status") != "verified":
        fail(f"{SDK_MANIFEST} is not a verified schema-1 pin: "
             f"schemaVersion {manifest.get('schemaVersion')}, status {manifest.get('status')}")
    for key, env_name in (("repository", "FLUTTER_REPOSITORY"), ("baseVersion", "FLUTTER_VERSION"),
                          ("revision", "FLUTTER_COMMIT"), ("baseRevision", "FLUTTER_BASE_COMMIT")):
        if str(manifest.get(key)) != pin(env_name):
            fail(f"the application builds with Flutter {key} {manifest.get(key)}; "
                 f"the builder image pins {env_name}={pin(env_name)}")


def check_mirrored(steps, arch, root):
    for name, expected in MIRRORED_USES.items():
        found = {k: v for k, v in steps[name].items() if k != "name"}
        if name in UNPINNED_ACTION_REF:
            found["uses"] = str(found.get("uses", "")).split("@", 1)[0]
        if name in SETUP_FLUTTER_STEPS:
            found["with"] = {k: v for k, v in (found.get("with") or {}).items()
                             if k not in FLUTTER_CACHE_INPUTS}
        if found != expected:
            fail(f"step '{name}' changed: {found}")
    for name, expected in MIRRORED_RUN.items():
        if fingerprint(steps[name].get("run")) != expected:
            fail(f"step '{name}' changed (fingerprint {fingerprint(steps[name].get('run'))})")
    for relative, expected in MIRRORED_FILES.items():
        found = fingerprint(read_app_file(root, relative))
        if found != expected:
            fail(f"{relative} changed (fingerprint {found}); the index build no longer mirrors it")

    build = steps[FLUTTER_BUILD]
    if normalized(build.get("run")) != FLUTTER_BUILD_RUN or build.get("env") != FLUTTER_BUILD_ENV:
        fail(f"step '{FLUTTER_BUILD}' changed: the index build's flutter build no longer mirrors it")
    if set(build) != {"name", "shell", "env", "run"} or build.get("shell") != "bash":
        fail(f"step '{FLUTTER_BUILD}' changed shape: {sorted(build)}")

    if FLUTTER_VERSION != pin("FLUTTER_VERSION"):
        fail(f"the application builds with Flutter {FLUTTER_VERSION}; "
             f"the builder image pins {pin('FLUTTER_VERSION')}")
    check_sdk_manifest(root)

    wpe_env = steps[WPE_DOWNLOAD].get("env") or {}
    if not {"WPE_RUNTIME_VERSION", "WPE_RUNTIME_SHA256"} <= set(wpe_env):
        fail(f"step '{WPE_DOWNLOAD}' no longer pins WPE_RUNTIME_VERSION and WPE_RUNTIME_SHA256: {sorted(wpe_env)}")
    if str(wpe_env["WPE_RUNTIME_VERSION"]) != pin("WPE_VERSION"):
        fail(f"the application builds with WPE {wpe_env['WPE_RUNTIME_VERSION']}; "
             f"the builder image pins {pin('WPE_VERSION')}")
    digests = WPE_SHA_EXPR.match(str(wpe_env["WPE_RUNTIME_SHA256"]))
    if not digests:
        fail(f"WPE_RUNTIME_SHA256 is no longer a per-arch pair: {wpe_env['WPE_RUNTIME_SHA256']}")
    app_digest = digests.group(1) if arch == "aarch64" else digests.group(2)
    if app_digest != pin("WPE_SHA256"):
        fail(f"the application pins WPE runtime {app_digest} for {arch}; the builder image pins {pin('WPE_SHA256')}")


def extract(steps, out_dir):
    os.makedirs(out_dir, exist_ok=False)
    for stem, name in REPLAYED.items():
        step = steps[name]
        extra = sorted(set(step) - {"name", "shell", "run", "id"})
        if extra:
            fail(f"step '{name}' now carries {extra}; it can no longer be replayed verbatim")
        if step.get("shell") != "bash":
            fail(f"step '{name}' is no longer a bash step")
        run = step.get("run") or ""
        if not run.strip() or "${{" in run:
            fail(f"step '{name}' is empty or uses a workflow expression")
        with open(os.path.join(out_dir, f"{stem}.sh"), "w", encoding="utf-8") as handle:
            handle.write(run)
        print(f"extracted '{name}' -> {stem}.sh")


def main():
    if len(sys.argv) == 2 and sys.argv[1] == "--inputs":
        # The application files this script reads, relative to its tree.
        for relative in (WORKFLOW, *MIRRORED_FILES, SDK_MANIFEST):
            print(relative)
        return
    if len(sys.argv) == 3 and sys.argv[1] == "--fingerprints":
        steps = {s.get("name"): s for s in build_linux(sys.argv[2])["steps"]}
        for name in MIRRORED_RUN:
            print(f"{fingerprint(steps[name].get('run'))}  {name}")
        root = app_root(sys.argv[2])
        for relative in MIRRORED_FILES:
            print(f"{fingerprint(read_app_file(root, relative))}  {relative}")
        return
    if len(sys.argv) != 4:
        fail("usage: extract_app_build_steps.py <workflow> <out-dir> <arch>")
    workflow, out_dir, arch = sys.argv[1:]
    if arch not in ("x86_64", "aarch64"):
        fail(f"unsupported arch '{arch}'")
    root = app_root(workflow)
    job = build_linux(workflow)
    check_structure(job)
    steps = {step["name"]: step for step in job["steps"]}
    check_mirrored(steps, arch, root)
    extract(steps, out_dir)


if __name__ == "__main__":
    main()
