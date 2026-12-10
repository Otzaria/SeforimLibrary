"""Write out, verbatim, the build_linux steps of Otzaria/otzaria that the index build replays.

Every step of a raw build must be one this script knows as replayed, mirrored or skipped; any drift fails.
<workflow> is .github/workflows/build-and-announce.yml inside a tree of the application: the
files it reads besides the workflow (`--inputs`) are found relative to that tree.

The toolchain follows the revision being built. Its workflow names one of RECIPES (how it sets
Flutter up), and the builder image is built from that recipe's pins: `--recipe` prints them, as
the step outputs the index build and the drift check build the image from. Inside the image the
extraction then holds the application to the recipe and the image (its environment) to the pins.

    extract_app_build_steps.py <workflow> <out-dir> <arch>
    extract_app_build_steps.py --recipe <workflow>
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
SETUP_FLUTTER_STEPS = ("Set up Flutter", "Set up Flutter (aarch64, from git)")

# Reproduced by build-library-index.yml itself; pinned by fingerprint of the comment-free run.
# WPE_DOWNLOAD is not: the builder image fetches the SDK itself, so only its version and digests matter.
# The Flutter steps are the recipe's (RECIPES).
MIRRORED_RUN = {
    "Prepare container base tools": "b996259b07b684be56e7cc529cfb4f1712c3381f19e732bc41e383b2ab63b67b",
    "Add cargo to PATH and verify toolchain": "ccd2ca002cdeb025b85eace91b76b9c430c8459f11d07fc991221d30f6a4f879",
    "Install Linux build dependencies": "afad8660067a7909e955667c2cabd3782c2a5f889664f1bdc1604fa5daaa11cc",
    "Find and prepare Linux packages": "21a48f84f5ae62a1db74bf93c6d9f81ab22f3cbcb80a5fd993ba76586c50c7b1",
}
# The index build runs no checkout action, so its release (`@ref`) is free to move; Rust's
# `@stable` names the toolchain itself and stays pinned (or a commit naming it: rust_toolchain_as_ref).
RUST_STEP = "Install Rust (stable) with rustup"
MIRRORED_USES = {
    "Clone repository": {
        "uses": "actions/checkout",
        "with": {"ref": "${{ needs.bump_version.outputs.sha }}"},
    },
    RUST_STEP: {"uses": "dtolnay/rust-toolchain@stable"},
}
UNPINNED_ACTION_REF = {"Clone repository"}
# Inputs that change nothing the index build reproduces: it checks out itself, without credentials.
FREE_INPUTS = {"Clone repository": {"persist-credentials"}}
COMMIT_REF = re.compile(r"^[0-9a-f]{40}$")

SETUP_FLUTTER = "./.github/actions/setup-flutter"
# Which fork, at which revision, on which upstream release; checked against the fork recipe's pins.
SDK_MANIFEST = ".github/otzaria-sdk.json"
WORKFLOW = ".github/workflows/build-and-announce.yml"

# The WPE runtime SDK both recipes bundle; the application pins it in WPE_DOWNLOAD.
WPE_PINS = {
    "WPE_VERSION": "2.48.7",
    "WPE_TAG": "wpe-2.48.7-print-to-pdf",
    "WPE_SHA256_X86_64": "ca7e706c0ec2f66623fede2c369e3e13339448843e125f2ccd1553f4a3c4bcaf",
    "WPE_SHA256_AARCH64": "d59f7c7a00d2d15370afc805dfa3a2e017c04833320805f5299989865913dc3d",
}

# How a revision of the application sets Flutter up, keyed by the action its "Set up Flutter"
# step uses; each with the pins the builder image installs it from.
#   uses        the Flutter steps as the workflow must carry them (cache inputs aside)
#   cache       the inputs that only say where the SDK and pub caches live; the image keeps neither
#   run         Flutter steps that run a script, pinned by fingerprint like MIRRORED_RUN
#   files       application files the image reproduces, pinned by fingerprint of their comment-free text
#   sdk_manifest whether SDK_MANIFEST must name exactly these pins
#   prepare_sqlite whether the setup warms the SQLite hook cache (tool/ci/prepare_sqlite.py),
#               which the index build then runs itself before pub get
RECIPES = {
    # Stock Flutter: subosito/flutter-action's release archive on x86_64, a clone of the tag on
    # aarch64. Every release up to and including 0.9.98.3+809 (otzaria 463030539).
    "legacy": {
        "action": "subosito/flutter-action",
        "pins": {
            "FLUTTER_VERSION": "3.47.7",
            "FLUTTER_COMMIT": "abaf9c523780a608bd46686fd5e53740a07077f8",
            "FLUTTER_SHA256_X86_64": "af7455f540df951184c7953fbe3cf884766e7541dacf8571f9f582db03dd6230",
            **WPE_PINS,
        },
        "uses": {
            "Set up Flutter": {
                "if": "matrix.arch != 'aarch64'",
                "uses": "subosito/flutter-action",
                "with": {"channel": "stable", "flutter-version": "3.47.7"},
            },
        },
        "unpinned_ref": {"Set up Flutter"},
        "cache": {"cache", "cache-key", "cache-path", "pub-cache-key", "pub-cache-path"},
        "run": {
            "Set up Flutter (aarch64, from git)":
                "8518cce0a699547dc0517e1081e9709dad4bcff38defde7a22e4d02fb71225ce",
        },
        "files": {},
        "sdk_manifest": False,
        "prepare_sqlite": False,
    },
    # The application's Flutter fork, through its own composite action on both arches, as its
    # SDK_MANIFEST pins it (otzaria e6a1b9048 on): the revision, on top of the upstream release
    # tag FLUTTER_VERSION at FLUTTER_BASE_COMMIT.
    "fork": {
        "action": SETUP_FLUTTER,
        "pins": {
            "FLUTTER_VERSION": "3.50.1",
            "FLUTTER_REPOSITORY": "https://github.com/palmoni5/flutter.git",
            "FLUTTER_COMMIT": "2289e3eb80a5dfcbaa0ee47b55e5d7cb22053626",
            "FLUTTER_BASE_COMMIT": "ae9b586f34a8443573f82ef57c3bf914a908cbf7",
            **WPE_PINS,
        },
        # A local action has no `@ref`: its content is pinned in `files` instead.
        "uses": {
            "Set up Flutter": {
                "if": "matrix.arch != 'aarch64'",
                "uses": SETUP_FLUTTER,
                "with": {"flutter-version": "3.50.1"},
            },
            "Set up Flutter (aarch64, from git)": {
                "if": "matrix.arch == 'aarch64'",
                "uses": SETUP_FLUTTER,
                "with": {"flutter-version": "3.50.1"},
            },
        },
        "unpinned_ref": set(),
        "cache": {"cache", "cache-suffix"},
        "run": {},
        # The composite action installs the SDK (mirrored by the builder image) and warms the
        # SQLite hook cache with tool/ci/prepare_sqlite.py (run by the index build itself).
        # Pinned by file_fingerprint, so a cache action's release (otzaria 9db5ab5ec) is no drift.
        "files": {
            ".github/actions/setup-flutter/action.yml":
                "67bac95b9337d4742cf08a54dcb041b6aaccffdf9bbebbff02f9b2fa4bc6f62f",
            "tool/ci/setup_flutter_sdk.py":
                "a8c0d87e932f11947cba2685fac5f3ce32b5b52aabfc68cca0558baeef01d911",
        },
        "sdk_manifest": True,
        "prepare_sqlite": True,
    },
}
# Every pin a builder image is built from; a recipe leaves the others empty.
PIN_KEYS = tuple(dict.fromkeys(k for r in RECIPES.values() for k in r["pins"]))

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
}
# Job environment a revision may carry or not, but only with one of these values: SIGN_LINUX
# (dev, not 0.9.98.3+809) is read only by the rpm signing steps; the index build signs nothing.
OPTIONAL_JOB_ENV = {
    "SIGN_LINUX": (
        "${{ github.event_name == 'workflow_dispatch' && secrets.LINUX_RPM_SIGNING_KEY != '' }}",
        "${{ github.event_name == 'workflow_dispatch' && (inputs.signing_validation == true "
        "|| secrets.LINUX_RPM_SIGNING_KEY != '') }}",
    ),
}
# Steps a revision may carry or not, but only exactly as here; skipped by the index build either way.
# The production gate (dev, not 0.9.98.3+809) checks who started the run and writes nothing.
OPTIONAL_STEPS = {
    "Authorize this production signing attempt": {
        "if": "env.OFFICIAL_PRODUCTION == 'true'",
        "uses": "./.github/actions/authorize-production-release",
    },
}
CONTAINER = {"image": "debian:bookworm-slim"}

# The raw bundle is complete once this step has copied it; nothing after it is pinned.
RAW_BUNDLE_STEP = "Find and prepare Linux packages"

# Every step up to RAW_BUNDLE_STEP that runs in a successful raw build, in order.
# R = replayed, M = mirrored, S = skipped (secrets, caches, data the index never reads).
STEPS = [
    ("Prepare container base tools", "M"),
    ("Clone repository", "M"),
    ("Authorize this production signing attempt", "S"),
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
    kept = []
    for step in region:
        name = step.get("name")
        if name in OPTIONAL_STEPS:
            # Pinned whole, its condition included: listed whether or not it runs.
            found = {k: v for k, v in step.items() if k != "name"}
            if found != OPTIONAL_STEPS[name]:
                fail(f"step '{name}' changed: {found}")
            kept.append(name)
        elif any(runs_for_raw(step.get("if"), a) for a in ARCHES):
            kept.append(name)
    return kept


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


# The release of a cache action changes no SDK: the image keeps no cache (see RECIPES "cache").
CACHE_ACTION_USES = re.compile(r"^(-\s+)?uses:\s*(actions/cache(?:/restore|/save)?)@\S+(?:\s+#.*)?$")


def file_fingerprint(relative, text):
    """fingerprint() of an application file; a YAML file's cache actions count without their release."""
    if relative.endswith((".yml", ".yaml")):
        text = "\n".join(CACHE_ACTION_USES.sub(r"\1uses: \2", line.strip()) for line in text.splitlines())
    return fingerprint(text)


def rust_toolchain_as_ref(found):
    """`dtolnay/rust-toolchain@<commit>` with input `toolchain: X` installs what `@X` does."""
    action, _, ref = str(found.get("uses", "")).partition("@")
    if action != "dtolnay/rust-toolchain" or not COMMIT_REF.match(ref):
        return found
    if set(found.get("with") or {}) != {"toolchain"}:
        return found
    rest = {k: v for k, v in found.items() if k not in ("uses", "with")}
    return {**rest, "uses": f"{action}@{found['with']['toolchain']}"}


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


def recipe_of(job):
    """The name of the RECIPES entry whose action the "Set up Flutter" step uses."""
    step = next((s for s in job["steps"] if s.get("name") == SETUP_FLUTTER_STEPS[0]), None)
    if step is None:
        fail(f"build_linux has no step named '{SETUP_FLUTTER_STEPS[0]}'")
    uses = str(step.get("uses", ""))
    action = uses if uses.startswith("./") else uses.split("@", 1)[0]
    for name, recipe in RECIPES.items():
        if action == recipe["action"]:
            return name
    fail(f"Flutter is set up by '{uses or step.get('run', '')[:60]}', which no recipe of the index "
         f"build knows ({', '.join(r['action'] for r in RECIPES.values())}); add one to RECIPES")


def check_image_pins(recipe):
    """The builder image the extraction runs in was built from this recipe's pins (its env)."""
    pins = RECIPES[recipe]["pins"]
    for key in PIN_KEYS:
        found = os.environ.get(key, "")
        if found != pins.get(key, ""):
            fail(f"the application builds with the {recipe} recipe, whose {key} is "
                 f"'{pins.get(key, '')}'; the builder image was built with '{found}'")


def check_structure(job):
    names = raw_steps(job)
    expected = [name for name, _ in STEPS if name not in OPTIONAL_STEPS or name in names]
    if names != expected:
        added = [n for n in names if n not in expected]
        removed = [n for n in expected if n not in names]
        fail(f"the steps of a raw build changed (added {added}, removed {removed}, or reordered); "
             "classify them in extract_app_build_steps.py")
    matrix = (job.get("strategy") or {}).get("matrix") or {}
    if "raw" not in (matrix.get("target") or []) or not set(ARCHES) <= set(matrix.get("arch") or []):
        fail(f"build_linux no longer builds raw for {ARCHES}: {matrix}")
    env = dict(job.get("env") or {})
    for key, values in OPTIONAL_JOB_ENV.items():
        if key in env and env[key] in values:
            env.pop(key)
    if env != JOB_ENV:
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


def check_sdk_manifest(root, pins):
    """The Flutter the setup action installs is the one the builder image pins."""
    try:
        manifest = json.loads(read_app_file(root, SDK_MANIFEST))
    except ValueError as error:
        fail(f"{SDK_MANIFEST} is not JSON: {error}")
    if manifest.get("schemaVersion") != 1 or manifest.get("status") != "verified":
        fail(f"{SDK_MANIFEST} is not a verified schema-1 pin: "
             f"schemaVersion {manifest.get('schemaVersion')}, status {manifest.get('status')}")
    for key, pin_name in (("repository", "FLUTTER_REPOSITORY"), ("baseVersion", "FLUTTER_VERSION"),
                          ("revision", "FLUTTER_COMMIT"), ("baseRevision", "FLUTTER_BASE_COMMIT")):
        if str(manifest.get(key)) != pins[pin_name]:
            fail(f"the application builds with Flutter {key} {manifest.get(key)}; "
                 f"the fork recipe pins {pin_name}={pins[pin_name]}")


def check_mirrored(steps, arch, root, recipe):
    spec = RECIPES[recipe]
    pins = spec["pins"]
    for name, expected in {**MIRRORED_USES, **spec["uses"]}.items():
        found = {k: v for k, v in steps[name].items() if k != "name"}
        if name == RUST_STEP:
            found = rust_toolchain_as_ref(found)
        if name in FREE_INPUTS and "with" in found:
            found["with"] = {k: v for k, v in found["with"].items() if k not in FREE_INPUTS[name]}
        if name in UNPINNED_ACTION_REF | spec["unpinned_ref"]:
            found["uses"] = str(found.get("uses", "")).split("@", 1)[0]
        if name in SETUP_FLUTTER_STEPS:
            found["with"] = {k: v for k, v in (found.get("with") or {}).items()
                             if k not in spec["cache"]}
        if found != expected:
            fail(f"step '{name}' changed: {found}")
    for name, expected in {**MIRRORED_RUN, **spec["run"]}.items():
        if fingerprint(steps[name].get("run")) != expected:
            fail(f"step '{name}' changed (fingerprint {fingerprint(steps[name].get('run'))})")
    for relative, expected in spec["files"].items():
        found = file_fingerprint(relative, read_app_file(root, relative))
        if found != expected:
            fail(f"{relative} changed (fingerprint {found}); the index build no longer mirrors it")

    build = steps[FLUTTER_BUILD]
    if normalized(build.get("run")) != FLUTTER_BUILD_RUN or build.get("env") != FLUTTER_BUILD_ENV:
        fail(f"step '{FLUTTER_BUILD}' changed: the index build's flutter build no longer mirrors it")
    if set(build) != {"name", "shell", "env", "run"} or build.get("shell") != "bash":
        fail(f"step '{FLUTTER_BUILD}' changed shape: {sorted(build)}")

    flutter = pins["FLUTTER_VERSION"]
    for name, step in spec["uses"].items():
        if str(step["with"]["flutter-version"]) != flutter:
            fail(f"the {recipe} recipe sets Flutter {step['with']['flutter-version']} up in '{name}' "
                 f"but pins FLUTTER_VERSION={flutter}")
    if recipe == "legacy" and f"--branch {flutter} " not in steps[SETUP_FLUTTER_STEPS[1]].get("run", ""):
        fail(f"the application no longer clones Flutter {flutter} for aarch64")
    if spec["sdk_manifest"]:
        check_sdk_manifest(root, pins)

    wpe_env = steps[WPE_DOWNLOAD].get("env") or {}
    if not {"WPE_RUNTIME_VERSION", "WPE_RUNTIME_SHA256"} <= set(wpe_env):
        fail(f"step '{WPE_DOWNLOAD}' no longer pins WPE_RUNTIME_VERSION and WPE_RUNTIME_SHA256: {sorted(wpe_env)}")
    if str(wpe_env["WPE_RUNTIME_VERSION"]) != pins["WPE_VERSION"]:
        fail(f"the application builds with WPE {wpe_env['WPE_RUNTIME_VERSION']}; "
             f"the {recipe} recipe pins {pins['WPE_VERSION']}")
    digests = WPE_SHA_EXPR.match(str(wpe_env["WPE_RUNTIME_SHA256"]))
    if not digests:
        fail(f"WPE_RUNTIME_SHA256 is no longer a per-arch pair: {wpe_env['WPE_RUNTIME_SHA256']}")
    app_digest = digests.group(1) if arch == "aarch64" else digests.group(2)
    recipe_digest = pins["WPE_SHA256_AARCH64" if arch == "aarch64" else "WPE_SHA256_X86_64"]
    if app_digest != recipe_digest:
        fail(f"the application pins WPE runtime {app_digest} for {arch}; the {recipe} recipe pins {recipe_digest}")
    if pin("WPE_SHA256") != recipe_digest:
        fail(f"the builder image holds WPE runtime {pin('WPE_SHA256')} for {arch}, not {recipe_digest}")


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
        for key in OPTIONAL_JOB_ENV:
            if key in run:
                fail(f"step '{name}' reads {key}, which the index build does not set")
        with open(os.path.join(out_dir, f"{stem}.sh"), "w", encoding="utf-8") as handle:
            handle.write(run)
        print(f"extracted '{name}' -> {stem}.sh")


def write_recipe(recipe, out_dir):
    """What the index build runs around the replayed steps, for the recipe of this revision."""
    with open(os.path.join(out_dir, "recipe.env"), "w", encoding="utf-8") as handle:
        handle.write(f"RECIPE={recipe}\n")
        handle.write(f"PREPARE_SQLITE={'true' if RECIPES[recipe]['prepare_sqlite'] else 'false'}\n")


def inputs():
    """Every application file any recipe reads, relative to its tree."""
    files = [f for r in RECIPES.values() for f in r["files"]]
    return list(dict.fromkeys([WORKFLOW, *files, SDK_MANIFEST]))


def main():
    if len(sys.argv) == 2 and sys.argv[1] == "--inputs":
        # A file a revision's recipe does not read may be missing from its tree.
        for relative in inputs():
            print(relative)
        return
    if len(sys.argv) == 3 and sys.argv[1] == "--recipe":
        # KEY=VALUE lines: GITHUB_OUTPUT as it is, and an env file.
        recipe = recipe_of(build_linux(sys.argv[2]))
        print(f"RECIPE={recipe}")
        for key in PIN_KEYS:
            print(f"{key}={RECIPES[recipe]['pins'].get(key, '')}")
        return
    if len(sys.argv) == 3 and sys.argv[1] == "--fingerprints":
        job = build_linux(sys.argv[2])
        recipe = recipe_of(job)
        steps = {s.get("name"): s for s in job["steps"]}
        for name in {**MIRRORED_RUN, **RECIPES[recipe]["run"]}:
            print(f"{fingerprint(steps[name].get('run'))}  {name}")
        root = app_root(sys.argv[2])
        for relative in RECIPES[recipe]["files"]:
            print(f"{file_fingerprint(relative, read_app_file(root, relative))}  {relative}")
        return
    if len(sys.argv) != 4:
        fail("usage: extract_app_build_steps.py <workflow> <out-dir> <arch>")
    workflow, out_dir, arch = sys.argv[1:]
    if arch not in ("x86_64", "aarch64"):
        fail(f"unsupported arch '{arch}'")
    root = app_root(workflow)
    job = build_linux(workflow)
    recipe = recipe_of(job)
    check_image_pins(recipe)
    check_structure(job)
    steps = {step["name"]: step for step in job["steps"]}
    check_mirrored(steps, arch, root, recipe)
    extract(steps, out_dir)
    write_recipe(recipe, out_dir)
    print(f"recipe {recipe}: Flutter {RECIPES[recipe]['pins']['FLUTTER_VERSION']}")


if __name__ == "__main__":
    main()
