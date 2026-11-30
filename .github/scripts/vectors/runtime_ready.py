"""Offline exact-pin/ABI/installed-metadata receipt and executable import smoke.

Hashes cover installed WHEEL, METADATA and RECORD files, not every wheel payload
or the original wheel archive. Import smoke is required even for a warm match.
Exit codes: 0 ready/smoked; 3 package install needed; 4 legacy adoption needs
smoke only; 5 smoke failed; 6 ABI/metadata/receipt requires reinstall.
"""
import argparse
import hashlib
import importlib
from importlib import metadata
import json
from pathlib import Path
import platform
import re
import sys
import sysconfig

from pipeline_state import atomic_json, sha256

FORMAT = "otzaria-vector-python-runtime-v1"
METADATA_FILES = ("WHEEL", "METADATA", "RECORD")


def pins(requirements):
    result = {}
    for requirement in requirements:
        name, separator, version = requirement.partition("==")
        if (not separator or not version or any(c.isspace() for c in version)
                or re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", name) is None):
            raise ValueError("bootstrap accepts exact name==version pins only")
        name = re.sub(r"[-_.]+", "-", name).lower()
        if name in result:
            raise ValueError("duplicate runtime package pin")
        result[name] = version
    if not result:
        raise ValueError("at least one exact runtime package pin is required")
    return dict(sorted(result.items()))


def abi():
    return {"implementation": sys.implementation.name, "cache_tag": sys.implementation.cache_tag,
            "soabi": sysconfig.get_config_var("SOABI"), "architecture": platform.machine(),
            "python_major_minor": list(sys.version_info[:2])}


def seal(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def ready(requirements):
    """Compatibility version check; bootstrap also requires receipt and smoke."""
    for name, wanted in pins(requirements).items():
        try:
            if metadata.version(name) != wanted:
                return False
        except metadata.PackageNotFoundError:
            return False
    return True


def snapshot(requirements):
    declared, distributions = pins(requirements), {}
    for name, wanted in declared.items():
        distribution = metadata.distribution(name)
        if distribution.version != wanted:
            raise ValueError(f"{name}: installed {distribution.version}, required {wanted}")
        entries = list(distribution.files or [])
        files = {}
        for filename in METADATA_FILES:
            matches = [entry for entry in entries if len(entry.parts) == 2 and entry.name == filename
                       and entry.parts[0].endswith(".dist-info")]
            if len(matches) != 1:
                raise ValueError(f"{name}: missing or ambiguous installed wheel {filename} metadata")
            path = Path(distribution.locate_file(matches[0]))
            if not path.is_file():
                raise ValueError(f"{name}: missing installed wheel {filename} metadata")
            before = path.stat()
            value = sha256(path)
            after = path.stat()
            identity = lambda stat: (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)
            if identity(before) != identity(after):
                raise ValueError(f"{name}: installed wheel metadata changed while hashing")
            files[filename] = {"path": str(matches[0]), "size": after.st_size, "sha256": value}
        distributions[name] = {"version": distribution.version, "installed_metadata": files}
    return {"format": FORMAT, "abi": abi(), "pins": declared, "distributions": distributions,
            "verification_scope": "installed WHEEL/METADATA/RECORD bytes and import smoke; not a full wheel payload audit"}


def check(requirements, receipt):
    if not ready(requirements):
        return 3, "installed package versions differ from exact pins"
    try:
        current = snapshot(requirements)
    except (OSError, ValueError, metadata.PackageNotFoundError) as error:
        return 6, str(error)
    receipt = Path(receipt)
    if not receipt.exists():
        return 4, "matching installed packages have no receipt; adopt after full smoke without pip"
    try:
        document = json.loads(receipt.read_text())
        if (not isinstance(document, dict) or document.get("seal") != seal(document.get("body"))
                or document.get("body") != current):
            return 6, "runtime receipt ABI, pins or installed metadata differ"
    except (OSError, ValueError, TypeError):
        return 6, "runtime receipt cannot be read or verified"
    return 0, "exact pins, interpreter ABI and installed metadata match offline"


def imported_version_matches(name, actual, wanted):
    if actual == wanted:
        return True
    # The pinned Linux ROCm wheel's distribution adds a .lw. packaging marker;
    # torch.__version__ on the existing runner omits it. Keep the entire ROCm
    # version and git suffix exact; distribution metadata still matches the pin.
    return (name == "torch" and wanted.startswith("2.9.1+rocm7.2.1.lw.")
            and actual == wanted.replace(".lw.", ".", 1))


def smoke(requirements, receipt):
    before = snapshot(requirements)
    imported, details = {}, {}
    for name, wanted in before["pins"].items():
        try:
            module = importlib.import_module(name.replace("-", "_"))
            actual = str(getattr(module, "__version__", ""))
            if not imported_version_matches(name, actual, wanted):
                raise RuntimeError(f"imported version {actual!r}, required {wanted!r}")
            imported[name] = module
            details[name] = actual
        except (ImportError, OSError, RuntimeError) as error:
            raise RuntimeError(f"runtime smoke import failed for {name}: {error}; installed metadata alone cannot verify "
                               "a missing or unusable binary wheel") from error
    if "torch" in imported:
        torch = imported["torch"]
        available = bool(torch.cuda.is_available())
        details["gpu"] = {"available": available, "hip": str(torch.version.hip),
                          "device": torch.cuda.get_device_name(0) if available else None}
    after = snapshot(requirements)
    if before != after:
        raise RuntimeError("runtime ABI or installed package metadata changed during import smoke")
    atomic_json(Path(receipt), {"body": after, "seal": seal(after)})
    return details


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("check", "smoke"))
    parser.add_argument("--receipt", type=Path, required=True)
    parser.add_argument("requirements", nargs="+")
    args = parser.parse_args(argv)
    if args.action == "check":
        code, reason = check(args.requirements, args.receipt)
        print(json.dumps({"runtime_check": code, "reason": reason}))
        return code
    try:
        details = smoke(args.requirements, args.receipt)
    except (OSError, ValueError, RuntimeError, metadata.PackageNotFoundError) as error:
        print(f"runtime smoke failed: {error}", file=sys.stderr)
        return 5
    print(json.dumps({"runtime_smoke": "passed", "versions": details, "receipt": str(args.receipt)}))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, ValueError) as error:
        print(f"runtime readiness: {error}", file=sys.stderr)
        raise SystemExit(2)
