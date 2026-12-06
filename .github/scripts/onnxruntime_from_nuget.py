#!/usr/bin/env python3
"""Make an application revision take ONNX Runtime from NuGet, as later revisions do.

The application bundles Microsoft's ONNX Runtime (tool/onnxruntime/). Revisions
before Otzaria/otzaria@26c50bf19 download it from the GitHub release assets of
microsoft/onnxruntime, which answer 404 now (run 47660103792: the released
0.9.98.3+809 stopped building in CMake). That commit takes the same version from
the Microsoft.ML.OnnxRuntime NuGet package instead, which nuget.org never
changes, and touches nothing else the Linux build reads.

Usage: onnxruntime_from_nuget.py <application checkout> <directory with that
commit's onnxruntime.cmake and onnxruntime_release.txt>

The two files replace the revision's own only when the revision pins a release
asset of the very version the NuGet files pin, so the library that ships is the
one the revision names. A revision that already reads NuGet, or that bundles no
ONNX Runtime, is left as it is. Any other version fails: the build would bundle a
library the revision never pinned.
"""

import re
import shutil
import sys
from pathlib import Path

FILES = ("onnxruntime.cmake", "onnxruntime_release.txt")
VERSION = re.compile(r"^version ([0-9.]+)$", re.M)
PACKAGE = re.compile(r"^package \S+ [0-9a-f]{64}$", re.M)
# <flutter target platform> <release asset> <sha256>: the GitHub-release form.
ASSET = re.compile(r"^([a-z]+-[a-z0-9]+) \S+ [0-9a-f]{64}$", re.M)
# <flutter target platform> <library inside the package>: the NuGet form.
LIBRARY = re.compile(r"^([a-z]+-[a-z0-9]+) (\S+)$", re.M)


def version_of(text, where):
    found = VERSION.findall(text)
    if len(found) != 1:
        raise SystemExit(f"::error::{where} pins {len(found)} ONNX Runtime versions, not one")
    return found[0]


def main(argv):
    if len(argv) != 3:
        raise SystemExit(__doc__)
    tool = Path(argv[1]) / "tool" / "onnxruntime"
    nuget = Path(argv[2])
    pinned = tool / "onnxruntime_release.txt"
    if not pinned.is_file():
        print("ONNX Runtime: this revision bundles none; nothing to change")
        return 0
    own = pinned.read_text(encoding="utf-8")
    if PACKAGE.search(own):
        print("ONNX Runtime: this revision already takes it from NuGet")
        return 0
    platforms = set(ASSET.findall(own))
    if not platforms:
        raise SystemExit(f"::error::{pinned} pins neither a NuGet package nor release assets")

    replacement = (nuget / "onnxruntime_release.txt").read_text(encoding="utf-8")
    if not PACKAGE.search(replacement):
        raise SystemExit(f"::error::{nuget}/onnxruntime_release.txt pins no NuGet package")
    old, new = version_of(own, pinned), version_of(replacement, nuget / "onnxruntime_release.txt")
    if old != new:
        raise SystemExit(
            f"::error::this revision pins ONNX Runtime {old} from a GitHub release asset, which no "
            f"longer downloads; the NuGet bundling files pin {new}, so they cannot stand in for it")
    missing = sorted(platforms - {platform for platform, _ in LIBRARY.findall(replacement)})
    if missing:
        raise SystemExit(f"::error::the NuGet bundling files name no library for {', '.join(missing)}")

    for name in FILES:
        shutil.copyfile(nuget / name, tool / name)
    print(f"::notice::ONNX Runtime {old}: the revision's GitHub release assets no longer download; "
          "it is taken from the same version's NuGet package, as Otzaria/otzaria@26c50bf19 does")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
