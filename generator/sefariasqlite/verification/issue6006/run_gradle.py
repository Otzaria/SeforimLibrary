"""Run one approved, serialized issue6006 verification phase on the existing checkout."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET

here = Path(__file__).resolve().parent
repo = Path(os.environ["ISSUE6006_BUILDER_ROOT"]).resolve()
fixture = Path(os.environ["ISSUE6006_FIXTURE"]).resolve()
evidence = Path(os.environ.get("ISSUE6006_EVIDENCE", fixture.parent / "evidence")).resolve()
evidence.mkdir(parents=True, exist_ok=True)
package = "generator/sefariasqlite/src/jvmMain/kotlin/io/github/kdroidfilter/seforimlibrary/sefariasqlite"
tests_dir = repo / package.replace("jvmMain", "jvmTest")
phase = sys.argv[1]
phases = {
    "reader-red": ["*SefariaKetubotSourceCompletionTest.fillsThePublishedGapAndMovesTheExistingTailToItsCorrectAmud"],
    "linker-red": ["*SefariaKetubotSourceCompletionTest.publishedLinkerCitationSurvivesThroughTheRealImporterAtItsShiftedWords"],
    "green": ["*SefariaKetubotSourceCompletionTest", "*Issue6006PublishedRoundtripTest"],
    "regression": ["*SefariaBookPayloadReaderTest", "*SefariaSameTractateRefsTest", "*LineKeyPrefixStabilityTest",
        "*SefariaCharLevelAnchorsTest", "*SefariaVersionsImportTest", "*SefariaTitleSegmentVersionsTest",
        "*SeedAllMetadata*Test", "*BookInfoExtensionsTest", "*GenerateLinkerLinksTest", "*LinkerTargetResolutionTest",
        "*LinkerAnchorBracketsTest"],
}
assert phase in phases
restore_name = {"reader-red": "SefariaBookPayloadReader.kt", "linker-red": "GenerateLinkerLinks.kt"}.get(phase)
restore_path = repo / package / restore_name if restore_name else None
saved = restore_path.read_bytes() if restore_path else None
verification = tests_dir / "Issue6006PublishedRoundtripTest.kt"
assert not verification.exists(), "Do not overwrite another verification class"
proof = {"phase": phase, "base": "5e1945856c573989fecde0838367214ef699d98e"}
proof["checkoutHead"] = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo, text=True).strip()
proof["fixtureSha256"] = json.loads((fixture / "provenance.json").read_text())["fixtureSha256"]
if restore_path:
    proof["productPath"] = str(restore_path.relative_to(repo))
    proof["workingSha256"] = hashlib.sha256(saved).hexdigest()
    backup = evidence / "baseline-restore" / f"{restore_name}.{proof['workingSha256']}.green"
    backup.parent.mkdir(parents=True, exist_ok=True)
    if backup.exists():
        assert backup.read_bytes() == saved
    else:
        backup.write_bytes(saved)
    proof["durableBackup"] = str(backup)
args = ["./gradlew", ":sefariasqlite:jvmTest", "--rerun"]
for pattern in phases[phase]:
    args += ["--tests", pattern]
args += ["--no-daemon", "--no-parallel", "--max-workers=1", "--no-configuration-cache",
         "-Dorg.gradle.jvmargs=-Xmx2g", "-Pkotlin.compiler.execution.strategy=in-process"]
proof["command"] = args
test_results = repo / "generator/sefariasqlite/build/test-results/jvmTest"
result = None
try:
    shutil.copy2(here / verification.name, verification)
    if restore_path:
        original = subprocess.check_output(["git", "-c", "core.commitGraph=false", "show",
            proof["base"] + ":" + proof["productPath"]], cwd=repo)
        restore_path.write_bytes(original)
        proof["baselineSha256"] = hashlib.sha256(original).hexdigest()
    for pattern in ("TEST-*.xml",):
        for path in test_results.glob(pattern):
            path.unlink()  # This worktree's regenerable test outputs only.
    (evidence / f"{phase}-command.json").write_text(json.dumps(proof, indent=2)+"\n")
    with (evidence / f"{phase}.log").open("w") as log:
        result = subprocess.run(args, cwd=repo, env=dict(os.environ, ISSUE6006_FIXTURE=str(fixture)),
                                stdout=log, stderr=subprocess.STDOUT)
    proof["gradleExit"] = result.returncode
    suites = []
    for path in test_results.glob("TEST-*.xml"):
        suite = ET.parse(path).getroot()
        suites.append({"name": suite.attrib["name"], "tests": int(suite.attrib["tests"]),
                       "failures": int(suite.attrib.get("failures", "0")),
                       "errors": int(suite.attrib.get("errors", "0")),
                       "skipped": int(suite.attrib.get("skipped", "0")),
                       "failureTypes": [failure.attrib.get("type") for failure in suite.findall(".//failure")]})
        shutil.copy2(path, evidence / f"{phase}-{path.name}")
    proof["suites"] = suites
finally:
    if restore_path:
        restore_path.write_bytes(saved)
        proof["restoredSha256"] = hashlib.sha256(restore_path.read_bytes()).hexdigest()
        assert proof["restoredSha256"] == proof["workingSha256"]
    if verification.exists():
        assert verification.read_bytes() == (here / verification.name).read_bytes()
        verification.unlink()
    (evidence / f"{phase}-result.json").write_text(json.dumps(proof, indent=2)+"\n")

print(json.dumps(proof, ensure_ascii=False))
if phase.endswith("-red"):
    assert result.returncode != 0
    assert sum(suite["tests"] for suite in suites) == 1, "RED must reach the selected test, not fail compilation"
    assert sum(suite["failures"] for suite in suites) == 1
    assert all(kind and "Assertion" in kind for suite in suites for kind in suite["failureTypes"])
else:
    assert result.returncode == 0
    assert suites and all(not suite["failures"] and not suite["errors"] for suite in suites)
