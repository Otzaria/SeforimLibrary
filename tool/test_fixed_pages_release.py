"""Exercise the release helper against immutable release tags and fresh databases."""
import contextlib
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import textwrap
import unittest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / ".github/scripts/sync_release_fixed_pages.sh"
GATE_SCRIPT = ROOT / ".github/scripts/gate_release_fixed_pages.sh"
# Answers only the two release reads the gate makes, per tag; any other call exits 90.
GH_STUB = textwrap.dedent("""\
    #!/usr/bin/env python3
    import os, shutil, sys
    from pathlib import Path
    fixtures = Path(os.environ["GH_FIXTURES"])
    args = sys.argv[1:]
    with open(fixtures / "calls.log", "a", encoding="utf-8") as log:
        log.write(" ".join(args) + "\\n")
    if args[:1] == ["api"] and "/releases/tags/" in args[1]:
        release = fixtures / "releases" / (args[1].rsplit("/", 1)[1] + ".json")
        if not release.is_file():
            sys.exit(1)
        sys.stdout.write(release.read_text(encoding="utf-8"))
        sys.exit(0)
    if args[:2] == ["release", "download"] and "--pattern" in args and "--dir" in args:
        source = fixtures / "assets" / args[2] / args[args.index("--pattern") + 1]
        if not source.is_file():
            sys.exit(1)
        shutil.copy(source, Path(args[args.index("--dir") + 1]) / source.name)
        sys.exit(0)
    sys.exit(90)
""")


class ReleaseCheckout:
    """A payload checkout with release tags before and after an edition was registered."""

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        for name in ("tool", "fixed-pages", "build", "runner-temp"):
            (self.root / name).mkdir()
        shutil.copy(ROOT / "tool/fixed_pages.py", self.root / "tool")
        shutil.copy(ROOT / "fixed-page-schema.json", self.root)
        self.registry = self.root / "fixed-pages/editions.json"
        self.db_path = self.root / "build/seforim.db"
        with contextlib.closing(sqlite3.connect(self.db_path)) as db, db:
            db.executescript("""
                CREATE TABLE schema_meta(key TEXT PRIMARY KEY, value TEXT);
                INSERT INTO schema_meta VALUES ('db_schema_version','8');
                CREATE TABLE book(id INTEGER PRIMARY KEY,title TEXT,contentHash INTEGER);
                CREATE TABLE line(id INTEGER PRIMARY KEY,bookId INTEGER,lineIndex INTEGER,content TEXT);
            """)
        self.spec = {"id": "edition", "title": "מהדורה", "books": [102],
                     "recipe": {"generator": "g1", "rules": {"rev": 1}, "renderer": "0.9.0", "fonts": {"f": "1"}}}
        self.git("init", "--quiet")
        self.git("config", "user.name", "Fixed page fixture")
        self.git("config", "user.email", "fixture@example.invalid")
        self.git("commit", "--allow-empty", "-qm", "Before fixed pages")
        self.git("tag", "v1-before")
        self.write_registry([self.spec])
        self.git("add", "fixed-pages/editions.json")
        self.git("commit", "-qm", "Register an edition")
        self.git("tag", "v2-edition")

    def git(self, *args):
        subprocess.run(["git", *args], cwd=self.root, check=True, capture_output=True)

    def write_registry(self, editions):
        self.registry.write_text(json.dumps({"editions": editions}), encoding="utf-8")


class FixedPageReleaseTest(ReleaseCheckout, unittest.TestCase):
    def release(self, tag, extra_env=None):
        result = subprocess.run([shutil.which("bash") or "bash", str(SCRIPT), tag], cwd=self.root,
                                env={**os.environ, "RUNNER_TEMP": str(self.root / "runner-temp"), **(extra_env or {})},
                                text=True, capture_output=True)
        self.assertEqual(list((self.root / "runner-temp").iterdir()), [])
        return result

    def test_missing_source_depends_on_previous_release_not_working_tree(self):
        result = self.release("v2-edition")
        self.assertEqual(result.returncode, 0, result.stderr)
        plan = json.loads((self.root / "build/fixed-page-build-plan.json").read_text())
        self.assertEqual(plan[0]["missingBooks"], [102])
        self.assertTrue(plan[0]["needsBuild"])
        # A first release or a known tag predating the registry cannot vouch for this ID.
        for tag in ("", "v1-before"):
            with self.subTest(tag=tag):
                with contextlib.closing(sqlite3.connect(self.db_path)) as db, db:
                    db.execute("DELETE FROM fixed_page_edition")
                self.assertNotEqual(self.release(tag).returncode, 0)

    def test_unavailable_tag_fails_even_with_empty_registry(self):
        self.write_registry([])
        self.assertNotEqual(self.release("v99-unavailable").returncode, 0)
        self.assertEqual(self.release("v1-before").returncode, 0)

    def test_importer_failure_fails_the_step_and_leaves_no_report(self):
        report = self.root / "build/fixed-page-build-plan.json"
        report.write_text("[]", encoding="utf-8")
        with contextlib.closing(sqlite3.connect(self.db_path)) as db, db:
            db.execute("UPDATE schema_meta SET value='9'")
        result = self.release("v2-edition")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("fixed-page import failed", result.stdout)
        self.assertFalse(report.exists())

    def test_artifact_directory_is_passed_to_the_importer(self):
        self.write_registry([])
        missing = {"FIXED_PAGE_ARTIFACT_DIR": str(self.root / "absent")}
        self.assertNotEqual(self.release("v1-before", missing).returncode, 0)
        (self.root / "built").mkdir()
        result = self.release("v1-before", {"FIXED_PAGE_ARTIFACT_DIR": str(self.root / "built")})
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_artifact_directory_without_an_importer_fails(self):
        (self.root / "tool/fixed_pages.py").unlink()
        with contextlib.closing(sqlite3.connect(self.db_path)) as db, db:
            db.execute("UPDATE schema_meta SET value='7'")
        (self.root / "built").mkdir()
        self.assertEqual(self.release("").returncode, 0)
        result = self.release("", {"FIXED_PAGE_ARTIFACT_DIR": str(self.root / "built")})
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("payload has no fixed-page importer", result.stdout)

    def pinned_release(self, stale=False):
        """Book 102 with one line, an edition pinned to a hosted release asset, and that asset."""
        sys.path.insert(0, str(ROOT / "tool"))
        try:
            import fixed_pages as fp
            import zstandard
        finally:
            sys.path.pop(0)
        shutil.copy(ROOT / "tool/fixed_page_release_assets.py", self.root / "tool")
        with contextlib.closing(sqlite3.connect(self.db_path)) as db, db:
            db.execute("INSERT INTO book VALUES (102,'ספר',7)")
            db.execute("INSERT INTO line VALUES (1,102,0,'טקסט')")
        with contextlib.closing(sqlite3.connect(self.db_path)) as db:
            state = fp.input_state(db, self.spec, {})[0]
        payload = {"v": 1, "tract": "t", "page": "1", "w": 900, "h": 1273, "boldEm": 1, "leadEm": 1,
                   "els": [{"c": ["line"], "runs": [["טקסט", []]]}]}
        coverage = [{"element": 0, "run": 0, "textSha256": fp.digest("טקסט"), "reviewedUnrestricted": True}]
        decoded = json.dumps({"editionId": "edition", "inputHash": "0" * 64 if stale else state,
                              "pages": [{"payload": payload, "coverage": coverage}]}).encode()
        data = zstandard.ZstdCompressor().compress(decoded)
        pin = {"repo": "Otzaria/editions", "tag": "set-1", "name": "edition.json.zst",
               "sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data),
               "decodedSha256": hashlib.sha256(decoded).hexdigest(), "inputHash": "0" * 64 if stale else state}
        hosted = self.root / "hosted"
        (hosted / "Otzaria/editions/releases/download/set-1").mkdir(parents=True)
        (hosted / "Otzaria/editions/releases/download/set-1/edition.json.zst").write_bytes(data)
        self.write_registry([{**self.spec, "releaseAsset": pin}])
        return pin, {"FIXED_PAGE_RELEASE_BASE_URL": hosted.as_uri()}

    def test_pinned_release_asset_is_fetched_verified_and_imported(self):
        _, env = self.pinned_release()
        result = self.release("v2-edition", env)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        plan = json.loads((self.root / "build/fixed-page-build-plan.json").read_text())
        self.assertFalse(plan[0]["needsBuild"])
        with contextlib.closing(sqlite3.connect(self.db_path)) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM fixed_page_page").fetchone()[0], 1)

    def test_stale_release_asset_is_not_fetched_and_needs_a_build(self):
        _, env = self.pinned_release(stale=True)
        (self.root / "hosted/Otzaria/editions/releases/download/set-1/edition.json.zst").unlink()
        result = self.release("v2-edition", env)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("was built for other inputs", result.stdout)
        plan = json.loads((self.root / "build/fixed-page-build-plan.json").read_text())
        self.assertTrue(plan[0]["needsBuild"])

    def test_missing_or_altered_release_asset_fails_the_step(self):
        pin, env = self.pinned_release()
        asset = self.root / "hosted/Otzaria/editions/releases/download/set-1/edition.json.zst"
        data = asset.read_bytes()
        for name, content in (("altered", data[:-1] + bytes([data[-1] ^ 1])), ("missing", None)):
            with self.subTest(name):
                if content is None:
                    asset.unlink()
                else:
                    asset.write_bytes(content)
                result = self.release("v2-edition", env)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("could not be fetched and verified", result.stdout)
                self.assertFalse((self.root / "build/fixed-page-build-plan.json").exists())
        (self.root / "tool/fixed_page_release_assets.py").unlink()
        asset.write_bytes(data)
        result = self.release("v2-edition", env)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("no release asset fetcher", result.stdout)

    def test_historical_payload_requires_a_readable_pre8_stamp(self):
        (self.root / "tool/fixed_pages.py").unlink()
        self.assertNotEqual(self.release("").returncode, 0)
        with contextlib.closing(sqlite3.connect(self.db_path)) as db, db:
            db.execute("UPDATE schema_meta SET value='7'")
        self.assertEqual(self.release("").returncode, 0)
        self.db_path.unlink()
        self.assertNotEqual(self.release("").returncode, 0)
        self.assertFalse(self.db_path.exists())


@unittest.skipUnless(shutil.which("zstd") and shutil.which("unzstd") and shutil.which("jq"),
                     "requires zstd and jq")
class FixedPageReleaseGateTest(ReleaseCheckout, unittest.TestCase):
    """The release gate reads the previous release database, verified, from prefetch or download."""

    def setUp(self):
        super().setUp()
        self.fixtures = self.root / "gh-fixtures"
        (self.fixtures / "releases").mkdir(parents=True)
        # A later prerelease at the same commit; v2-edition stays the latest stable release.
        self.git("tag", "v3-latest")
        bin_dir = self.root / "stub-bin"
        bin_dir.mkdir()
        (bin_dir / "gh").write_text(GH_STUB.replace("python3", sys.executable, 1), encoding="utf-8")
        (bin_dir / "gh").chmod(0o755)
        self.path = f"{bin_dir}{os.pathsep}{os.environ['PATH']}"
        # v2-edition served "edition" as ready; v3-latest had already lost it.
        self.archive = self.release_db("v2-edition", ready=True)
        self.release_db("v3-latest", ready=False)
        with contextlib.closing(sqlite3.connect(self.db_path)) as db, db:
            for table in json.loads((ROOT / "fixed-page-schema.json").read_text(encoding="utf-8"))["tables"]:
                db.execute(table["ddl"])

    def release_db(self, tag, ready):
        database = self.root / "runner-temp-previous.db"
        with contextlib.closing(sqlite3.connect(database)) as db, db:
            db.executescript("""
                CREATE TABLE book(id INTEGER PRIMARY KEY,title TEXT,contentHash INTEGER);
                INSERT INTO book VALUES(102,'book',5);
            """)
            for table in json.loads((ROOT / "fixed-page-schema.json").read_text(encoding="utf-8"))["tables"]:
                db.execute(table["ddl"])
            if ready:
                db.execute("""INSERT INTO fixed_page_edition VALUES('edition','t',1,
                    '{"books":[102],"reviewedArtifact":{"requiredRenderer":"0.2.0"}}','h','h')""")
                db.execute("INSERT INTO fixed_page_dependency VALUES('edition',102,'5')")
                db.execute("INSERT INTO fixed_page_page VALUES('edition','volume','1',0,'{}','hash','[]')")
        (self.fixtures / "assets" / tag).mkdir(parents=True)
        archive = self.fixtures / "assets" / tag / "seforim-schema8.db.zst"
        subprocess.run(["zstd", "-q", str(database), "-o", str(archive)], check=True)
        database.unlink()
        self.publish(tag, archive.read_bytes())
        return archive

    def publish(self, tag, payload):
        digest = "sha256:" + hashlib.sha256(payload).hexdigest()
        release = {"assets": [{"name": "seforim-schema8.db.zst", "size": len(payload), "digest": digest}]}
        (self.fixtures / "releases" / f"{tag}.json").write_text(json.dumps(release), encoding="utf-8")

    def gate(self, tag, allow="", stable="", has_prev=None):
        (self.fixtures / "calls.log").unlink(missing_ok=True)
        has_prev = has_prev if has_prev is not None else ("true" if tag else "false")
        result = subprocess.run(["bash", str(GATE_SCRIPT), tag, stable], cwd=self.root, text=True, capture_output=True, env={
            **os.environ, "PATH": self.path, "RUNNER_TEMP": str(self.root / "runner-temp"),
            "GITHUB_REPOSITORY": "owner/library", "GH_FIXTURES": str(self.fixtures), "HAS_PREV": has_prev,
            "FIXED_PAGE_ALLOW_REGRESSION": allow})
        self.assertEqual(list((self.root / "runner-temp").iterdir()), [])
        log = self.fixtures / "calls.log"
        return result, log.read_text(encoding="utf-8").splitlines() if log.exists() else []

    def prefetch(self, verdict="ok"):
        directory = self.root / "prefetch/v2-edition"
        directory.mkdir(parents=True, exist_ok=True)
        shutil.copy(self.archive, directory / "seforim.db.zst")
        (directory / ".done").write_text(f"{verdict}\nreport\n", encoding="utf-8")

    def test_no_previous_editions_needs_no_release_read(self):
        for tag in ("", "v1-before"):
            with self.subTest(tag=tag):
                result, calls = self.gate(tag, allow="edition")
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertEqual(calls, [])

    def test_verified_prefetch_feeds_the_gate(self):
        self.prefetch()
        result, calls = self.gate("v2-edition")
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("edition edition was ready", result.stderr)
        self.assertEqual([c.split()[0] for c in calls], ["api"])
        result, _ = self.gate("v2-edition", allow="edition")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(json.loads((self.root / "build/fixed-page-gate.json").read_text())["allowed"], ["edition"])

    def test_incomplete_prefetch_is_replaced_by_a_verified_download(self):
        self.prefetch("failed")
        result, calls = self.gate("v2-edition", allow="edition")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("release download v2-edition", " | ".join(calls))

    def test_download_that_does_not_match_the_release_digest_fails(self):
        self.publish("v2-edition", b"other bytes")
        result, _ = self.gate("v2-edition", allow="edition")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("does not match its published size and SHA-256", result.stdout)


    def test_discovery_result_must_agree_with_the_previous_tag(self):
        for tag, has_prev in (("", "true"), ("v2-edition", "false"), ("v2-edition", ""), ("", "maybe")):
            with self.subTest(tag=tag, has_prev=has_prev):
                result, calls = self.gate(tag, has_prev=has_prev)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(calls, [])

    def test_latest_stable_release_is_compared_as_well(self):
        self.prefetch()
        # Against the latest release alone, nothing regressed.
        self.assertEqual(self.gate("v3-latest")[0].returncode, 0)
        result, calls = self.gate("v3-latest", stable="v2-edition")
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("edition edition was ready", result.stderr)
        self.assertEqual(sorted(c for c in calls if c.startswith("api")),
                         ["api repos/owner/library/releases/tags/v2-edition", "api repos/owner/library/releases/tags/v3-latest"])
        self.assertEqual(self.gate("v3-latest", stable="v2-edition", allow="edition")[0].returncode, 0)
        # The same tag twice is read once.
        _, calls = self.gate("v2-edition", stable="v2-edition", allow="edition")
        self.assertEqual(len([c for c in calls if c.startswith("api")]), 1)


if __name__ == "__main__":
    unittest.main()
