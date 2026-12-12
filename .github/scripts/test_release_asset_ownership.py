import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

import yaml

SCRIPT = Path(__file__).with_name("verify_release_asset_ownership.py")
WORKFLOW = Path(__file__).parents[1] / "workflows" / "manual-generate-release.yml"
INDEX_WORKFLOW = Path(__file__).parents[1] / "workflows" / "build-library-index.yml"
TAG = "v41-20261126162443"
SOURCE = "a" * 40


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def canonical(value) -> bytes:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode() + b"\n"


class Release:
    """A v41-shaped release: split DB, patches, buildstate, stats; index attached later."""

    def __init__(self, split_db=True):
        self.blobs = {}
        self.assets = []
        db_archive = b"full-db-archive" * 50
        self.db_sha = sha(db_archive)
        payload = {
            "library_stats.json": b'{"schema_version":1}\n',
            "linker-corrections-report.json": b"{}\n",
            "patch-v40-v41.db.zst": b"patch" * 40,
            "patch-v40-v41.db.zst.manifest.json": b'{"m":1}\n',
            "seforim.db.buildstate.zst": b"state" * 30,
        }
        if split_db:
            payload["seforim-schema7.db.zst.part-000"] = db_archive[:400]
            payload["seforim-schema7.db.zst.part-001"] = db_archive[400:]
            payload["seforim-schema7.db.zst.manifest.json"] = json.dumps(
                {"schemaVersion": 1, "archive": "seforim-schema7.db.zst", "size": len(db_archive),
                 "sha256": self.db_sha, "parts": []}).encode()
        else:
            payload["seforim-schema7.db.zst"] = db_archive
        self.provenance = {
            "schema_version": 5,
            "db_schema": {"db_schema_version": 7, "tables": {"line": ["id"]}},
            "assets": [{"name": n, "size": len(b), "sha256": sha(b)}
                       for n, b in sorted(payload.items(), key=lambda i: i[0].encode())],
        }
        self.provenance_bytes = canonical(self.provenance)
        for name, data in payload.items():
            self.add(name, data)
        self.add("build_provenance.json", self.provenance_bytes)

    def add(self, name, data, digest=None):
        asset_id = 1000 + len(self.assets)
        self.blobs[asset_id] = data
        self.assets.append({"id": asset_id, "name": name, "size": len(data),
                            "digest": digest or "sha256:" + sha(data)})

    def drop(self, name):
        self.assets = [item for item in self.assets if item["name"] != name]

    def get(self, name):
        return next(item for item in self.assets if item["name"] == name)

    def attach_index(self, split=True, catalog=False, tag=TAG, db_sha=None, archive_sha=None,
                     stem="otzaria-library-index", extra=None):
        archive = b"index-archive" * 80 + stem.encode()
        archive_sha = archive_sha or sha(archive)
        provenance = {
            "schemaVersion": 1, "libraryReleaseTag": tag,
            "seforimDbZstSha256": db_sha or self.db_sha,
            "indexArchive": "otzaria-library-index.tar.zst", "indexArchiveSha256": archive_sha,
            "indexUncompressedBytes": 5, "catalogueBooks": 8308, "indexSegments": 8,
            "talmudBavliSha256": "b" * 64, "talmudVolumesDigest": "c" * 64, "talmudVolumes": 38,
            "includesPdfBooks": False, "searchEngineVersion": "7.5.3",
            "otzaria": {"repository": "Otzaria/otzaria", "ref": "dev", "sha": "d" * 40, "runId": None},
            "builtBy": {"repository": "Otzaria/SeforimLibrary", "runId": "1"},
            "builtAt": "2026-11-26T20:13:22Z",
        }
        provenance.update(extra or {})
        provenance["indexArchive"] = f"{stem}.tar.zst"
        if catalog:
            catalog_bytes = b'{"catalog":1}'
            provenance.update(sourceCatalogAsset=f"{stem}.source-catalog.json",
                              sourceCatalogSha256=sha(catalog_bytes), sourceCatalogPatchset="p")
            self.add(f"{stem}.source-catalog.json", catalog_bytes)
        self.add(f"{stem}.provenance.json", json.dumps(provenance, indent=2).encode())
        if split:
            parts = [archive[:600], archive[600:]]
            manifest = {"schemaVersion": 1, "archive": f"{stem}.tar.zst",
                        "size": len(archive), "sha256": archive_sha, "parts": []}
            for index, part in enumerate(parts):
                name = f"{stem}.tar.zst.part-{index:03d}"
                manifest["parts"].append({"name": name, "size": len(part), "sha256": sha(part)})
                self.add(name, part)
            self.add(f"{stem}.tar.zst.manifest.json", json.dumps(manifest).encode())
        else:
            self.add(f"{stem}.tar.zst", archive)


class AssetOwnershipTest(unittest.TestCase):
    def run_verifier(self, release: Release):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            blobs = root / "blobs"
            blobs.mkdir()
            for asset_id, data in release.blobs.items():
                (blobs / str(asset_id)).write_bytes(data)
            bin_dir = root / "bin"
            bin_dir.mkdir()
            # Serves only `gh api -H Accept:octet-stream .../releases/assets/<id>`; anything else exits 90.
            stub = bin_dir / "gh"
            stub.write_text(textwrap.dedent(f"""\
                #!{sys.executable}
                import sys
                from pathlib import Path
                args = sys.argv[1:]
                if args[:3] != ["api", "-H", "Accept: application/octet-stream"] or "/releases/assets/" not in args[3]:
                    sys.stderr.write("stub gh: unexpected invocation: %r\\n" % args)
                    raise SystemExit(90)
                sys.stdout.buffer.write(Path({str(blobs)!r}, args[3].rsplit("/", 1)[1]).read_bytes())
                """), encoding="utf-8")
            stub.chmod(0o755)
            (root / "releases.json").write_text(json.dumps([
                {"id": 7, "tag_name": TAG, "draft": False, "target_commitish": SOURCE, "assets": release.assets},
                {"id": 8, "tag_name": "v40-x", "draft": False, "target_commitish": SOURCE, "assets": []},
            ]), encoding="utf-8")
            (root / "provenance.json").write_bytes(release.provenance_bytes)
            env = dict(os.environ, PATH=f"{bin_dir}{os.pathsep}{os.environ['PATH']}")
            return subprocess.run(
                [sys.executable, str(SCRIPT), "--repo", "Otzaria/SeforimLibrary",
                 "--releases", str(root / "releases.json"), "--release-id", "7",
                 "--provenance", str(root / "provenance.json"), "--work", str(root / "work")],
                env=env, capture_output=True, text=True,
            )

    def assert_ok(self, release, expected):
        result = self.run_verifier(release)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn(f"ok: release {TAG} asset ownership: {expected}", result.stdout)

    def assert_refused(self, release, message):
        result = self.run_verifier(release)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("::error::", result.stdout)
        self.assertIn(message, result.stdout)

    def test_exact_replay_before_the_index_is_attached(self):
        self.assert_ok(Release(), "9 DB, 0 index, 0 announcement")

    def test_exact_replay_after_the_split_index_and_announcement_attach(self):
        # The v41 shape: DB-owned + library-changes.md + 4 index assets (v41: 16+1+4=21).
        release = Release()
        release.add("library-changes.md", b"# changes\n")
        release.attach_index(split=True)
        provenance = release.get("otzaria-library-index.provenance.json")
        self.assertNotIn("seforimDbUncompressedBytes", json.loads(release.blobs[provenance["id"]]))
        self.assert_ok(release, "9 DB, 4 index, 1 announcement")

    def test_whole_index_with_catalog_over_a_whole_db(self):
        release = Release(split_db=False)
        release.attach_index(split=False, catalog=True)
        self.assert_ok(release, "7 DB, 3 index, 0 announcement")

    def test_index_accepts_the_current_producers_uncompressed_db_size(self):
        for stem, split, size in (("otzaria-library-index", True, 1),
                                  ("otzaria-library-index", False, 2**36),
                                  ("otzaria-library-index-s12", True, 2**36)):
            with self.subTest(stem=stem, split=split, size=size):
                release = Release()
                release.attach_index(stem=stem, split=split, extra={"seforimDbUncompressedBytes": size})
                self.assert_ok(release, f"9 DB, {4 if split else 2} index, 0 announcement")

    def test_index_rejects_an_invalid_uncompressed_db_size(self):
        for size in (True, False, 0, -1, "1", 1.0, None, [], {}):
            with self.subTest(size=size):
                release = Release()
                release.attach_index(extra={"seforimDbUncompressedBytes": size})
                self.assert_refused(release, "seforimDbUncompressedBytes is not a positive integer")

    def test_uncompressed_db_size_does_not_replace_the_archive_binding(self):
        release = Release()
        release.attach_index(db_sha="e" * 64, extra={"seforimDbUncompressedBytes": 2**36})
        self.assert_refused(release, "field seforimDbZstSha256")

    def test_uncompressed_db_size_does_not_allow_foreign_assets_or_keys(self):
        release = Release()
        release.attach_index(extra={"seforimDbUncompressedBytes": 2**36})
        release.add("otzaria-library-index.extra", b"x")
        self.assert_refused(release, "assets no contract owns: otzaria-library-index.extra")
        release = Release()
        release.attach_index(extra={"seforimDbUncompressedBytes": 2**36, "unknownField": 1})
        self.assert_refused(release, "has an unknown key set")

    def test_missing_changed_or_duplicate_db_assets_still_fail(self):
        missing = Release()
        missing.attach_index()
        missing.drop("seforim.db.buildstate.zst")
        self.assert_refused(missing, "DB asset seforim.db.buildstate.zst is missing")

        changed = Release()
        changed.get("patch-v40-v41.db.zst")["digest"] = "sha256:" + "0" * 64
        self.assert_refused(changed, "DB asset patch-v40-v41.db.zst differs")

        resized = Release()
        resized.get("build_provenance.json")["size"] += 1
        self.assert_refused(resized, "DB asset build_provenance.json differs")

        duplicate = Release()
        duplicate.add("seforim.db.buildstate.zst", b"state" * 30)
        self.assert_refused(duplicate, "duplicate release assets: seforim.db.buildstate.zst")

    def test_a_foreign_asset_is_never_hidden_by_a_prefix(self):
        for name in ("otzaria-library-index.extra", "otzaria-library-index.tar.zst.part-009", "notes.txt"):
            release = Release()
            release.attach_index()
            release.add(name, b"x")
            self.assert_refused(release, f"assets no contract owns: {name}")

    def test_index_assets_without_their_provenance_are_foreign(self):
        release = Release()
        release.attach_index()
        release.drop("otzaria-library-index.provenance.json")
        self.assert_refused(release, "assets no contract owns: otzaria-library-index.tar.zst.manifest.json")

    def test_the_index_must_describe_this_release_and_this_db(self):
        other_tag = Release()
        other_tag.attach_index(tag="v40-20261123094345")
        self.assert_refused(other_tag, "field libraryReleaseTag")

        other_db = Release()
        other_db.attach_index(db_sha="e" * 64)
        self.assert_refused(other_db, "field seforimDbZstSha256")

        other_archive = Release()
        other_archive.attach_index(split=False, archive_sha="f" * 64)
        self.assert_refused(other_archive, "index asset otzaria-library-index.tar.zst differs")

    def test_index_parts_are_verified_against_its_manifest(self):
        changed = Release()
        changed.attach_index()
        changed.get("otzaria-library-index.tar.zst.part-001")["digest"] = "sha256:" + "0" * 64
        self.assert_refused(changed, "index asset otzaria-library-index.tar.zst.part-001 differs")

        partial = Release()
        partial.attach_index()
        partial.drop("otzaria-library-index.tar.zst.part-000")
        self.assert_refused(partial, "index asset otzaria-library-index.tar.zst.part-000 is missing")

        both = Release()
        both.attach_index()
        both.add("otzaria-library-index.tar.zst", b"whole")
        self.assert_refused(both, "the index archive must ship exactly one way")

    def test_downloaded_descriptors_must_match_their_remote_digest(self):
        release = Release()
        release.attach_index()
        release.get("otzaria-library-index.provenance.json")["digest"] = "sha256:" + "0" * 64
        self.assert_refused(release, "downloaded bytes do not match")

    def test_an_undeclared_source_catalog_is_foreign(self):
        release = Release()
        release.attach_index()
        release.add("otzaria-library-index.source-catalog.json", b"{}")
        self.assert_refused(release, "assets no contract owns: otzaria-library-index.source-catalog.json")

    ADDED = {"indexFormat": "otzaria-search-index", "indexSchemaVersion": 12, "minReadableSchemaVersion": 10,
             "lineTextVersion": 4, "semanticModels": {}, "channel": "candidate"}

    def test_a_candidate_slot_is_owned_by_its_own_provenance(self):
        release = Release()
        release.attach_index(extra=dict(self.ADDED, channel="released", promotedBy={"runId": "1"}), catalog=True)
        release.attach_index(stem="otzaria-library-index-s12", extra=self.ADDED, catalog=True)
        release.attach_index(stem="otzaria-library-index-s13", extra=self.ADDED, split=False)
        result = self.run_verifier(release)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_a_candidate_slot_is_held_to_its_own_names(self):
        release = Release()
        release.attach_index(stem="otzaria-library-index-s12", extra=self.ADDED)
        prov = release.get("otzaria-library-index-s12.provenance.json")
        data = json.loads(release.blobs[prov["id"]])
        data["indexArchive"] = "otzaria-library-index.tar.zst"
        release.blobs[prov["id"]] = json.dumps(data).encode()
        prov["digest"] = "sha256:" + sha(release.blobs[prov["id"]])
        prov["size"] = len(release.blobs[prov["id"]])
        self.assert_refused(release, "field indexArchive")
        release = Release()
        release.attach_index(stem="otzaria-library-index-s12", extra=dict(self.ADDED, unknownField=1))
        self.assert_refused(release, "has an unknown key set")
        release = Release()
        release.attach_index()
        release.add("otzaria-library-index-s12.tar.zst", b"stray")
        self.assert_refused(release, "assets no contract owns: otzaria-library-index-s12.tar.zst")

    def test_index_workflow_emits_names_owned_by_the_release_contract(self):
        index = INDEX_WORKFLOW.read_text(encoding="utf-8")
        steps = yaml.safe_load(index)["jobs"]["index"]["steps"]
        engine = next(step["run"] for step in steps if step.get("id") == "engine")
        with tempfile.TemporaryDirectory() as temporary:
            work = Path(temporary)
            (work / "app-identity.json").write_text(json.dumps({
                "searchEngineVersion": "7.0.1", "indexFormat": "otzaria-search-index",
                "indexSchemaVersion": 10, "appVersion": "0.9.98+99803",
            }), encoding="utf-8")
            result = subprocess.run(["bash", "-euo", "pipefail", "-c", engine],
                                    cwd=work, capture_output=True, text=True, timeout=30,
                                    env={"PATH": os.environ["PATH"], "WORK": str(work),
                                         "CHANNEL": "released", "GITHUB_ENV": str(work / "env"),
                                         "GITHUB_OUTPUT": str(work / "outputs")})
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            emitted = dict(line.split("=", 1) for line in (work / "env").read_text().splitlines())
            self.assertEqual(emitted["INDEX_ARCHIVE"], "otzaria-library-index.tar.zst")
            self.assertEqual(emitted["PROVENANCE_ASSET"], "otzaria-library-index.provenance.json")
        verifier = SCRIPT.read_text(encoding="utf-8")
        for key in ("libraryReleaseTag", "seforimDbZstSha256", "seforimDbUncompressedBytes", "indexArchive", "indexArchiveSha256",
                    "indexUncompressedBytes", "catalogueBooks", "indexSegments", "talmudBavliSha256",
                    "talmudVolumesDigest", "talmudVolumes", "includesPdfBooks", "searchEngineVersion",
                    "otzaria", "builtBy", "builtAt", "indexFormat", "indexSchemaVersion",
                    "minReadableSchemaVersion", "lineTextVersion", "semanticModels", "channel"):
            self.assertIn(f"--arg {key} " if f"--arg {key} " in index else f"{key}:", index)
            self.assertIn(f'"{key}"', verifier)
        workflow = WORKFLOW.read_text(encoding="utf-8")
        lookup = workflow.split("      - name: Find and verify exact provenance\n", 1)[1].split("\n      - ", 1)[0]
        self.assertIn("python3 .github/scripts/verify_release_asset_ownership.py", lookup)
        self.assertNotIn('select(.name!="library-changes.md")', lookup)


if __name__ == "__main__":
    unittest.main()
