import hashlib
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name("input_cache.py")
WORKFLOW = Path(__file__).parents[1] / "workflows" / "manual-generate-release.yml"


class InputCacheTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.cache = self.tmp / "cache"
        self.env = {**os.environ, "INPUT_CACHE_DIR": str(self.cache)}

    def run_cli(self, *args, **env):
        return subprocess.run([sys.executable, str(SCRIPT), *map(str, args)],
                              env={**self.env, **env}, capture_output=True, text=True)

    def archive(self, name, data):
        path = self.tmp / name
        path.write_bytes(data)
        return path, hashlib.sha256(data).hexdigest()

    def test_store_then_a_verified_hit_materialises_a_private_path(self):
        src, key = self.archive("sefaria.tar.zst", b"archive" * 1000)
        self.assertEqual(self.run_cli("lookup", "--sha256", key, "--dest", self.tmp / "a").returncode, 3)
        stored = self.run_cli("store", "--sha256", key, "--src", src)
        self.assertEqual(stored.returncode, 0, stored.stderr)
        entry = self.cache / f"{key}.blob"
        self.assertEqual(stat.S_IMODE(entry.stat().st_mode), 0o444)
        dest = self.tmp / "attempt" / "sefaria.tar.zst"
        dest.parent.mkdir()
        hit = self.run_cli("lookup", "--sha256", key, "--dest", dest)
        self.assertEqual(hit.returncode, 0, hit.stderr)
        self.assertIn("input cache hit", hit.stdout)
        self.assertEqual(dest.read_bytes(), src.read_bytes())
        # The attempt's name survives an eviction of the cache's name.
        entry.unlink()
        self.assertEqual(dest.read_bytes(), src.read_bytes())
        # Never over an existing path.
        self.assertNotEqual(self.run_cli("lookup", "--sha256", key, "--dest", dest).returncode, 0)

    def test_a_truncated_or_replaced_entry_is_evicted_not_served(self):
        src, key = self.archive("otzaria.zip", b"zip" * 5000)
        self.assertEqual(self.run_cli("store", "--sha256", key, "--src", src).returncode, 0)
        entry = self.cache / f"{key}.blob"
        for damage in (lambda: entry.write_bytes(entry.read_bytes()[:100]),
                       lambda: entry.write_bytes(b"x" * 15000)):
            os.chmod(entry, 0o644)
            damage()
            dest = self.tmp / f"dest-{time.monotonic_ns()}"
            miss = self.run_cli("lookup", "--sha256", key, "--dest", dest)
            self.assertEqual(miss.returncode, 3, miss.stdout + miss.stderr)
            self.assertIn("evicted, downloading again", miss.stdout)
            self.assertFalse(entry.exists())
            self.assertFalse(dest.exists())
            # The stored entry shared the download's inode (read-only for both), so a
            # fresh download is what gets stored again.
            src.unlink()
            src, _ = self.archive("otzaria.zip", b"zip" * 5000)
            self.assertEqual(self.run_cli("store", "--sha256", key, "--src", src).returncode, 0)

    def test_only_bytes_matching_the_pin_are_stored(self):
        src, key = self.archive("fordb.zip", b"rules")
        wrong = self.run_cli("store", "--sha256", "0" * 64, "--src", src)
        self.assertNotEqual(wrong.returncode, 0)
        self.assertIn("refusing to cache", wrong.stderr)
        self.assertEqual(list(self.cache.glob("*.blob")), [])
        self.assertNotEqual(self.run_cli("lookup", "--sha256", "ABC", "--dest", self.tmp / "x").returncode, 0)

    def test_the_cap_evicts_least_recently_used_entries(self):
        keys = []
        for index in range(3):
            src, key = self.archive(f"a{index}", bytes([index]) * 600)
            self.assertEqual(self.run_cli("store", "--sha256", key, "--src", src,
                                          INPUT_CACHE_MAX_GIB=str(1500 / (1 << 30))).returncode, 0)
            keys.append(key)
            time.sleep(0.02)
        remaining = {p.stem for p in self.cache.glob("*.blob")}
        self.assertEqual(remaining, {keys[1], keys[2]})
        # A hit refreshes recency: the next store evicts the other one.
        self.assertEqual(self.run_cli("lookup", "--sha256", keys[1], "--dest", self.tmp / "hit").returncode, 0)
        time.sleep(0.02)
        src, key = self.archive("a3", b"\x03" * 600)
        self.run_cli("store", "--sha256", key, "--src", src, INPUT_CACHE_MAX_GIB=str(1500 / (1 << 30)))
        self.assertEqual({p.stem for p in self.cache.glob("*.blob")}, {keys[1], key})

    def test_the_workflow_helper_downloads_once_and_verifies_every_byte(self):
        if shutil.which("bash") is None or shutil.which("sha256sum") is None:  # pragma: no cover
            self.skipTest("bash/sha256sum unavailable")
        workflow = WORKFLOW.read_text(encoding="utf-8")
        helper = workflow.split("          cached_input() {", 1)[1].split("\n          }\n", 1)[0]
        control = self.tmp / ".pipeline-control" / ".github" / "scripts"
        control.mkdir(parents=True)
        shutil.copy(SCRIPT, control / "input_cache.py")
        data = b"pinned archive" * 100
        key = hashlib.sha256(data).hexdigest()

        def run(dest, payload):
            (self.tmp / "payload").write_bytes(payload)
            script = ("set -euo pipefail\ncached_input() {" + helper + "\n}\n"
                      'fetch() { echo fetched >> calls; cp payload "$DEST"; }\n'
                      'cached_input "$KEY" "$DEST" fetch\n')
            return subprocess.run(["bash", "-c", script], cwd=self.tmp, capture_output=True, text=True,
                                  env={**self.env, "KEY": key, "DEST": str(dest)})

        first = run(self.tmp / "a1", data)
        self.assertEqual(first.returncode, 0, first.stderr)
        again = run(self.tmp / "a2", b"must not be fetched")
        self.assertEqual(again.returncode, 0, again.stderr)
        self.assertEqual((self.tmp / "calls").read_text().split(), ["fetched"])
        self.assertEqual((self.tmp / "a2").read_bytes(), data)
        # A download that does not match the pin fails and is never cached.
        (self.cache / f"{key}.blob").unlink()
        bad = run(self.tmp / "a3", b"tampered")
        self.assertNotEqual(bad.returncode, 0)
        self.assertEqual(list(self.cache.glob("*.blob")), [])

    def test_the_build_reads_its_archives_and_seed_through_the_cache(self):
        workflow = WORKFLOW.read_text(encoding="utf-8")
        inputs = workflow.split("      - name: Verify pinned lineage and extract exact inputs\n", 1)[1].split("\n      - ", 1)[0]
        for call in ('cached_input "$SEFARIA_ARCHIVE_SHA" "$INPUTS/sefaria-archive.tar.zst" fetch_sefaria_archive',
                     'cached_input "$OTZARIA_ASSET_SHA" "$INPUTS/otzaria-assets/$OTZARIA_ASSET_NAME" fetch_otzaria_asset',
                     'cached_input "$FORDB_ARCHIVE_SHA" "$FORDB_ARCHIVE" fetch_fordb_archive'):
            self.assertIn(call, inputs)
        # The verification against the pin stays on the download path.
        self.assertIn('echo "$1  $2" | sha256sum -c -', inputs)
        private = workflow.split("      - name: Merge private books\n", 1)[1].split("\n      - ", 1)[0]
        self.assertNotIn("input_cache.py", private)
        seed = workflow.split("      - name: Seed allocator from offset-1 release\n", 1)[1].split("\n      - ", 1)[0]
        self.assertIn('input_cache.py lookup --sha256 "$SEED_SHA" --dest "$SEED_ZST"', seed)
        # The writable seed is a fresh decompression, never a link into the cache;
        # unzstd copies the entry's 0444 mode, so it is made writable explicitly.
        self.assertIn('unzstd -f "$SEED_ZST" -o build/seforim.db.buildstate\n'
                      '            chmod u+w build/seforim.db.buildstate\n', seed)


if __name__ == "__main__":
    unittest.main()
