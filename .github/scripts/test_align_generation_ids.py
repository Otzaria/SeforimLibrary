#!/usr/bin/env python3
"""Tests for align_generation_ids.py (synthetic DBs) and its workflow step."""
from __future__ import annotations

import io
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
import unittest.mock
from contextlib import redirect_stdout
from functools import cache
from pathlib import Path

import yaml

SCRIPTS_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPTS_DIR))
import align_generation_ids as align  # noqa: E402

WORKFLOW = SCRIPTS_DIR.parent / "workflows" / "manual-generate-release.yml"
ALIGN_STEP = "Align generation ids with the previous release"
LEGACY = ["אחרונים", "ראשונים", 'חז"ל', "מחברי זמננו", "תורה שבכתב"]


@cache
def release_steps():
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    steps = workflow["jobs"]["build-and-release"]["steps"]
    return {step["name"]: step for step in steps if "name" in step}


def make_db(path: Path, names: list[str], links: list[tuple[int, str]] | None = None, version: int = 41) -> None:
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE book (id INTEGER PRIMARY KEY, title TEXT);
        CREATE TABLE schema_meta (key TEXT PRIMARY KEY NOT NULL, value TEXT NOT NULL);
        CREATE TABLE generation (id INTEGER PRIMARY KEY NOT NULL, name TEXT NOT NULL UNIQUE);
        CREATE TABLE book_generation (
            bookId INTEGER NOT NULL, generationId INTEGER NOT NULL,
            PRIMARY KEY (bookId, generationId),
            FOREIGN KEY (bookId) REFERENCES book(id) ON DELETE CASCADE,
            FOREIGN KEY (generationId) REFERENCES generation(id) ON DELETE CASCADE);
        CREATE INDEX idx_book_generation_generation ON book_generation(generationId);
        """
    )
    conn.executemany("INSERT INTO schema_meta VALUES (?,?)", [("db_version", str(version)), ("db_schema_version", "7")])
    for name in names:  # rowids in first-appearance order, like the generator
        conn.execute("INSERT INTO generation(name) VALUES (?)", (name,))
    ids = {n: i for i, n in conn.execute("SELECT id, name FROM generation")}
    for book_id, name in links or []:
        conn.execute("INSERT OR IGNORE INTO book(id, title) VALUES (?, ?)", (book_id, f"b{book_id}"))
        conn.execute("INSERT INTO book_generation VALUES (?, ?)", (book_id, ids[name]))
    conn.commit()
    conn.close()


def rows(path: Path) -> tuple[dict[str, int], set[tuple[int, str]]]:
    conn = sqlite3.connect(path)
    gens = {n: i for i, n in conn.execute("SELECT id, name FROM generation")}
    pairs = set(
        conn.execute(
            "SELECT bg.bookId, g.name FROM book_generation bg JOIN generation g ON g.id = bg.generationId"
        )
    )
    conn.close()
    return gens, pairs


class AlignGenerationIdsTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.anchor = self.dir / "anchor.db"
        self.db = self.dir / "new.db"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def run_align(self) -> str:
        out = io.StringIO()
        with redirect_stdout(out):
            rc = align.main(["--db", str(self.db), "--anchor", str(self.anchor), "--anchor-label", "v41"])
        self.assertEqual(rc, 0)
        return out.getvalue()

    def test_new_generation_takes_the_next_id_and_the_rest_keep_theirs(self) -> None:
        # Run 47563770338: "גאונים" first appears before "תורה שבכתב".
        make_db(self.anchor, LEGACY, [(1, "אחרונים"), (2, "תורה שבכתב")])
        links = [(1, "אחרונים"), (2, "תורה שבכתב"), (3, "גאונים"), (4, 'חז"ל')]
        make_db(self.db, LEGACY[:4] + ["גאונים", "תורה שבכתב"], links)
        self.assertEqual(rows(self.db)[0]["תורה שבכתב"], 6)

        out = self.run_align()
        gens, pairs = rows(self.db)
        self.assertEqual(gens, {**{n: i + 1 for i, n in enumerate(LEGACY)}, "גאונים": 6})
        self.assertEqual(pairs, set(links))
        self.assertIn("1 new (גאונים)", out)
        self.assertIn("aligned 2 generation id(s)", out)

    def test_matching_ids_are_left_alone(self) -> None:
        make_db(self.anchor, LEGACY)
        make_db(self.db, LEGACY, [(1, "ראשונים")])
        self.run_align()
        before = self.db.read_bytes()
        out = self.run_align()
        self.assertIn("aligned 0", out)
        self.assertEqual(self.db.read_bytes(), before)

    def test_a_retired_id_is_never_reused(self) -> None:
        make_db(self.anchor, LEGACY)
        # "מחברי זמננו" (4) is gone; the new name must not take 4 or 5.
        make_db(self.db, ["גאונים", "אחרונים"], [(7, "גאונים"), (8, "אחרונים")])
        out = self.run_align()
        gens, pairs = rows(self.db)
        self.assertEqual(gens, {"אחרונים": 1, "גאונים": 6})
        self.assertEqual(pairs, {(7, "גאונים"), (8, "אחרונים")})
        self.assertIn("no longer used", out)

    def test_several_new_names_keep_the_generator_order(self) -> None:
        make_db(self.anchor, ["a", "b"])
        make_db(self.db, ["x", "a", "y", "b"], [(1, "x"), (2, "y"), (3, "b")])
        self.run_align()
        gens, pairs = rows(self.db)
        self.assertEqual(gens, {"a": 1, "b": 2, "x": 3, "y": 4})
        self.assertEqual(pairs, {(1, "x"), (2, "y"), (3, "b")})

    def test_anchor_without_the_table_starts_a_history(self) -> None:
        sqlite3.connect(self.anchor).close()
        make_db(self.db, ["x", "y"])
        before = rows(self.db)
        self.run_align()
        self.assertEqual(rows(self.db), before)
        self.assertEqual(history(self.db), {"x": 1, "y": 2})

    def test_db_without_book_generation_still_aligns(self) -> None:
        make_db(self.anchor, ["a", "b"])
        conn = sqlite3.connect(self.db)
        conn.execute("CREATE TABLE schema_meta (key TEXT PRIMARY KEY NOT NULL, value TEXT NOT NULL)")
        conn.execute("CREATE TABLE generation (id INTEGER PRIMARY KEY NOT NULL, name TEXT NOT NULL UNIQUE)")
        conn.executemany("INSERT INTO generation(name) VALUES (?)", [("b",), ("a",)])
        conn.commit()
        conn.close()
        self.run_align()
        self.assertEqual(rows_without_links(self.db), {"a": 1, "b": 2})

    def test_plan_is_a_bijection(self) -> None:
        mapping = align.plan({"a": 3, "b": 9}, [(1, "b"), (2, "c"), (3, "a"), (4, "d")])
        self.assertEqual(mapping, {1: 9, 2: 10, 3: 3, 4: 11})

    def test_retired_ids_survive_more_than_one_release_and_a_return(self) -> None:
        make_db(self.anchor, ["a", "b"])
        make_db(self.db, ["a"])
        self.run_align()
        second = self.dir / "second.db"
        make_db(second, ["c", "a"])
        align.align(str(second), str(self.db), "first")
        self.assertEqual(rows(second)[0], {"a": 1, "c": 3})
        third = self.dir / "third.db"
        make_db(third, ["c", "b", "a"], [(1, "b"), (2, "c")])
        align.align(str(third), str(second), "second")
        self.assertEqual(rows(third), ({"a": 1, "b": 2, "c": 3}, {(1, "b"), (2, "c")}))

    def test_adoption_recovers_a_retired_name_from_an_older_fan_anchor(self) -> None:
        older = self.dir / "older.db"
        make_db(older, ["a", "b"])
        make_db(self.anchor, ["a"])
        make_db(self.db, ["c", "b", "a"])
        align.align(str(self.db), str(self.anchor), "latest", history_paths=[str(older)])
        self.assertEqual(rows(self.db)[0], {"a": 1, "b": 2, "c": 3})

    def test_workflow_step_runs_before_the_db_is_compacted(self) -> None:
        steps = release_steps()
        names = list(steps)
        position = names.index(ALIGN_STEP)
        self.assertLess(names.index("Apply LINKER links (Phase-2)"), position)
        self.assertLess(position, names.index("Compact Seforim Database (VACUUM INTO)"))
        self.assertLess(position, names.index("Produce + verify patch fan"))
        self.assertEqual(steps[ALIGN_STEP]["if"], "steps.resume.outputs.resume != 'true'")
        body = steps[ALIGN_STEP]["run"]
        self.assertIn("python3 .pipeline-control/.github/scripts/align_generation_ids.py", body)
        self.assertIn('--seed-tag "${ALLOCATOR_SEED_TAG:-}"', body)
        self.assertIn('--prefetch-dir prefetch', body)

    def test_invalid_history_is_rejected_without_changing_the_generated_db(self) -> None:
        make_db(self.anchor, ["a", "b"])
        make_db(self.db, ["b", "a"])
        invalid = [
            '{"version":1,"ids":{"a":1,"a":2}}',
            '{"version":1,"version":1,"ids":{}}',
            '{"version":true,"ids":{"a":1,"b":2}}',
            '{"version":2,"ids":{"a":1,"b":2}}',
            '{"version":1,"ids":{"a":1,"b":1}}',
            '{"version":1,"ids":{"a":0,"b":2}}',
            '{"version":1,"ids":{"a":true,"b":2}}',
            '{"version":1,"ids":{"a":1.0,"b":2}}',
            '{"version":1,"ids":{"a":-1,"b":2}}',
            '{"version":1,"ids":{"a":1}}',
            '{"version":1,"ids":{"a":1,"b":2},"extra":0}',
            '[]', '{',
        ]
        for value in invalid:
            with self.subTest(value=value):
                with sqlite3.connect(self.anchor) as conn:
                    conn.execute("INSERT OR REPLACE INTO schema_meta VALUES (?,?)", (align.HISTORY_KEY, value))
                before = self.db.read_bytes()
                with self.assertRaises(RuntimeError):
                    align.align(str(self.db), str(self.anchor), "bad")
                self.assertEqual(self.db.read_bytes(), before)

    def test_current_history_and_anchor_must_agree(self) -> None:
        make_db(self.anchor, ["a", "b"])
        make_db(self.db, ["b", "a"])
        with sqlite3.connect(self.db) as conn:
            conn.execute("INSERT INTO schema_meta VALUES (?,?)", (align.HISTORY_KEY, '{"version":1,"ids":{"a":2,"b":1}}'))
        before = self.db.read_bytes()
        with self.assertRaisesRegex(RuntimeError, "conflicting"):
            align.align(str(self.db), str(self.anchor), "bad")
        self.assertEqual(self.db.read_bytes(), before)

    def test_unknown_history_version_is_not_ignored(self) -> None:
        make_db(self.anchor, ["a"])
        make_db(self.db, ["b", "a"])
        with sqlite3.connect(self.anchor) as conn:
            conn.execute("INSERT INTO schema_meta VALUES ('otzaria.generation_ids.v2','{}')")
        before = self.db.read_bytes()
        with self.assertRaisesRegex(RuntimeError, "unsupported"):
            align.align(str(self.db), str(self.anchor), "bad")
        self.assertEqual(self.db.read_bytes(), before)

    def test_id_overflow_is_rejected_before_writes(self) -> None:
        make_db(self.anchor, ["a"])
        with sqlite3.connect(self.anchor) as conn:
            conn.execute("UPDATE generation SET id=?", (align.MAX_ID,))
        make_db(self.db, ["a", "b"])
        before = self.db.read_bytes()
        with self.assertRaisesRegex(RuntimeError, "exhausted"):
            align.align(str(self.db), str(self.anchor), "full")
        self.assertEqual(self.db.read_bytes(), before)

    def test_negative_and_zero_generated_ids_are_rejected(self) -> None:
        make_db(self.anchor, ["a", "b"])
        make_db(self.db, ["b", "a"])
        for gid in (0, -1):
            with self.subTest(gid=gid):
                with sqlite3.connect(self.db) as conn:
                    conn.execute("UPDATE generation SET id=? WHERE name='a'", (gid,))
                before = self.db.read_bytes()
                with self.assertRaisesRegex(RuntimeError, "positive"):
                    align.align(str(self.db), str(self.anchor), "bad")
                self.assertEqual(self.db.read_bytes(), before)

    def test_dangling_book_reference_rolls_back_both_ids_and_history(self) -> None:
        make_db(self.anchor, ["a", "b"])
        make_db(self.db, ["b", "a"], [(1, "a")])
        with sqlite3.connect(self.db) as conn:
            conn.execute("UPDATE book_generation SET bookId=999")
        before = self.db.read_bytes()
        with self.assertRaisesRegex(RuntimeError, "dangling"):
            align.align(str(self.db), str(self.anchor), "bad")
        self.assertEqual(self.db.read_bytes(), before)

    def test_history_write_failure_rolls_back_the_already_renumbered_rows(self) -> None:
        make_db(self.anchor, ["a", "b"])
        make_db(self.db, ["b", "a"], [(1, "a")])
        with sqlite3.connect(self.db) as conn:
            conn.execute("CREATE TRIGGER reject_history BEFORE INSERT ON schema_meta BEGIN SELECT RAISE(ABORT,'test history failure'); END")
        before = self.db.read_bytes()
        with self.assertRaisesRegex(sqlite3.IntegrityError, "test history failure"):
            align.align(str(self.db), str(self.anchor), "bad")
        self.assertEqual(self.db.read_bytes(), before)

    def test_a_missing_target_is_not_silently_created(self) -> None:
        make_db(self.anchor, ["a"])
        with self.assertRaises(sqlite3.OperationalError):
            align.align(str(self.db), str(self.anchor), "missing")
        self.assertFalse(self.db.exists())


def rows_without_links(path: Path) -> dict[str, int]:
    conn = sqlite3.connect(path)
    try:
        return {n: i for i, n in conn.execute("SELECT id, name FROM generation")}
    finally:
        conn.close()


def history(path: Path) -> dict[str, int]:
    with sqlite3.connect(path) as conn:
        return align.stored_history(conn)


STUB_GH = r'''
import json, os, pathlib, shutil, sys
args = sys.argv[1:]
with open(os.environ['GH_CALL_LOG'], 'a') as stream:
    stream.write(json.dumps(args) + '\n')
root = pathlib.Path(os.environ['GH_FIXTURE_ROOT'])
if args[0] == 'api':
    tag = args[1].rsplit('/', 1)[1]
    if os.environ.get('FAIL_API') == tag:
        sys.exit('HTTP 503')
    print((root / tag / 'release.json').read_text())
elif args[:2] == ['release', 'download']:
    tag = args[2]
    if os.environ.get('FAIL_DOWNLOAD') == tag:
        sys.exit('HTTP 503')
    name = args[args.index('--pattern') + 1]
    source = root / tag / name
    if not source.is_file():
        sys.exit('no matching asset')
    if '-O' in args:
        output = args[args.index('-O') + 1]
        if output == '-':
            marker = root / '.stdout-failed-once'
            if os.environ.get('FAIL_STDOUT_ONCE') and not marker.exists():
                marker.touch()
                sys.stdout.write('{"size":')
                sys.stderr.write('i/o timeout\n')
                sys.exit(1)
            sys.stdout.buffer.write(source.read_bytes())
        else:
            shutil.copyfile(source, output)
    else:
        shutil.copyfile(source, pathlib.Path(args[args.index('--dir') + 1]) / name)
else:
    sys.exit('unexpected gh command')
'''


@unittest.skipUnless(shutil.which('zstd') and shutil.which('unzstd'), 'zstd CLI unavailable')
class ReleaseAlignmentTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.assets = self.root / 'assets'
        self.assets.mkdir()
        bin_dir = self.root / 'bin'
        bin_dir.mkdir()
        stub = bin_dir / 'gh'
        stub.write_text(f'#!{sys.executable}\n' + STUB_GH)
        stub.chmod(0o755)
        (self.root / '.pipeline-control').symlink_to(SCRIPTS_DIR.parents[1], target_is_directory=True)
        self.runner = self.root / 'runner'
        self.runner.mkdir()
        self.plan = self.runner / 'patch-fan-anchors.tsv'
        self.plan.write_text('ANCHOR\t1\t41\tv41\nANCHOR\t2\t40\tv40\n')
        self.db = self.root / 'build/seforim.db'
        self.db.parent.mkdir()
        make_db(self.db, ['c', 'b', 'a'], [(1, 'b'), (2, 'c')], version=42)
        self.add_release('v41', ['a', 'b'])
        self.add_release('v40', ['a', 'b'])
        self.env = {
            **os.environ, 'PATH': str(bin_dir) + os.pathsep + os.environ['PATH'],
            'RUNNER_TEMP': str(self.runner), 'GH_FIXTURE_ROOT': str(self.assets),
            'GH_CALL_LOG': str(self.root / 'gh.log'), 'GITHUB_REPOSITORY': 'test/repo',
            'ALLOCATOR_SEED_TAG': 'v41', 'HAS_PREV': 'true',
            'XDG_CACHE_HOME': str(self.root / 'cache'),
        }

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def add_release(self, tag, names, *, split=False, version=None):
        folder = self.assets / tag
        folder.mkdir(exist_ok=True)
        db = folder / 'source.db'
        db.unlink(missing_ok=True)
        make_db(db, names, version=version if version is not None else int(tag[1:]))
        archive = folder / 'seforim-schema7.db.zst'
        subprocess.run(['zstd', '-q', '-f', str(db), '-o', str(archive)], check=True)
        payload = archive.read_bytes()
        size, digest = len(payload), 'sha256:' + hashlib.sha256(payload).hexdigest()
        if split:
            parts = []
            for index, start in enumerate(range(0, size, max(1, size // 2))):
                part = folder / f'{archive.name}.part-{index:03}'
                data = payload[start:start + max(1, size // 2)]
                part.write_bytes(data)
                parts.append({'name': part.name, 'sha256': hashlib.sha256(data).hexdigest()})
            manifest = folder / (archive.name + '.manifest.json')
            manifest.write_text(json.dumps({'archive': archive.name, 'size': size, 'sha256': digest[7:], 'parts': parts}))
            archive.unlink()
            asset = {'name': manifest.name}
        else:
            asset = {'name': archive.name, 'size': size, 'digest': digest}
        (folder / 'release.json').write_text(json.dumps({'assets': [asset]}))

    def prefetch(self, tag, *, corrupt=False, verdict='ok'):
        folder = self.root / 'prefetch' / tag
        folder.mkdir(parents=True)
        (folder / '.done').write_text(verdict + '\n')
        payload = (self.assets / tag / 'seforim-schema7.db.zst').read_bytes()
        (folder / 'seforim.db.zst').write_bytes(b'x' * len(payload) if corrupt else payload)

    def run_step(self, **env):
        body = release_steps()[ALIGN_STEP]["run"]
        result = subprocess.run(['bash', '-c', body], cwd=self.root, env={**self.env, **env}, text=True, capture_output=True, timeout=20)
        self.assertFalse(list(self.runner.glob('generation-*')), 'expanded anchor leaked')
        return result

    def calls(self):
        log = self.root / 'gh.log'
        return [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []

    def assert_failed_unchanged(self, **env):
        before = self.db.read_bytes()
        result = self.run_step(**env)
        self.assertNotEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(self.db.read_bytes(), before)
        return result

    def test_failed_prefetch_fetches_the_same_canonical_tag(self):
        self.prefetch('v41', verdict='failed')
        self.prefetch('v40')
        result = self.run_step()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(rows(self.db)[0], {'a': 1, 'b': 2, 'c': 3})
        self.assertTrue(any(call[:3] == ['release', 'download', 'v41'] for call in self.calls()))

    def test_cold_run_downloads_and_verifies_required_anchors(self):
        result = self.run_step()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(history(self.db), {'a': 1, 'b': 2, 'c': 3})

    def test_verified_prefetch_is_preserved_for_the_patch_fan(self):
        self.prefetch('v41')
        self.prefetch('v40')
        result = self.run_step()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertTrue(all(call[0] == 'api' for call in self.calls()))
        self.assertTrue((self.root / 'prefetch/v41/seforim.db.zst').exists())

    def test_corrupt_prefetch_is_replaced_by_a_verified_download(self):
        self.prefetch('v41', corrupt=True)
        result = self.run_step()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertTrue(any(call[:3] == ['release', 'download', 'v41'] for call in self.calls()))

    def test_unavailable_canonical_anchor_never_uses_an_available_older_tag(self):
        self.prefetch('v40')
        for fail in ('FAIL_DOWNLOAD', 'FAIL_API'):
            with self.subTest(failure=fail):
                self.assert_failed_unchanged(**{fail: 'v41'})
        self.assertFalse(any('v40' in arg for call in self.calls() for arg in call))

    def test_missing_historical_anchor_fails_before_db_changes(self):
        self.assert_failed_unchanged(FAIL_DOWNLOAD='v40')

    def test_download_digest_mismatch_fails_before_db_changes(self):
        archive = self.assets / 'v41/seforim-schema7.db.zst'
        archive.write_bytes(b'x' * archive.stat().st_size)
        result = self.assert_failed_unchanged()
        self.assertIn('SHA-256 mismatch', result.stderr)

    def test_missing_published_digest_is_fatal(self):
        path = self.assets / 'v41/release.json'
        value = json.loads(path.read_text())
        del value['assets'][0]['digest']
        path.write_text(json.dumps(value))
        result = self.assert_failed_unchanged()
        self.assertIn('published size and SHA-256', result.stderr)

    @unittest.skipUnless(shutil.which('jq'), 'jq unavailable')
    def test_split_release_asset_is_assembled_and_verified(self):
        self.add_release('v41', ['a', 'b'], split=True)
        result = self.run_step()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(rows(self.db)[0]['b'], 2)

    @unittest.skipUnless(shutil.which('jq'), 'jq unavailable')
    def test_split_alignment_uses_the_real_retry_shim_without_partial_json(self):
        self.add_release('v41', ['a', 'b'], split=True)
        shim_dir = self.root / 'retry-shim'
        shim_dir.mkdir()
        shim = shim_dir / 'gh'
        shutil.copyfile(SCRIPTS_DIR / 'gh_retry_shim.sh', shim)
        shim.chmod(0o755)
        result = self.run_step(PATH=str(shim_dir) + os.pathsep + self.env['PATH'],
                               FAIL_STDOUT_ONCE='yes', GH_RETRY_SLEEP_UNIT='0')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(history(self.db), {'a': 1, 'b': 2, 'c': 3})
        downloads = [call for call in self.calls() if call[:3] == ['release', 'download', 'v41'] and '-O' in call]
        self.assertEqual(len(downloads), 2)
        self.assertIn('--clobber', downloads[1])
        self.assertEqual(list(self.runner.glob('gh-retry.*')), [])

    def test_release_tag_must_match_the_db_version(self):
        self.add_release('v41', ['a', 'b'], version=39)
        result = self.assert_failed_unchanged()
        self.assertIn('db_version', result.stderr)

    def test_conflicting_history_is_not_silently_remapped(self):
        self.add_release('v40', ['b', 'a'])
        result = self.assert_failed_unchanged()
        self.assertIn('conflicting generation lineage', result.stderr)

    def test_adoption_recovers_retired_ids_from_the_older_anchor(self):
        self.add_release('v41', ['a'])
        result = self.run_step()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(rows(self.db)[0], {'a': 1, 'b': 2, 'c': 3})

    def reset_db(self):
        self.db.unlink()
        make_db(self.db, ['c', 'b', 'a'], [(1, 'b'), (2, 'c')], version=42)
        (self.root / 'gh.log').unlink(missing_ok=True)

    def cache_entries(self):
        return sorted((self.root / 'cache/seforimlibrary/generation-history').glob('*'))

    def warm_cache(self):
        result = self.run_step()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        aligned = self.db.read_bytes()
        self.reset_db()
        return aligned

    def assert_full_path(self, aligned):
        result = self.run_step()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(self.db.read_bytes(), aligned)
        downloaded = {call[2] for call in self.calls() if call[:2] == ['release', 'download']}
        self.assertEqual(downloaded, {'v41', 'v40'}, result.stdout)
        self.reset_db()

    def test_a_published_db_is_expanded_once_and_its_history_reused(self):
        aligned = self.warm_cache()
        result = self.run_step(FAIL_DOWNLOAD='v41')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertTrue(all(call[0] == 'api' for call in self.calls()), self.calls())
        self.assertEqual(self.db.read_bytes(), aligned)
        self.assertEqual(len(self.cache_entries()), 2)

    def test_the_cached_history_is_the_one_the_db_yields(self):
        source = self.assets / 'v41/source.db'
        with sqlite3.connect(source) as conn:
            conn.execute('INSERT INTO schema_meta VALUES (?,?)', (
                align.HISTORY_KEY, json.dumps({'version': 1, 'ids': {'retired "ת': 9, 'b': 2, 'a': 1}})))
        expected = align.read_history(source, 'v41', expected_version=41)
        digest = 'sha256:' + '0' * 64
        with unittest.mock.patch.dict(os.environ, {'XDG_CACHE_HOME': str(self.root / 'cache')}):
            align.store_history(digest, 41, expected)
            self.assertEqual(list(align.cached_history(digest, 41).items()), list(expected.items()))
            self.assertIsNone(align.cached_history(digest, 42))
            self.assertIsNone(align.cached_history('sha256:' + '1' * 64, 41))

    def test_an_unusable_cache_entry_reads_the_release_again(self):
        aligned = self.warm_cache()
        good = {path: path.read_text(encoding='utf-8') for path in self.cache_entries()}
        self.assertEqual(len(good), 2)

        def resealed(text, **changes):
            body = json.dumps({**json.loads(text.split('\n', 1)[1]), **changes})
            return hashlib.sha256(body.encode()).hexdigest() + '\n' + body

        damage = {
            'empty': lambda text: '',
            'truncated': lambda text: text[:-3],
            'altered id': lambda text: text.replace('"b": 2', '"b": 7'),
            'other reader': lambda text: resealed(text, reader='old'),
            'other version': lambda text: resealed(text, db_version=1),
            'other archive': lambda text: resealed(text, archive='sha256:' + '0' * 64),
            'invalid ids': lambda text: resealed(text, ids={'a': 1, 'b': 1}),
            'not an object': lambda text: hashlib.sha256(b'[]').hexdigest() + '\n[]',
        }
        for name, change in damage.items():
            with self.subTest(damage=name):
                for path, text in good.items():
                    self.assertNotEqual(change(text), text)
                    path.write_text(change(text), encoding='utf-8')
                self.assert_full_path(aligned)
                self.assertEqual({path: path.read_text(encoding='utf-8') for path in self.cache_entries()}, good)

    def test_an_unwritable_cache_does_not_fail_the_step(self):
        (self.root / 'cache').write_text('not a directory')
        result = self.run_step()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn('could not cache', result.stdout)
        self.assertEqual(history(self.db), {'a': 1, 'b': 2, 'c': 3})

    def test_a_rejected_db_is_not_cached(self):
        self.add_release('v41', ['a', 'b'], version=39)
        self.assert_failed_unchanged()
        self.assertEqual(self.cache_entries(), [])

    def test_the_cache_keeps_the_most_recent_entries(self):
        with unittest.mock.patch.dict(os.environ, {'XDG_CACHE_HOME': str(self.root / 'cache')}), \
                unittest.mock.patch.object(align, 'HISTORY_CACHE_ENTRIES', 2):
            digests = [f'sha256:{index:064x}' for index in range(3)]
            for age, digest in zip((300, 200), digests):
                align.store_history(digest, 41, {'a': 1})
                stamp = align.history_cache_entry(digest).stat().st_mtime - age
                os.utime(align.history_cache_entry(digest), (stamp, stamp))
            self.assertEqual(align.cached_history(digests[0], 41), {'a': 1})  # a hit refreshes it
            align.store_history(digests[2], 41, {'a': 1})
            self.assertIsNone(align.cached_history(digests[1], 41))
            self.assertEqual(len(self.cache_entries()), 2)

    def test_plan_order_does_not_choose_the_canonical_anchor(self):
        self.plan.write_text('ANCHOR\t2\t40\tv40\nANCHOR\t1\t41\tv41\n')
        result = self.run_step()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(self.calls()[0], ['api', 'repos/test/repo/releases/tags/v41'])

    def test_missing_plan_does_not_become_a_first_release(self):
        self.plan.unlink()
        self.assert_failed_unchanged()

    def test_missing_seed_or_discovery_is_fatal(self):
        for env in ({'ALLOCATOR_SEED_TAG': ''}, {'HAS_PREV': ''}):
            with self.subTest(env=env):
                self.assert_failed_unchanged(**env)
        self.assertEqual(self.calls(), [])

    def test_first_release_initializes_history_without_network(self):
        self.plan.unlink()
        result = self.run_step(ALLOCATOR_SEED_TAG='', HAS_PREV='false')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(history(self.db), {'c': 1, 'b': 2, 'a': 3})
        self.assertEqual(self.calls(), [])


if __name__ == "__main__":
    unittest.main()
