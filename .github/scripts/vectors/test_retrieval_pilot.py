"""Pilot orchestration with real plan/shard hashes and isolated process fixtures.

The executable fixtures model tool results, not numerical qualification. The
same generated subset is additionally exercised against built Rust tools in
the integration verification; production never substitutes these fixtures.
"""
import copy
import hashlib
import json
from pathlib import Path
import struct
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import model_package
import pipeline_state as state
import retrieval_pilot as pilot
import vector_shard as vs


TOOL = r'''
import hashlib,json,os,sys
from pathlib import Path
root=Path(__file__).parent
args=sys.argv[1:]
with (root/'calls.jsonl').open('a') as stream: stream.write(json.dumps(args)+'\n')
def flag(name): return args[args.index(name)+1]
def read(path): return json.loads(Path(path).read_text())
def write(path,value):
    path=Path(path); path.parent.mkdir(parents=True,exist_ok=True); path.write_text(json.dumps(value))
if args[0]=='warehouse-add':
    assert Path(os.environ['TMPDIR'])==Path(flag('--warehouse')).parent
    shard=Path(flag('--shards')); manifest=read(shard/'shard-manifest.json')
    assert manifest['records']<=1024
    if '--plan' in args:
        # As the sidecar does: given a plan, the shards must cover all of its embed.jsonl.
        held=read(Path(flag('--plan'))/'embed-manifest.json')['records']
        if manifest['skip']!=0 or manifest['records']!=held:
            print(f"The shards were refused: the shards cover {manifest['records']} record(s) and the plan holds {held}")
            raise SystemExit(1)
    assert (shard/'keys.bin').stat().st_size==manifest['records']*32
    assert (shard/'vectors.f32').stat().st_size==manifest['records']*manifest['dim']*4
    write(Path(flag('--warehouse'))/'warehouse.json',{'records':manifest['records']})
elif args[0]=='fit-rotation':
    assert Path(os.environ['TMPDIR'])==Path(flag('--out')).parent
    Path(flag('--out')).write_bytes(b'fixture sample rotation')
elif args[0]=='assemble':
    assert Path(os.environ['TMPDIR'])==Path(flag('--out')).parent
    plan=Path(flag('--plan')); manifest=read(plan/'plan-manifest.json')
    for name,digest in manifest['files'].items():
        data=(plan/name).read_bytes()
        assert {'size':len(data),'sha256':hashlib.sha256(data).hexdigest()}==digest
    assert manifest['counts']['records']==manifest['counts']['unique']<=1024
    assert '--alias-threshold' not in args
    if (root/'fail-assembly').exists(): raise SystemExit(22)
    identity=manifest['identity']; identity['store']['vector_precision']=flag('--codec')
    write(Path(flag('--out'))/'release.json',{
        'format':'otzaria-vectors-release','formatVersion':1,'kind':'base','identity':identity,
        'identityDigest':hashlib.sha256(json.dumps(identity,sort_keys=True).encode()).hexdigest(),
        'counts':{'slots':manifest['counts']['unique']}})
    (Path(flag('--out'))/'segment.oxv').write_bytes(b'bounded fixture segment')
    write(Path(flag('--out'))/'gates.json',{'passed':True})
else:
    assert args[0]=='--index'
    release=Path(flag('--release')); manifest=read(release/'release.json')
    assert Path(os.environ['TMPDIR'])==release.parent
    assert [args[i+1] for i,a in enumerate(args) if a=='--skip']==['G3','G4']
    if (root/'fail-validator').exists(): raise SystemExit(1)
    query=Path(flag('--model')); tokenizer=query.parent/'tokenizer.json'
    lines=[]
    for path in sorted([query,tokenizer],key=lambda p:p.name.encode()):
        data=path.read_bytes(); lines.append(f'{path.name}\t{len(data)}\t{hashlib.sha256(data).hexdigest()}\n')
    package=hashlib.sha256(('otzaria-onnx-package-v1\n'+''.join(lines)).encode()).hexdigest()
    metrics={'queries':2,'recallAt10':1.0,'recallAt50':1.0,
        'minRecallAt10':float(flag('--min-recall-10')),'minRecallAt50':float(flag('--min-recall-50')),
        'exactKeys':manifest['counts']['slots'],'queryTextSha256':'a'*64,'queryVectorSha256':'b'*64,
        'queryPackage':{'checksum':package,'quantization':'fp32'}}
    bad=root/'bad-report'
    if bad.exists(): metrics.update(read(bad))
    write(flag('--report'),{'tool':'validate_semantic_vectors','reportVersion':1,'passed':True,
        'skipped':['G3','G4'],'releases':[str(release)],
        'set':{'identityDigest':manifest['identityDigest'],'slotsLive':manifest['counts']['slots'],
               'slotsDead':0,'segments':1},
        'gates':[{'gate':'G3','status':'skipped'},{'gate':'G4','status':'skipped'},
                 {'gate':'G6','status':'passed','metrics':metrics}]})
    if (root/'mutate-context').exists(): (root/'context.json').write_text('{"changed":true}')
'''


class PilotContracts(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.plan = self.root / "plan"
        self.shard = self.root / "shard"
        self.out = self.root / "retrieval-pilot"
        self.graph = self.root / "query/model.onnx"
        self.graph.parent.mkdir()
        self.graph.write_bytes(b"structural tool fixture")
        (self.graph.parent / "tokenizer.json").write_text('{"fixture":true}')
        package = {"checksum": model_package.package_checksum(self.graph.parent, self.graph.name), "quantization": "fp32"}
        self.model = {"family_id": "fixture/pilot", "tokenizer_checksum": model_package.tokenizer_checksum(self.graph.parent),
                      "embedding_dim": 256, "pooling": "in-graph", "max_tokens": 256,
                      "embedding_text_version": 2, "normalization_version": 1, "chunking_identity": 7,
                      "query_packages": [package]}
        self.texts = [f"[PASSAGE] independently hashed source {i}" for i in range(64)]
        self.embed = vs.write_embed_plan(self.plan, self.texts, self.model, package)
        self.records = [(0, i, 0, 0, hashlib.sha256(text.encode()).digest()) for i, text in enumerate(self.texts)]
        self.write_records()
        self.identity = self.root / "model.json"
        state.atomic_json(self.identity, self.model)
        (self.root / "index").mkdir()
        state.atomic_json(self.root / "index/meta.json", {"fixture": True})
        state.atomic_json(self.root / "context.json", {"reviewed_tool_patchset": "1" * 64})
        (self.root / "queries.txt").write_text("תורה ומצוות\nהלכה למעשה\n", encoding="utf-8")
        self.tool = self.root / "tool"
        self.tool.write_text("#!" + sys.executable + "\n" + TOOL)
        self.tool.chmod(0o755)
        self.write_shard()
        self.config = {"version": 1, "plan": str(self.plan), "out": str(self.out), "index": str(self.root / "index"),
                       "model_identity": str(self.identity), "query_model": str(self.graph),
                       "sidecar": str(self.tool), "validator": str(self.tool), "context": str(self.root / "context.json"),
                       "codec": "i8-sym-vec", "min_recall_10": .98, "min_recall_50": .99,
                       "max_keys": 64, "queries": str(self.root / "queries.txt")}
        self.config_path = self.root / "pilot-config.json"
        self.write_config()

    def write_config(self):
        state.atomic_json(self.config_path, self.config)

    def write_records(self, windowed=True):
        content = bytearray((b"OXVREC2\n" if windowed else b"OXVREC1\n") + struct.pack("<Q", len(self.records)))
        for book, ordinal, window, flags, digest in self.records:
            content += struct.pack("<II", book, ordinal)
            if windowed:
                content += bytes((window, flags, 0, 0))
            content += digest
        (self.plan / "records.bin").write_bytes(content)
        state.atomic_json(self.plan / "books.json", ["/books/source.txt"])
        (self.plan / "tombstones.bin").write_bytes(b"OXVKEYS1" + struct.pack("<Q", 0))
        identity = {"text": {"line_text_version": 1, "key_version": 1}, "model": self.model,
                    "store": {"backend_id": "otzaria-oxv", "store_format_version": 2, "vector_precision": "i8-sym-vec"}}
        manifest = {"format": "otzaria-vector-plan", "version": 1, "identity": identity,
                    "library_version": 42, "library_release_tag": "v42-20261130000000", "previous": None,
                    "created_at": "2026-11-30T00:00:00Z", "parity": {"checked": 0, "mismatches": 0},
                    "counts": {"records": len(self.records), "books": 1, "unique": len(self.texts), "reused": 0,
                               "to_ship": len(self.texts), "to_embed": len(self.texts), "revived": 0, "tombstones": 0,
                               "foreign_pairs": 0},
                    "files": {name: pilot.file_digest(self.plan / name) for name in
                              ("records.bin", "books.json", "embed-manifest.json", "embed.jsonl", "tombstones.bin")}}
        state.atomic_json(self.plan / "plan-manifest.json", manifest)

    def write_shard(self, skip=0, take=64):
        worker = {"name": "otzaria-semantic-search", "version": "fixture", "device": "CPU", "ep": "cpu", "mode": "onnxruntime"}
        return vs.write_shard(self.plan, self.shard, skip, take,
                             lambda texts: [[1.0] + [0.0] * (self.model["embedding_dim"] - 1) for _ in texts], worker)

    def calls(self):
        path = self.root / "calls.jsonl"
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    def run_pilot(self):
        return pilot.run(self.config_path, self.shard)

    def test_bounded_common_key_occurrences_and_original_shard_preserved(self):
        self.records += [(0, i + 64, 0, 0, self.records[0][-1]) for i in range(5000)]
        self.write_records()
        self.config["max_keys"] = 50
        self.write_config()
        before = {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in self.shard.iterdir()}
        result = self.run_pilot()
        self.assertEqual(result["counts"], {"keys": 50, "occurrences": 50, "books": 1,
                                           "source_shard_keys": 50, "excluded_auxiliary_window_keys": 0})
        self.assertFalse(result["publication_eligible"])
        self.assertTrue(result["requires_full_validation"])
        self.assertFalse(result["cache_hit"])
        attempt = self.out / result["attempt"]
        self.assertEqual((attempt / "plan/records.bin").stat().st_size, 16 + 50 * 44)
        self.assertEqual((attempt / "sample-shard/vectors.f32").read_bytes(), before["vectors.f32"][0][:50 * 256 * 4])
        self.assertEqual(before, {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in self.shard.iterdir()})
        self.assertEqual([c[0] for c in self.calls()], ["warehouse-add", "assemble", "--index"])

    def test_first_committed_shard_of_a_larger_plan_is_imported(self):
        # Production: the pilot runs on the first committed shard, a prefix of a far larger
        # embed.jsonl (run 47672654692: 1,024 of 133,864). Given that plan, warehouse-add refuses it.
        import shutil
        shutil.rmtree(self.shard)
        self.write_shard(take=48)
        result = self.run_pilot()
        self.assertEqual(result["counts"]["keys"], 48)
        add = self.calls()[0]
        self.assertEqual(add[0], "warehouse-add")
        self.assertNotIn("--plan", add)

    def test_matching_content_receipt_reuses_without_tool_calls(self):
        first = self.run_pilot()
        calls = self.calls()
        reused = self.run_pilot()
        self.assertTrue(reused["cache_hit"])
        self.assertEqual(first["binding"], reused["binding"])
        self.assertEqual(self.calls(), calls)

    def test_changed_tool_context_requalifies_and_retains_old_evidence(self):
        first = self.run_pilot()
        state.atomic_json(self.root / "context.json", {"reviewed_tool_patchset": "2" * 64})
        second = self.run_pilot()
        self.assertNotEqual(first["binding"], second["binding"])
        self.assertFalse(second["cache_hit"])
        self.assertEqual(len(self.calls()), 6)
        self.assertTrue((self.out / first["attempt"]).is_dir())
        self.assertEqual(len(list(self.out.glob("obsolete-receipt-*.json"))), 1)

    def test_g6_failure_keeps_paid_sample_and_never_commits_receipt(self):
        marker = self.root / "fail-validator"
        marker.touch()
        with self.assertRaisesRegex(pilot.PilotError, "command exited 1"):
            self.run_pilot()
        self.assertFalse((self.out / "receipt.json").exists())
        old = next(self.out.glob("attempt-*"))
        before = (old / "sample-shard/vectors.f32").read_bytes()
        marker.unlink()
        self.assertTrue(self.run_pilot()["passed"])
        self.assertEqual((old / "sample-shard/vectors.f32").read_bytes(), before)
        self.assertEqual(len(list(self.out.glob("attempt-*"))), 2)

    def test_exit_zero_with_unmeasured_or_below_floor_report_is_rejected(self):
        for change in ({"recallAt10": .5}, {"minRecallAt50": .5}, {"exactKeys": 0},
                       {"queries": 0}, {"queries": 201}, {"queryTextSha256": "missing"},
                       {"queryPackage": {"checksum": "0" * 64}}):
            with self.subTest(change=change):
                state.atomic_json(self.root / "bad-report", change)
                with self.assertRaises(pilot.PilotError):
                    self.run_pilot()
                self.assertFalse((self.out / "receipt.json").exists())

    def test_corrupt_committed_source_is_rejected_before_receipt_reuse(self):
        self.run_pilot()
        path = self.shard / "vectors.f32"
        data = bytearray(path.read_bytes()); data[-1] ^= 1; path.write_bytes(data)
        with self.assertRaisesRegex(vs.ContractError, "digest differs"):
            self.run_pilot()
        self.assertEqual(len(self.calls()), 3)

    def test_committed_pilot_output_corruption_is_not_silently_rebuilt(self):
        result = self.run_pilot()
        segment = self.out / result["attempt"] / "release/segment.oxv"
        segment.write_bytes(b"changed")
        with self.assertRaisesRegex(pilot.PilotError, "output is corrupt"):
            self.run_pilot()
        self.assertEqual(len(self.calls()), 3)
        self.assertEqual(segment.read_bytes(), b"changed")

    def test_source_record_digest_and_filename_are_authenticated(self):
        path = self.plan / "records.bin"
        path.write_bytes(path.read_bytes() + b"changed")
        with self.assertRaisesRegex(pilot.PilotError, "differs from its manifest"):
            self.run_pilot()
        self.assertEqual(self.calls(), [])
        self.write_records()
        manifest = pilot.read_json(self.plan / "plan-manifest.json")
        manifest["files"]["../outside"] = {"size": 0, "sha256": "0" * 64}
        state.atomic_json(self.plan / "plan-manifest.json", manifest)
        with self.assertRaisesRegex(pilot.PilotError, "unsupported file"):
            self.run_pilot()

    def test_model_and_query_package_mutation_fail_before_any_tool(self):
        changed = dict(self.model, family_id="other")
        state.atomic_json(self.identity, changed)
        with self.assertRaisesRegex(pilot.PilotError, "model identity differs"):
            self.run_pilot()
        state.atomic_json(self.identity, self.model)
        self.graph.write_bytes(b"another package")
        with self.assertRaisesRegex(pilot.PilotError, "not an authenticated"):
            self.run_pilot()
        self.assertEqual(self.calls(), [])

    def test_source_mutation_during_qualification_cannot_seal_success(self):
        (self.root / "mutate-context").touch()
        with self.assertRaisesRegex(pilot.PilotError, "input changed"):
            self.run_pilot()
        self.assertFalse((self.out / "receipt.json").exists())

    def test_unsafe_output_and_symlink_inputs_fail_without_source_mutation(self):
        self.config["out"] = str(self.shard / "unsafe")
        self.write_config()
        with self.assertRaisesRegex(pilot.PilotError, "disjoint"):
            self.run_pilot()
        self.assertFalse((self.shard / "unsafe").exists())
        self.config["out"] = str(self.out)
        link = self.root / "linked-model"
        link.symlink_to(self.identity)
        self.config["model_identity"] = str(link)
        self.write_config()
        with self.assertRaisesRegex(pilot.PilotError, "symbolic link"):
            self.run_pilot()

    def test_output_parent_traversal_cannot_alias_an_immutable_source(self):
        sibling = self.root / "sibling"
        sibling.mkdir()
        self.config["out"] = str(sibling / ".." / "plan" / "pilot-output")
        self.write_config()
        before = state.fingerprint(self.plan)
        with self.assertRaisesRegex(pilot.PilotError, "parent traversal"):
            self.run_pilot()
        self.assertEqual(state.fingerprint(self.plan), before)
        self.assertFalse((self.plan / "pilot-output").exists())

    def test_bounds_boolean_alias_unknown_fields_and_query_fanout_are_refused(self):
        original = copy.deepcopy(self.config)
        for change in ({"max_keys": True}, {"max_keys": 1025}, {"sample_queries": 201},
                       {"threads": 0}, {"min_recall_10": 0}, {"alias_threshold": .99},
                       {"allow_sample_rotation": "true"}, {"codec": "unknown"}):
            with self.subTest(change=change):
                self.config = dict(original, **change); self.write_config()
                with self.assertRaises(pilot.PilotError):
                    self.run_pilot()
        self.config = original; self.write_config()
        (self.root / "queries.txt").write_text("query\n" * 33)
        with self.assertRaisesRegex(pilot.PilotError, "bounded query count"):
            self.run_pilot()
        self.assertEqual(self.calls(), [])

    def test_rotated_codec_requires_final_rotation_or_explicit_sample_fit(self):
        self.config["codec"] = "rot192-i8i4"; self.write_config()
        with self.assertRaisesRegex(pilot.PilotError, "final rotation"):
            self.run_pilot()
        self.config["allow_sample_rotation"] = True; self.write_config()
        result = self.run_pilot()
        self.assertFalse(result["rotation_is_final"])
        self.assertEqual([c[0] for c in self.calls()], ["warehouse-add", "fit-rotation", "assemble", "--index"])
        final = self.root / "final-rotation.bin"; final.write_bytes(b"different final rotation")
        self.config.update(rotation=str(final), allow_sample_rotation=False); self.write_config()
        second = self.run_pilot()
        self.assertTrue(second["rotation_is_final"])
        self.assertEqual(second["rotation_sha256"], hashlib.sha256(final.read_bytes()).hexdigest())
        self.assertEqual([c[0] for c in self.calls()].count("fit-rotation"), 1)

    def test_applicability_counts_native_keys_and_preserves_production_inputs(self):
        before = {p.name: p.read_bytes() for p in self.plan.iterdir() if p.is_file()}
        result = pilot.applicability(self.plan)
        self.assertTrue(result["applicable"])
        self.assertGreaterEqual(result["native_first_window_keys_at_least"], 50)
        self.assertEqual(before, {p.name: p.read_bytes() for p in self.plan.iterdir() if p.is_file()})
        self.assertEqual(self.calls(), [])

    def test_auxiliary_only_plan_is_not_applicable_but_sample_still_refuses_fabrication(self):
        # All native keys are reused from the warehouse and absent from embed.jsonl.
        native = hashlib.sha256(b"already in the shared warehouse").digest()
        self.records = [(0, i, 0, 0, native) for i in range(64)]
        self.records = [row for i, text in enumerate(self.texts)
                        for row in ((0, i, 0, 0, native),
                                    (0, i, 1, 0, hashlib.sha256(text.encode()).digest()))]
        self.write_records()
        result = pilot.applicability(self.plan)
        self.assertFalse(result["applicable"])
        self.assertEqual(result["native_first_window_keys_at_least"], 0)
        self.assertTrue(result["requires_full_validation"])
        self.assertFalse(self.out.exists())
        self.assertEqual(self.calls(), [])

    def test_insufficient_native_plan_is_refused_before_inference(self):
        self.records = [row for i, pending in enumerate(self.records)
                        for row in ((0, i, 0, 0, self.records[0][-1]),
                                    (0, i, 1, 0, pending[-1]))]
        self.write_records()
        with self.assertRaisesRegex(pilot.PilotError, "before inference"):
            pilot.applicability(self.plan)
        self.assertEqual(self.calls(), [])

    def test_nonapplicability_cannot_hide_keys_absent_from_source(self):
        self.records = [(0, 0, 0, 0, hashlib.sha256(b"unrelated").digest())]
        self.write_records()
        with self.assertRaisesRegex(pilot.PilotError, "pending key is absent"):
            pilot.applicability(self.plan)

    def test_applicability_rejects_corrupt_source_instead_of_skipping(self):
        with (self.plan / "records.bin").open("ab") as stream:
            stream.write(b"broken")
        with self.assertRaisesRegex(pilot.PilotError, "differs from its manifest"):
            pilot.applicability(self.plan)

    def test_auxiliary_only_sample_is_refused_instead_of_fabricating_anchors(self):
        import shutil
        self.records = [(0, 0, 0, 0, self.records[0][-1]), (0, 0, 1, 0, self.records[1][-1])]
        self.write_records()
        shutil.rmtree(self.shard)
        self.write_shard(skip=1, take=1)
        with self.assertRaisesRegex(pilot.PilotError, "native first-window keys"):
            self.run_pilot()
        self.assertEqual(self.calls(), [])

    def test_unwindowed_source_plan_keeps_native_record_format(self):
        self.write_records(windowed=False)
        result = self.run_pilot()
        path = self.out / result["attempt"] / "plan/records.bin"
        self.assertEqual(path.read_bytes()[:8], b"OXVREC1\n")
        self.assertEqual(path.stat().st_size, 16 + 64 * 40)

    def test_low_disk_resume_refuses_new_attempt_but_keeps_the_committed_sample(self):
        original = {p.name: p.read_bytes() for p in self.shard.iterdir()}
        original_probe = pilot.capacity.shutil.disk_usage
        with mock.patch.object(pilot.capacity.shutil, "disk_usage",
                               side_effect=lambda path: original_probe(path)._replace(free=1)):
            with self.assertRaisesRegex(pilot.PilotError, "insufficient disk headroom"):
                self.run_pilot()
        self.assertFalse(list(self.out.glob("attempt-*")))
        self.assertFalse((self.out / "receipt.json").exists())
        self.assertFalse(pilot.read_json(self.out / "capacity.json")["passed"])
        self.assertEqual(original, {p.name: p.read_bytes() for p in self.shard.iterdir()})
        self.assertEqual(self.calls(), [])

    def test_verified_receipt_reuse_needs_no_new_disk_reservation(self):
        self.run_pilot()
        with mock.patch.object(pilot.capacity, "check", side_effect=AssertionError("no new allocation")):
            self.assertTrue(self.run_pilot()["cache_hit"])

    def test_copied_manifest_and_parity_metadata_have_a_hard_size_cap(self):
        with (self.shard / vs.PARITY_DOCUMENT_FILE).open("wb") as stream:
            stream.truncate(pilot.MAX_METADATA_BYTES + 1)
        with self.assertRaisesRegex(pilot.PilotError, "metadata exceeds"):
            self.run_pilot()
        self.assertEqual(self.calls(), [])


if __name__ == "__main__":
    unittest.main()
