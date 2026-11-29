"""BEREL's real session/certificate/recovery integration with stand-in inference."""
import contextlib
import hashlib
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import types
import unittest
from unittest import mock

import embed_worker
import gpu_autotune
import resume_berel
import vector_shard as vs
from test_resume_berel import write_qualification_proof

try:
    import numpy as np
except ImportError:
    np = None


@unittest.skipIf(np is None, 'NumPy is not installed')
class BerelSessionResume(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.work = self.root / 'work'
        self.work.mkdir()
        self.tag = 'v41-20261126162443'
        self.package = {'checksum': 'b' * 64, 'quantization': 'fp32'}
        self.model_path = self.root / 'model.json'
        model = {'family_id': 'otzaria/BEREL-QA387-native768', 'tokenizer_checksum': 'a' * 64,
                 'embedding_dim': 768, 'pooling': 'in-graph', 'max_tokens': 512,
                 'embedding_text_version': 3, 'normalization_version': 2,
                 'chunking_identity': 7, 'query_packages': [self.package]}
        self.model_path.write_text(json.dumps(model))
        self.fw = self.work / resume_berel.FAMILY
        self.plan = self.fw / 'plan'
        self.texts = [f'BEREL passage {i}' for i in range(1200)]
        self.manifest = vs.write_embed_plan(self.plan, self.texts, model, self.package)
        for name in ('books.json', 'book-hashes.json', 'records.bin', 'tombstones.bin'):
            (self.plan / name).write_bytes(b'fixture')
        files = {p.name: {'sha256': vs.sha256_file(p), 'size': p.stat().st_size}
                 for p in self.plan.iterdir()}
        (self.plan / 'plan-manifest.json').write_text(json.dumps({
            'format': 'otzaria-vector-plan', 'version': 1, 'identity': {'model': model},
            'library_release_tag': self.tag, 'previous': None, 'parity': {'mismatches': 0},
            'counts': {'to_embed': len(self.texts), 'unique': len(self.texts)}, 'files': files}))
        (self.work / 'library-release.json').write_text(json.dumps({
            'tag_name': self.tag, 'published_at': '2026-11-26T00:00:00Z'}))
        (self.work / 'dl').mkdir()
        (self.work / 'dl/otzaria-library-index.provenance.json').write_text(json.dumps({
            'libraryReleaseTag': self.tag}))
        (self.work / 'index/index').mkdir(parents=True)
        (self.work / 'index/index/segment').write_bytes(b'index')
        (self.work / 'seforim.db').write_bytes(b'db')
        (self.root / 'document.fp32.onnx').write_bytes(b'qualified test graph')
        (self.root / 'tokenizer.json').write_bytes(b'test tokenizer')
        self.jobs = [{'out': str(self.fw / 'shards' / f's{i:03d}'), 'skip': i * 500, 'take': 500}
                     for i in range(3)]
        self.queue = self.fw / 'jobs.json'
        self.queue.write_text(json.dumps({'format': 'otzaria-embed-jobs', 'version': 1,
            'plan_sha256': self.manifest['plan_sha256'], 'jobs': self.jobs,
            'completed_records': 0, 'space_checks': []}))
        self.model_loads = 0
        self.cpu_calls = []
        self.parities = 0
        self.fail_parity = None
        self.on_tune = None

    @staticmethod
    def vectors(ids):
        features = np.asarray(ids, dtype=np.float32) + 1
        features /= np.linalg.norm(features, axis=1, keepdims=True)
        output = np.zeros((len(ids), 768), dtype=np.float32)
        output[:, :4] = features
        return output

    def run_worker(self, parity_samples=1000):
        def create(graph, mode, device):
            self.assertEqual((mode, device), ('fp32', 'cuda'))
            self.model_loads += 1
            return types.SimpleNamespace(mode='fp32', dim=768, dev='cuda')

        def encode(texts, **kwargs):
            return [types.SimpleNamespace(ids=list(hashlib.sha256(text.encode()).digest()[:4]))
                    for text in texts]

        def embed(model, ids, *args):
            self.assertEqual(model.mode, 'mixed')
            if len(ids) == parity_samples:
                self.parities += 1
                if self.parities == self.fail_parity:
                    return -self.vectors(ids)
            return self.vectors(ids)

        def cpu(graph, ids, procs):
            self.cpu_calls.append(len(ids))
            return self.vectors(ids)

        def tune(model, ids, graph, package, cache_dir, log, reference_fn=None):
            self.assertEqual(len(ids), 1000)
            self.assertEqual(reference_fn().shape, (1000, 768))
            if self.on_tune is not None:
                self.on_tune()
            model.mode = 'mixed'
            qualification = {
                'config': ['mixed', 16384, 128], 'samples': 1000,
                'min_cosine': 1.0, 'max_abs': 0.0, 'probe_seconds': 2.0,
                'qualification_sha256': 'd' * 64, 'report': '/old/machine/cache.json',
                'min_required_cosine': gpu_autotune.MIN_COSINE,
                'max_allowed_abs': gpu_autotune.MAX_ABS}
            proof_worker = {'version': '1.4', 'device': 'test AMD GPU',
                            'gpu_qualification': qualification,
                            'reader_source_sha256': {name: vs.sha256_file(embed_worker.HERE / name)
                                for name in ('gpu_autotune.py', 'torch_bert.py', 'torch_berel.py', 'reference.py')}}
            write_qualification_proof(Path(cache_dir).parent, proof_worker, package)
            return 'mixed', 16384, 128, qualification

        torch = types.SimpleNamespace(backends=types.SimpleNamespace(cuda=types.SimpleNamespace(
            matmul=types.SimpleNamespace())), version=types.SimpleNamespace(hip='test-rocm'),
            cuda=types.SimpleNamespace(get_device_name=lambda _: 'test AMD GPU'))
        reference = types.SimpleNamespace(
            load_tokenizer=lambda *a: types.SimpleNamespace(encode_batch=encode),
            version=lambda: '1.28.0', embed_reference=cpu,
            cosines=lambda a, b: (a.astype(np.float64) * b.astype(np.float64)).sum(1) /
                (np.linalg.norm(a.astype(np.float64), axis=1) * np.linalg.norm(b.astype(np.float64), axis=1)))
        stdout, stderr = io.StringIO(), io.StringIO()
        with mock.patch.dict(sys.modules, {'torch': torch, 'reference': reference,
                'torch_bert': types.SimpleNamespace(embed_id_lists=embed),
                'torch_berel': types.SimpleNamespace(create=create)}), \
                mock.patch.dict(os.environ), \
                mock.patch.object(gpu_autotune, 'tune', side_effect=tune), \
                mock.patch.object(embed_worker.model_package, 'check_family'), \
                contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            result = embed_worker.main(['--plan', str(self.plan), '--shard-jobs', str(self.queue),
                '--model-dir', str(self.root), '--graph', 'document.fp32.onnx', '--device', 'cuda',
                '--mode', 'fp32', '--model-kind', 'berelqa387', '--chunk', '200',
                '--parity-samples', str(parity_samples)])
        return result, [json.loads(line) for line in stdout.getvalue().splitlines()]

    def resume(self):
        return resume_berel.validate(self.work, self.tag, self.model_path, 'b' * 64, 500,
                                     self.root / 'warehouse')

    def test_actual_mixed_session_certificates_resume_without_recomputing_or_rewriting_shards(self):
        result, reports = self.run_worker()
        self.assertEqual(result, 0)
        self.assertEqual((self.model_loads, self.cpu_calls, self.parities), (1, [1000], 3))
        self.assertEqual([row['records'] for row in reports], [500, 500, 200])
        for row in reports:
            self.assertEqual((row['worker']['version'], row['worker']['mode']), ('1.4', 'torch-mixed'))
            self.assertEqual(row['take'], 500)
        before = {str(p): (p.stat().st_mtime_ns, p.read_bytes())
                  for p in (self.fw / 'shards').rglob('*') if p.is_file()}
        receipt = self.resume()
        self.assertEqual((receipt['verified_shards'], receipt['verified_records']), (3, 1200))
        self.assertEqual({str(p): (p.stat().st_mtime_ns, p.read_bytes())
                         for p in (self.fw / 'shards').rglob('*') if p.is_file()}, before)

    def test_larger_requested_parity_keeps_fixed_qualification_and_reuses_each_exact_cpu_sample(self):
        _, reports = self.run_worker(parity_samples=1100)
        self.assertEqual((self.model_loads, self.cpu_calls, self.parities), (1, [1000, 1100], 3))
        self.assertTrue(all(row['parity']['samples'] == 1100 for row in reports))
        self.assertTrue(all(row['worker']['gpu_qualification']['samples'] == 1000 for row in reports))
        self.assertEqual(self.resume()['verified_records'], 1200)

    def test_later_mixed_parity_failure_leaves_earlier_shard_resumable(self):
        self.fail_parity = 2
        with self.assertRaisesRegex(vs.ContractError, 'strict.*CPU parity'):
            self.run_worker()
        self.assertEqual((self.model_loads, self.cpu_calls, self.parities), (1, [1000], 2))
        self.assertFalse((self.fw / 'shards/s001' / vs.SHARD_MANIFEST_FILE).exists())
        self.assertFalse((self.fw / 'shards/s002').exists())
        receipt = self.resume()
        self.assertEqual(receipt['verified_records'], 500)
        self.assertEqual(len(receipt['partial_directories_preserved_at']), 1)

    def test_source_overlay_during_qualification_prevents_any_shard_commit(self):
        # The test changes a private copy, never the shared checkout or imported module.
        source_dir = self.root / 'source-snapshot'
        source_dir.mkdir()
        for path in Path(embed_worker.__file__).parent.glob('*.py'):
            (source_dir / path.name).write_bytes(path.read_bytes())
        self.on_tune = lambda: (source_dir / 'torch_berel.py').write_bytes(b'changed during qualification')
        with mock.patch.object(embed_worker, 'HERE', source_dir), \
                self.assertRaisesRegex(vs.ContractError, 'immutable worker input changed'):
            self.run_worker()
        self.assertFalse((self.fw / 'shards').exists())


if __name__ == '__main__':
    unittest.main()
