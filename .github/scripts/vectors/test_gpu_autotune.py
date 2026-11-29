"""A fast but inaccurate, unbounded or stale configuration must never be selected."""
import copy
from contextlib import ExitStack
import itertools
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

import gpu_autotune as tune


def row(config=tune.CONFIGS[0], seconds=10, **changes):
    value = dict(config=list(config), seconds=seconds, min_cosine=0.99999999,
                 max_abs=0.00001, samples=1000, peak_bytes=2000000000, memory_safe=True)
    value.update(changes)
    return value


class Qualification(unittest.TestCase):
    def test_fast_degraded_precision_is_rejected(self):
        baseline = row()
        for change in [dict(min_cosine=0.9999), dict(max_abs=0.00051), dict(samples=999),
                       dict(min_cosine=float('nan')), dict(seconds=float('nan')),
                       dict(memory_safe=False), dict(peak_bytes=-1), dict(min_cosine=1.1),
                       dict(seconds=True), dict(min_cosine=True), dict(max_abs=False),
                       dict(peak_bytes=False), dict(samples=1000.0)]:
            fast = row(tune.CONFIGS[3], 1)
            fast.update(change)
            self.assertEqual(tune.select_report([baseline, fast]), baseline)

    def test_larger_fp32_or_qualified_mixed_must_offer_measured_benefit(self):
        baseline = row()
        faster_fp32 = row(tune.CONFIGS[1], 7)
        fastest_mixed = row(tune.CONFIGS[4], 2)
        self.assertEqual(tune.select_report([baseline, faster_fp32, fastest_mixed]), fastest_mixed)
        self.assertEqual(tune.select_report([baseline, faster_fp32]), faster_fp32)
        self.assertEqual(tune.select_report([baseline, row(tune.CONFIGS[4], 9.5)]), baseline)

    def test_rejected_oom_or_unsupported_kernel_keeps_working_baseline(self):
        baseline = row()
        self.assertEqual(tune.select_report([baseline, {'config': list(tune.CONFIGS[3]),
                                                          'rejected': 'HIP out of memory'}]), baseline)

    def test_original_baseline_must_itself_pass_cpu_reference(self):
        with self.assertRaisesRegex(ValueError, 'baseline'):
            tune.select_report([row(min_cosine=0.9), row(tune.CONFIGS[3], 1)])

    def test_strict_boundaries_and_allowed_configs(self):
        self.assertTrue(tune.qualified(row(min_cosine=tune.MIN_COSINE, max_abs=tune.MAX_ABS)))
        self.assertFalse(tune.qualified(row(config=['mixed', 1000000, 4096])))
        self.assertFalse(tune.qualified(None))
        for malformed in [None, True, 8192, {}, 'fp32']:
            bad = row(config=[])  # A corrupt cache is rejected, never executed.
            bad['config'] = malformed
            self.assertFalse(tune.qualified(bad))
            self.assertEqual(tune.select_report([bad, row()]), row())

    def test_cache_is_bound_to_source_gpu_package_inputs_and_full_report(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / 'cache.json'
            fingerprint = {'package': 'source', 'inputs': 'ids', 'gpu': 'AMD', 'source': 'sha'}
            reports = [row(), row(tune.CONFIGS[3], 2)]
            body = dict(fingerprint=fingerprint, reports=reports, selected=reports[1])
            p.write_text(json.dumps({'body': body, 'seal': tune.seal(body)}))
            self.assertEqual(tune.read_cache(p, fingerprint), body)
            for key in fingerprint:
                changed = dict(fingerprint, **{key: 'different'})
                self.assertIsNone(tune.read_cache(p, changed))
            broken = copy.deepcopy(body)
            broken['selected']['min_cosine'] = 0.8
            p.write_text(json.dumps({'body': broken, 'seal': tune.seal(body)}))
            self.assertIsNone(tune.read_cache(p, fingerprint))
            # Even a resealed document cannot force a configuration rejected by qualification.
            p.write_text(json.dumps({'body': broken, 'seal': tune.seal(broken)}))
            self.assertIsNone(tune.read_cache(p, fingerprint))
            p.write_text('broken')
            self.assertIsNone(tune.read_cache(p, fingerprint))


class ReferenceParallelism(unittest.TestCase):
    def parse(self, *extra):
        import embed_worker
        return embed_worker.parse_args(['--plan', 'p', '--out', 'o', *extra])

    def test_berel_automatic_reference_uses_available_cpus_up_to_four(self):
        import embed_worker
        for available, expected in [(1, 1), (2, 2), (4, 4), (16, 4)]:
            with self.subTest(available=available), mock.patch.object(
                    embed_worker.os, 'sched_getaffinity', return_value=set(range(available)), create=True):
                self.assertEqual(self.parse('--model-kind', 'berelqa387').parity_procs, expected)

    def test_berel_falls_back_to_cpu_count_when_affinity_is_unavailable(self):
        import embed_worker
        for available, expected in [(None, 1), (2, 2), (32, 4)]:
            with self.subTest(available=available), mock.patch.object(
                    embed_worker.os, 'sched_getaffinity', side_effect=OSError('unavailable'), create=True), \
                    mock.patch.object(embed_worker.os, 'cpu_count', return_value=available):
                self.assertEqual(self.parse('--model-kind', 'berelqa387', '--parity-procs', '0').parity_procs,
                                 expected)

    def test_explicit_berel_reference_processes_and_other_model_defaults_are_preserved(self):
        import embed_worker
        with mock.patch.object(embed_worker.os, 'sched_getaffinity', create=True) as affinity:
            for requested in ['1', '8', '16']:
                self.assertEqual(self.parse('--model-kind', 'berelqa387', '--parity-procs', requested).parity_procs,
                                 int(requested))
            for kind in ['meivin', 'pardesqa491']:
                self.assertEqual(self.parse('--model-kind', kind).parity_procs, 0)
            affinity.assert_not_called()


class RuntimeQualification(unittest.TestCase):
    """Exercise the tuning/cache orchestration without creating a GPU context."""

    def setUp(self):
        import numpy as np
        import reference
        self.np = np
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.cache = Path(self.tmp.name) / 'qualification'
        self.model = SimpleNamespace(dev='cuda:0', dim=2, mode='fp32')
        self.ids = [[101, 102] for _ in range(1000)]
        self.expected = np.tile(np.array([[1, 0]], dtype=np.float32), (1000, 1))
        cuda = SimpleNamespace(
            get_device_properties=lambda dev: SimpleNamespace(name='test GPU', total_memory=16_000_000_000),
            empty_cache=mock.Mock(), reset_peak_memory_stats=mock.Mock(), synchronize=mock.Mock(),
            max_memory_allocated=lambda dev: 2_000_000_000,
            memory_allocated=lambda dev: 1_000_000_000,
            mem_get_info=lambda dev: (14_000_000_000, 16_000_000_000))
        torch = SimpleNamespace(cuda=cuda, __version__='test torch', version=SimpleNamespace(hip='test hip'))
        self.encoder = mock.Mock(side_effect=lambda model, ids, budget, batch:
                                 np.tile(np.array([[1, 0]], dtype=np.float32), (len(ids), 1)))
        self.default_reference = mock.Mock(return_value=self.expected)
        self.context = ExitStack()
        self.addCleanup(self.context.close)
        self.context.enter_context(mock.patch.dict(sys.modules, {
            'torch': torch, 'torch_bert': SimpleNamespace(embed_id_lists=self.encoder)}))
        self.context.enter_context(mock.patch.object(reference, 'version', return_value='test ORT'))
        self.context.enter_context(mock.patch.object(reference, 'embed_reference', self.default_reference))
        self.context.enter_context(mock.patch.object(tune.time, 'perf_counter', side_effect=itertools.count()))

    def qualify(self, **kwargs):
        return tune.tune(self.model, self.ids, 'document.onnx', {'checksum': 'verified-package'},
                         self.cache, lambda message: None, **kwargs)

    def test_standalone_reference_keeps_the_four_process_memory_bound(self):
        self.qualify()
        self.default_reference.assert_called_once_with('document.onnx', self.ids, procs=4)

    def test_shared_reference_is_computed_once_and_not_loaded_on_cache_hit(self):
        shared = mock.Mock(return_value=self.expected)
        first = self.qualify(reference_fn=shared)
        shared.assert_called_once_with()
        self.default_reference.assert_not_called()
        self.encoder.reset_mock()
        second = self.qualify(reference_fn=mock.Mock(side_effect=AssertionError('cache hit loaded reference')))
        self.assertEqual(first, second)
        self.encoder.assert_not_called()
        doc = json.loads(next(self.cache.glob('*.json')).read_text())
        self.assertIn('reference.py', doc['body']['fingerprint']['source_sha256'])
        self.assertEqual(first[:3], tune.CONFIGS[0])

    def test_reference_code_change_invalidates_qualification_cache(self):
        import vector_shard
        self.qualify()
        original = vector_shard.sha256_file
        with mock.patch.object(vector_shard, 'sha256_file', side_effect=lambda path:
                               'f' * 64 if path.name == 'reference.py' else original(path)):
            self.qualify()
        self.assertEqual(self.default_reference.call_count, 2)
        self.assertEqual(len(list(self.cache.glob('*.json'))), 2)

    def test_invalid_shared_reference_fails_before_any_gpu_probe(self):
        for ref in [self.expected[:1], self.np.full_like(self.expected, self.np.nan)]:
            with self.subTest(shape=ref.shape), self.assertRaisesRegex(ValueError, 'CPU qualification reference'):
                self.qualify(reference_fn=lambda: ref)
        self.encoder.assert_not_called()
        self.assertFalse(list(self.cache.glob('*.json')))

    def test_unsupported_mixed_kernel_keeps_qualified_fp32(self):
        original = self.encoder.side_effect

        def infer(model, ids, budget, batch):
            if model.mode == 'mixed':
                raise RuntimeError('out_dtype is not supported for this device')
            return original(model, ids, budget, batch)

        self.encoder.side_effect = infer
        result = self.qualify()
        self.assertEqual(result[:3], tune.CONFIGS[0])
        self.assertEqual(self.model.mode, 'fp32')

    def test_wrong_shape_cannot_be_qualified_by_numpy_broadcasting(self):
        original = self.encoder.side_effect
        self.encoder.side_effect = lambda model, ids, budget, batch: (
            self.expected[:1] if model.mode == 'mixed' else original(model, ids, budget, batch))
        result = self.qualify()
        self.assertEqual(result[:3], tune.CONFIGS[0])
        reports = json.loads(next(self.cache.glob('*.json')).read_text())['body']['reports']
        self.assertTrue(all('rejected' in r for r in reports if r['config'][0] == 'mixed'))


if __name__ == '__main__':
    unittest.main()
