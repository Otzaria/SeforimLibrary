"""A fast but inaccurate, unbounded or stale configuration must never be selected."""
import copy
import json
from pathlib import Path
import tempfile
import unittest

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
                       dict(memory_safe=False), dict(peak_bytes=-1)]:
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


if __name__ == '__main__':
    unittest.main()
