"""Recovery must retain certified mixed shards and reject lost/loosened proofs."""
import copy
import json
from pathlib import Path
import tempfile
import unittest
import gpu_autotune as tuning
import resume_berel as resume
import vector_shard as vs


class TunedRecovery(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.fw = Path(self.tmp.name)
        p = self.fw / '.gpu-autotune' / ('a' * 64 + '.json'); p.parent.mkdir()
        self.embed = {'plan_sha256': 'b' * 64, 'passage_package': {'checksum': 'c' * 64, 'quantization': 'fp32'}}
        row = {'config': ['mixed', 16384, 128], 'samples': 1000, 'seconds': 1.4,
               'min_cosine': .9999995, 'max_abs': .0002, 'peak_bytes': 3000000000, 'memory_safe': True}
        body = {'fingerprint': {'package': self.embed['passage_package'], 'gpu': 'AMD',
                               'source_sha256': {'gpu_autotune.py': 'd' * 64}}, 'reports': [row]}
        p.write_text(json.dumps({'body': body, 'seal': tuning.seal(body)})); self.proof = p
        self.worker = {'model_kind': 'berelqa387', 'ep': 'rocm', 'version': '1.3', 'mode': 'torch-mixed',
                       'device': 'AMD', 'reader_source_sha256': {'gpu_autotune.py': 'd' * 64},
                       'gpu_qualification': {'config': row['config'], 'samples': 1000,
                                             'min_cosine': row['min_cosine'], 'max_abs': row['max_abs'],
                                             'min_required_cosine': .999999, 'max_allowed_abs': .0005,
                                             'report': str(p), 'qualification_sha256': tuning.seal(body)}}
        self.parity = {'samples': 1000, 'min_cosine': .9999995, 'max_abs': .0002}

    def check(self):
        document = dict(self.embed, worker=copy.deepcopy(self.worker), **self.parity)
        resume.check_worker_policy(self.fw, self.worker, self.parity, document, self.embed)

    def test_certified_mixed_shard_is_reusable_without_precision_relabelling(self):
        before = self.proof.read_bytes(); self.check(); self.assertEqual(self.proof.read_bytes(), before)
        self.assertEqual(self.worker['mode'], 'torch-mixed')

    def test_weakened_or_missing_cpu_proof_rejected(self):
        for key, value in [('min_cosine', .9999), ('max_abs', .001), ('samples', 999)]:
            original = self.parity.copy(); self.parity[key] = value
            with self.assertRaises(vs.ContractError): self.check()
            self.parity = original

    def test_changed_report_or_source_rejected(self):
        self.proof.write_text(self.proof.read_text().replace('1.4', '1.5'))
        with self.assertRaises(vs.ContractError): self.check()

    def test_escaped_report_path_rejected(self):
        self.worker['gpu_qualification']['report'] = str(self.fw.parent / self.proof.name)
        with self.assertRaises(vs.ContractError): self.check()

    def test_original_fp32_remains_valid_and_unqualified_mixed_is_rejected(self):
        self.worker['version'] = '1.2'; self.worker['mode'] = 'torch-fp32'; self.check()
        self.worker['mode'] = 'torch-mixed'
        with self.assertRaises(vs.ContractError): self.check()


if __name__ == '__main__': unittest.main()
