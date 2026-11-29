"""Recovery must retain certified mixed shards and reject lost/loosened proofs."""
import copy
import json
from pathlib import Path
import tempfile
import unittest
import gpu_autotune as tuning
import resume_berel as resume
import vector_shard as vs
from test_resume_berel import write_qualification_proof


class TunedRecovery(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.fw = Path(self.tmp.name)
        self.embed = {'plan_sha256': 'b' * 64, 'records': 1000,
                      'passage_package': {'checksum': 'c' * 64, 'quantization': 'fp32'}}
        row = {'config': ['mixed', 16384, 128], 'samples': 1000, 'seconds': 1.4,
               'min_cosine': .9999995, 'max_abs': .0002, 'peak_bytes': 3000000000, 'memory_safe': True}
        self.worker = {'model_kind': 'berelqa387', 'ep': 'rocm', 'version': '1.3', 'mode': 'torch-mixed',
                       'device': 'AMD', 'reader_source_sha256': {name: 'd' * 64 for name in
                           ('plan_reader.py', 'vector_shard.py', 'embed_worker.py', 'gpu_autotune.py')},
                       'gpu_qualification': {'config': row['config'], 'samples': 1000,
                                             'min_cosine': row['min_cosine'], 'max_abs': row['max_abs'],
                                             'min_required_cosine': .999999, 'max_allowed_abs': .0005,
                                             'probe_seconds': row['seconds']}}
        self.proof = write_qualification_proof(self.fw, self.worker, self.embed['passage_package'])
        self.parity = {'samples': 1000, 'min_cosine': .9999995, 'mean_cosine': .9999995,
                       'max_abs': .0002, 'reference': 'onnxruntime 1.28.0 cpu fp32'}
        golden = json.loads((Path(resume.__file__).parent / 'parity_golden_texts.json').read_text())
        positions = vs.sample_positions(self.embed['plan_sha256'], self.embed['records'], 1000 - len(golden['cases']))
        self.document = dict(self.embed, format='seforim-gpu-worker-parity', version=1,
            golden_texts={'source': golden['source'], 'cases': [
                {'name': case['name'], 'input_utf8_sha256': case['input_utf8_sha256'], 'cosine': .9999995}
                for case in golden['cases']]},
            plan_samples=[{'position': pos, 'embedding_text_sha256': 'e' * 64, 'cosine': .9999995}
                          for pos in positions])

    def check(self):
        document = dict(self.document, worker=copy.deepcopy(self.worker), **self.parity)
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

    def test_relocated_report_is_read_only_from_current_retained_cache(self):
        self.worker['gpu_qualification']['report'] = '/previous/retained/.gpu-autotune/' + self.proof.name
        self.check()

    def test_missing_report_rejected(self):
        self.proof.unlink()
        with self.assertRaises(vs.ContractError): self.check()

    def test_symlinked_report_or_cache_rejected(self):
        actual = self.fw / 'actual-report.json'
        self.proof.rename(actual)
        self.proof.symlink_to(actual)
        with self.assertRaises(vs.ContractError): self.check()
        self.proof.unlink(); actual.rename(self.proof)
        actual_cache = self.fw / 'actual-cache'
        self.proof.parent.rename(actual_cache)
        self.proof.parent.symlink_to(actual_cache, target_is_directory=True)
        with self.assertRaises(vs.ContractError): self.check()

    def test_sealed_report_must_still_match_worker_model_and_source(self):
        original = json.loads(self.proof.read_text())
        for name, value in [('gpu', 'another GPU'), ('package', {'checksum': 'f' * 64}),
                            ('source_sha256', {'gpu_autotune.py': 'f' * 64})]:
            report = copy.deepcopy(original)
            report['body']['fingerprint'][name] = value
            report['seal'] = tuning.seal(report['body'])
            self.worker['gpu_qualification']['qualification_sha256'] = report['seal']
            self.proof.write_text(json.dumps(report))
            with self.assertRaises(vs.ContractError): self.check()

    def test_tuned_fp32_requires_qualification_for_both_worker_versions(self):
        for version in ('1.3', '1.4'):
            self.worker.update(version=version, mode='torch-fp32')
            self.worker['gpu_qualification']['config'] = ['fp32', 8192, 64]
            self.proof = write_qualification_proof(self.fw, self.worker, self.embed['passage_package'])
            self.check()
            proof = self.worker.pop('gpu_qualification')
            with self.assertRaises(vs.ContractError): self.check()
            self.worker['gpu_qualification'] = proof

    def test_original_fp32_remains_valid_and_unqualified_mixed_is_rejected(self):
        self.worker['version'] = '1.2'; self.worker['mode'] = 'torch-fp32'; self.check()
        self.worker['mode'] = 'torch-mixed'
        with self.assertRaises(vs.ContractError): self.check()


if __name__ == '__main__': unittest.main()
