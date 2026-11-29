"""Recovery preserves inputs and shards; mixed precision needs its strict evidence."""
import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
import gpu_autotune as tuning
import resume_berel as rb
import vector_shard as vs


def write_qualification_proof(fw, worker, package):
    """Create a complete sealed report for generated recovery fixtures."""
    q = worker['gpu_qualification']
    names = ['gpu_autotune.py', 'torch_bert.py', 'torch_berel.py']
    if worker['version'] == '1.4':
        names.append('reference.py')
    fingerprint = {'package': package, 'gpu': worker['device'], 'ids_sha256': 'e' * 64,
                   'vram_bytes': 8 * 1024 ** 3, 'torch': 'test', 'hip': 'test', 'ort': '1.28.0',
                   'source_sha256': {name: worker['reader_source_sha256'].get(name, 'c' * 64)
                                     for name in names}}
    row = {'config': q['config'], 'samples': q['samples'], 'seconds': q['probe_seconds'],
           'min_cosine': q['min_cosine'], 'max_abs': q['max_abs'],
           'peak_bytes': 1000000, 'memory_safe': True}
    reports = [row]
    if tuple(row['config']) != tuning.CONFIGS[0]:
        reports.insert(0, dict(row, config=list(tuning.CONFIGS[0]), seconds=row['seconds'] * 2,
                               min_cosine=1.0, max_abs=0.0))
    body = {'fingerprint': fingerprint, 'reports': reports, 'selected': row}
    path = Path(fw) / '.gpu-autotune' / (tuning.seal(fingerprint) + '.json')
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({'body': body, 'seal': tuning.seal(body)}))
    q.update(report=str(path), qualification_sha256=tuning.seal(body))
    return path


class InputsResume(unittest.TestCase):
 def setUp(self):
  self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
  self.root=Path(self.tmp.name);self.work=self.root/'work';self.work.mkdir()
  self.model=self.root/'model.json';self.model.write_text(json.dumps({'family_id':'otzaria/BEREL-QA387-native768'}))
  self.tag='v41-20261126162443';files={
   'library-release.json':json.dumps({'tag_name':self.tag,'published_at':'2026-11-26T00:00:00Z'}).encode(),
   'dl/otzaria-library-index.provenance.json':json.dumps({'libraryReleaseTag':self.tag}).encode(),
   'seforim.db':b'database', 'index/index/meta.json':b'{}','index/index/segment':b'index bytes'}
  entries=[]
  for name,data in files.items():
   p=self.work/name;p.parent.mkdir(parents=True,exist_ok=True);p.write_bytes(data)
   entries.append({'path':name,'size':len(data),'sha256':vs.sha256_file(p)})
  self.fw=self.work/rb.FAMILY;(self.fw/'shards').mkdir(parents=True)
  self.receipt=self.work/'retained-inputs.json';self.receipt.write_text(json.dumps({'format':'berel-retained-inputs-v1','library_release_tag':self.tag,'sqlite_quick_check':'ok','files':entries}))
  self.sha=vs.sha256_file(self.receipt)
 def call(self,sha=None):
  return rb.validate(self.work,self.tag,self.model,'b'*64,65536,self.root/'warehouse',self.sha if sha is None else sha)
 def snapshot(self):
  return {str(p.relative_to(self.work)):(p.stat().st_mtime_ns,p.read_bytes()) for p in self.work.rglob('*') if p.is_file()}
 def test_certified_inputs_are_reused_byte_for_byte_and_no_plan_is_invented(self):
  before=self.snapshot();r=self.call();self.assertEqual(r['status'],'VERIFIED_BEREL_INPUTS_RESUME');self.assertTrue(r['plan_required']);self.assertEqual(self.snapshot(),before)
 def test_missing_manager_pin_refused(self):
  with self.assertRaises(vs.ContractError):self.call('')
 def test_changed_receipt_refused(self):
  self.receipt.write_text(self.receipt.read_text()+' ')
  with self.assertRaises(vs.ContractError):self.call()
 def test_changed_database_or_index_refused_without_mutation(self):
  for name in ['seforim.db','index/index/segment']:
   p=self.work/name;old=p.read_bytes();p.write_bytes(b'corrupt');before=self.snapshot()
   with self.assertRaises(vs.ContractError):self.call()
   self.assertEqual(self.snapshot(),before);p.write_bytes(old)
 def test_incomplete_plan_is_retained_and_refused(self):
  p=self.fw/'plan/embed.jsonl';p.parent.mkdir();p.write_bytes(b'partial');before=self.snapshot()
  with self.assertRaises(vs.ContractError):self.call()
  self.assertEqual(self.snapshot(),before)
 def test_orphan_vectors_are_retained_and_refused(self):
  p=self.fw/'shards/partial';p.write_bytes(b'preserved');before=self.snapshot()
  with self.assertRaises(vs.ContractError):self.call()
  self.assertEqual(self.snapshot(),before)


class ShardResume(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.work = self.root / 'work'
        self.work.mkdir()
        self.tag = 'v41-20261126162443'
        self.package = {'checksum': 'b' * 64, 'quantization': 'fp32'}
        self.model = self.root / 'model.json'
        model = {'family_id': 'otzaria/BEREL-QA387-native768', 'tokenizer_checksum': 'a' * 64,
                 'embedding_dim': 768, 'pooling': 'in-graph', 'max_tokens': 512,
                 'embedding_text_version': 3, 'normalization_version': 2,
                 'chunking_identity': 7, 'query_packages': [self.package]}
        self.model.write_text(json.dumps(model))
        self.fw = self.work / rb.FAMILY
        self.plan = self.fw / 'plan'
        texts = [f'passage {i}' for i in range(1000)]
        embed = vs.write_embed_plan(self.plan, texts, model, self.package)
        for name in ['books.json', 'book-hashes.json', 'records.bin', 'tombstones.bin']:
            (self.plan / name).write_bytes(b'fixture')
        files = {p.name: {'sha256': vs.sha256_file(p), 'size': p.stat().st_size}
                 for p in self.plan.iterdir()}
        (self.plan / 'plan-manifest.json').write_text(json.dumps({
            'format': 'otzaria-vector-plan', 'version': 1, 'identity': {'model': model},
            'library_release_tag': self.tag, 'previous': None, 'parity': {'mismatches': 0},
            'counts': {'to_embed': len(texts), 'unique': len(texts)}, 'files': files}))
        (self.work / 'library-release.json').write_text(json.dumps({
            'tag_name': self.tag, 'published_at': '2026-11-26T00:00:00Z'}))
        (self.work / 'dl').mkdir()
        (self.work / 'dl/otzaria-library-index.provenance.json').write_text(json.dumps({
            'libraryReleaseTag': self.tag}))
        (self.work / 'index/index').mkdir(parents=True)
        (self.work / 'index/index/segment').write_bytes(b'index')
        (self.work / 'seforim.db').write_bytes(b'db')
        worker = {'name': 'seforim-gpu-worker', 'version': '1.3', 'ep': 'rocm', 'device': 'test AMD GPU',
                  'mode': 'torch-mixed', 'model_kind': 'berelqa387',
                  'reader_source_sha256': {n: 'c' * 64 for n in (
                      'plan_reader.py', 'vector_shard.py', 'embed_worker.py', 'gpu_autotune.py')},
                  'gpu_qualification': {'config': ['mixed', 16384, 128], 'samples': 1000,
                      'min_cosine': 1.0, 'max_abs': 0.0, 'probe_seconds': 2.0,
                      'qualification_sha256': 'd' * 64, 'report': '/old/machine/cache.json',
                      'min_required_cosine': 0.999999, 'max_allowed_abs': 0.0005}}
        self.proof = write_qualification_proof(self.fw, worker, self.package)
        cert = {'reference': 'onnxruntime 1.28.0 cpu fp32', 'samples': 1000,
                'min_cosine': 1.0, 'mean_cosine': 1.0, 'max_abs': 0.0}
        golden = json.loads((Path(rb.__file__).parent / 'parity_golden_texts.json').read_text())
        positions = vs.sample_positions(embed['plan_sha256'], len(texts), 1000 - len(golden['cases']))
        doc = {'format': 'seforim-gpu-worker-parity', 'version': 1,
               'plan_sha256': embed['plan_sha256'], 'passage_package': self.package,
               'worker': worker, 'reference': cert['reference'], 'min_cosine': 1.0,
               'mean_cosine': 1.0, 'max_abs': 0.0,
               'golden_texts': {'source': golden['source'], 'cases': [
                   {'name': case['name'], 'input_utf8_sha256': case['input_utf8_sha256'], 'cosine': 1.0}
                   for case in golden['cases']]},
               'plan_samples': [{'position': pos,
                   'embedding_text_sha256': hashlib.sha256(texts[pos].encode()).hexdigest(), 'cosine': 1.0}
                   for pos in positions]}
        self.shard = self.fw / 'shards/s000'
        vs.write_shard(self.plan, self.shard, 0, 2, lambda batch: [[1.] + [0.] * 767 for _ in batch],
                       worker, parity_fn=lambda _: (cert, doc))
        self.partial = self.fw / 'shards/s001'
        self.partial.mkdir()
        (self.partial / 'vectors.f32.partial').write_bytes(b'keep partial')
        self.args = (self.work, self.tag, self.model, 'b' * 64, 2, self.root / 'warehouse')

    def snapshot(self):
        return {str(p.relative_to(self.work)): (p.stat().st_mtime_ns, p.read_bytes())
                for p in self.work.rglob('*') if p.is_file()}

    def documents(self):
        return (json.loads((self.shard / vs.SHARD_MANIFEST_FILE).read_text()),
                json.loads((self.shard / vs.PARITY_DOCUMENT_FILE).read_text()))

    def write_documents(self, manifest, document):
        path = self.shard / vs.PARITY_DOCUMENT_FILE
        path.write_text(json.dumps(document))
        manifest['parity']['document_sha256'] = vs.sha256_file(path)
        (self.shard / vs.SHARD_MANIFEST_FILE).write_text(json.dumps(manifest))

    def refused_unchanged(self):
        before = self.snapshot()
        with self.assertRaises(vs.ContractError):
            rb.validate(*self.args)
        self.assertEqual(self.snapshot(), before)

    def test_qualified_mixed_keeps_committed_bytes_and_archives_partial(self):
        before = {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in self.shard.iterdir()}
        receipt = rb.validate(*self.args)
        self.assertEqual(receipt['verified_records'], 2)
        self.assertEqual({p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in self.shard.iterdir()}, before)
        archived = Path(receipt['partial_directories_preserved_at'][0])
        self.assertEqual((archived / 'vectors.f32.partial').read_bytes(), b'keep partial')

    def test_legacy_fp32_needs_no_tuning_metadata_and_keeps_original_tolerance(self):
        manifest, doc = self.documents()
        manifest['worker'] = dict(model_kind='berelqa387', ep='rocm', mode='torch-fp32', version='1.1')
        manifest['parity'].pop('max_abs')
        manifest['parity']['min_cosine'] = 0.9995
        doc['worker'] = manifest['worker']
        self.write_documents(manifest, doc)
        self.assertEqual(rb.validate(*self.args)['verified_records'], 2)

    def test_observed_v1_3_mixed_metadata_accepts_generated_evidence(self):
        # Scalars from the production s057 log; the retained bytes and individual
        # cosines are generated here, not represented as the production artifact.
        manifest, doc = self.documents()
        minimum, mean, maximum = 0.9999994773276724, 0.9999998376608964, 0.0002675652503967285
        worker = manifest['worker']
        worker.update(device='AMD Radeon RX 9060 XT', plan_reader='sha256-verified-sparse-jsonl-v1',
                      plan_reader_sha256='c' * 64)
        worker['gpu_qualification'].update(
            min_cosine=minimum, max_abs=maximum, probe_seconds=1.4046018675144296)
        # The generated report receives its own genuine seal.
        write_qualification_proof(self.fw, worker, self.package)
        manifest['parity'].update(min_cosine=minimum, mean_cosine=mean, max_abs=maximum)
        doc.update(worker=worker, min_cosine=minimum, mean_cosine=mean, max_abs=maximum)
        cases = doc['golden_texts']['cases'] + doc['plan_samples']
        other = (len(cases) * mean - minimum) / (len(cases) - 1)
        for case in cases:
            case['cosine'] = other
        cases[0]['cosine'] = minimum
        doc['quantiles'] = {'0.001': minimum + (other - minimum) * 0.999,
                            '0.01': other, '0.5': other}
        self.assertNotIn('cpu_reference_sha256', doc)
        self.write_documents(manifest, doc)
        before = {p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in self.shard.iterdir()}
        self.assertEqual(rb.validate(*self.args)['verified_records'], 2)
        self.assertEqual({p.name: (p.read_bytes(), p.stat().st_mtime_ns) for p in self.shard.iterdir()}, before)

    def test_relocated_retained_report_is_checked_inside_current_work(self):
        manifest, doc = self.documents()
        manifest['worker']['gpu_qualification']['report'] = '/previous/work/.gpu-autotune/' + self.proof.name
        doc['worker'] = manifest['worker']
        self.write_documents(manifest, doc)
        before = self.proof.read_bytes()
        self.assertEqual(rb.validate(*self.args)['verified_records'], 2)
        self.assertEqual(self.proof.read_bytes(), before)

    def test_missing_or_corrupted_report_preserves_completed_and_partial_bytes(self):
        original = self.proof.read_bytes()
        self.proof.unlink()
        self.refused_unchanged()
        self.proof.write_bytes(original)
        report = json.loads(original)
        report['body']['fingerprint']['gpu'] = 'different GPU'
        self.proof.write_text(json.dumps(report))
        self.refused_unchanged()

    def test_mixed_requires_qualification_identity_config_thresholds_and_sources(self):
        original_manifest, original_doc = self.documents()
        for change in [
            lambda w: w.pop('gpu_qualification'),
            lambda w: w['gpu_qualification'].update(config=['fp32', 8192, 64]),
            lambda w: w['gpu_qualification'].update(config=['mixed', 100000, 4096]),
            lambda w: w['gpu_qualification'].update(samples=999),
            lambda w: w['gpu_qualification'].update(min_required_cosine=0.999),
            lambda w: w['gpu_qualification'].update(qualification_sha256='invalid'),
            lambda w: w['gpu_qualification'].update(probe_seconds=float('nan')),
            lambda w: w['reader_source_sha256'].pop('gpu_autotune.py'),
        ]:
            manifest, doc = copy.deepcopy((original_manifest, original_doc))
            change(manifest['worker'])
            doc['worker'] = manifest['worker']
            self.write_documents(manifest, doc)
            self.refused_unchanged()

    def test_mixed_rejects_nonfinite_or_below_threshold_qualification_and_parity(self):
        original_manifest, original_doc = self.documents()
        for target in ('qualification', 'parity'):
            for changes in ({'min_cosine': 0.9995}, {'max_abs': 0.00051},
                            {'max_abs': -1}, {'max_abs': float('nan')}, {'min_cosine': float('inf')}):
                with self.subTest(target=target, changes=changes):
                    manifest, doc = copy.deepcopy((original_manifest, original_doc))
                    if target == 'qualification':
                        manifest['worker']['gpu_qualification'].update(changes)
                        doc['worker'] = manifest['worker']
                    else:
                        manifest['parity'].update(changes)
                        doc.update(changes)
                    self.write_documents(manifest, doc)
                    self.refused_unchanged()

    def test_mixed_rejects_resealed_mismatched_document_or_sample_evidence(self):
        original_manifest, original_doc = self.documents()
        for change in [
            lambda d: d.update(plan_sha256='e' * 64),
            lambda d: d.update(passage_package={'checksum': 'e' * 64, 'quantization': 'fp32'}),
            lambda d: d['worker'].update(mode='torch-fp32'),
            lambda d: d.update(max_abs=0.00001),
            lambda d: d['golden_texts']['cases'][0].update(input_utf8_sha256='e' * 64),
            lambda d: d['plan_samples'].pop(),
            lambda d: d['plan_samples'][0].update(position=-1),
            lambda d: d['plan_samples'][0].update(cosine=0.9995),
            lambda d: d['plan_samples'][0].update(cosine=float('nan')),
            lambda d: d['plan_samples'][0].update(cosine=0.9999999),
        ]:
            manifest, doc = copy.deepcopy((original_manifest, original_doc))
            change(doc)
            self.write_documents(manifest, doc)
            self.refused_unchanged()

    def test_tuning_cannot_excuse_corrupt_vectors_or_parity_file(self):
        for name in (vs.VECTORS_FILE, vs.PARITY_DOCUMENT_FILE):
            path = self.shard / name
            original = path.read_bytes()
            path.write_bytes(b'!' + original[1:])
            self.refused_unchanged()
            path.write_bytes(original)

    def imported_fixture(self):
        import shutil
        manifest, doc = self.documents()
        shutil.rmtree(self.shard); shutil.rmtree(self.partial)
        vs.write_shard(self.plan, self.shard, 0, 1000,
            lambda batch: [[1.] + [0.] * 767 for _ in batch], manifest['worker'],
            parity_fn=lambda _: (manifest['parity'], doc))
        warehouse = self.root / 'warehouse'; warehouse.mkdir()
        model = json.loads(self.model.read_text())
        identity = {k: model[k] for k in ('family_id','tokenizer_checksum','embedding_dim','pooling','max_tokens')}
        identity['passage_package'] = self.package
        embed = vs.read_embed_manifest(self.plan)
        batch = {'plan_sha256': embed['plan_sha256'], 'records':1000, 'shards':1,
                 'vectors_sha256':vs.sha256_file(self.shard/'vectors.f32'),
                 'keys_sha256':vs.sha256_file(self.shard/'keys.bin')}
        wm = {'format':'otzaria-vector-warehouse','version':1,'identity':identity,'batches':[batch]}
        (warehouse/'warehouse.json').write_text(json.dumps(wm))
        self.args = (self.work,self.tag,self.model,'b'*64,1000,warehouse)
        cli=self.root/'native-verifier';cli.write_text('fixture executable')
        (self.fw/'release').mkdir(); (self.fw/'release/validation.json').write_text('failed candidate retained')
        return cli,wm

    def test_imported_recovery_requires_native_success_and_keeps_failed_candidate(self):
        from unittest.mock import patch
        import subprocess
        cli,wm=self.imported_fixture();before=self.snapshot()
        with patch.object(rb.subprocess,'run',return_value=subprocess.CompletedProcess([],0,'verified')) as run:
            receipt=rb.validate(*self.args,cli=cli)
        run.assert_called_once()
        self.assertEqual(receipt['status'],'VERIFIED_BEREL_IMPORTED_RESUME')
        self.assertEqual(receipt['verified_records'],1000)
        for path,expected in before.items():
            p=self.work/path
            self.assertEqual((p.stat().st_mtime_ns,p.read_bytes()),expected)

    def test_imported_mismatched_batch_is_refused_without_native_run_or_mutation(self):
        from unittest.mock import patch
        cli,wm=self.imported_fixture();wm['batches'][0]['vectors_sha256']='f'*64
        (self.root/'warehouse/warehouse.json').write_text(json.dumps(wm))
        before=self.snapshot()
        with patch.object(rb.subprocess,'run') as run:
            with self.assertRaises(vs.ContractError):rb.validate(*self.args,cli=cli)
        run.assert_not_called();self.assertEqual(self.snapshot(),before)

    def test_imported_native_failure_and_missing_verifier_are_refused(self):
        from unittest.mock import patch
        import subprocess
        cli,_=self.imported_fixture();before=self.snapshot()
        with self.assertRaises(vs.ContractError):rb.validate(*self.args)
        with patch.object(rb.subprocess,'run',return_value=subprocess.CompletedProcess([],1,'corrupt')):
            with self.assertRaises(vs.ContractError):rb.validate(*self.args,cli=cli)
        self.assertEqual(self.snapshot(),before)


if __name__ == '__main__':
    unittest.main()
