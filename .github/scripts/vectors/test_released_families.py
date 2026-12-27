import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from released_families import engine_of, select
import model_package
import plan_identity

ROOT = Path(__file__).resolve().parent
LEGACY = 'config/models/meivin-qa491-onnx:vectors-qa491'
DAAS = 'models/daas-p256-e4l8-v2:vectors-daas-p256-windows:rot192-i8i4:0.99'
KEYED = 'daas-p256-e4l8-v2=vectors-daas-p256-keyed'


def new_engine(**changes):
    return {'channel': 'released', 'indexFormat': 'otzaria_search', 'requiredSemanticModels': ['daas-p256-e4l8-v2'],
            'semanticModels': {'daas-p256-e4l8-v2': {'releasePrefix': 'vectors-daas-p256-keyed-'}}, **changes}


class ReleasedFamilies(unittest.TestCase):
    def test_old_provenance_preserves_the_legacy_producer(self):
        self.assertEqual(select({}, LEGACY + ' ' + DAAS), LEGACY)

    def test_released_catalog_selects_its_own_producer(self):
        provenance = {'channel': 'released', 'requiredSemanticModels': ['daas-p256-e4l8-v2'],
                      'semanticModels': {'daas-p256-e4l8-v2': {'releasePrefix': 'vectors-daas-p256-windows-'}}}
        self.assertEqual(select(provenance, LEGACY + ' ' + DAAS), DAAS)

    def test_an_unsupported_released_model_is_never_silently_omitted(self):
        with self.assertRaisesRegex(ValueError, 'no reviewed producer'):
            select({'requiredSemanticModels': ['future']}, LEGACY)

    def test_the_prefix_must_be_the_one_the_client_reads(self):
        with self.assertRaisesRegex(ValueError, 'prefix differs'):
            select({'requiredSemanticModels': ['meivin-qa491-onnx'],
                    'semanticModels': {'meivin-qa491-onnx': {'releasePrefix': 'wrong-'}}}, LEGACY)

    def test_candidates_are_never_embedded(self):
        with self.assertRaisesRegex(ValueError, 'released index'):
            select({'channel': 'candidate'}, LEGACY)

    def test_the_index_names_its_engine(self):
        self.assertEqual([engine_of(p) for p in ({}, {'indexFormat': None}, {'indexFormat': 'otzaria-search-index'},
                                                 {'indexFormat': 'otzaria_search'})], ['old', 'old', 'old', 'new'])
        with self.assertRaisesRegex(ValueError, "unknown format: 'tantivy'"):
            engine_of({'indexFormat': 'tantivy'})

    def test_the_new_engine_reads_the_keyed_layout_alone(self):
        configurations = LEGACY + ' ' + DAAS
        self.assertEqual(select(new_engine(), configurations, KEYED), DAAS)
        both = new_engine(requiredSemanticModels=['daas-p256-e4l8-v2', 'meivin-qa491-onnx'])
        with self.assertRaisesRegex(ValueError, 'no KEYED_RELEASE_PREFIXES entry for released families: meivin-qa491-onnx'):
            select(both, configurations, KEYED)
        for prefix in ('vectors-daas-p256-windows-', 'vectors-daas-p256-keyed', None):
            wrong = new_engine(semanticModels={'daas-p256-e4l8-v2': {'releasePrefix': prefix}})
            with self.assertRaisesRegex(ValueError, 'daas-p256-e4l8-v2: .* prefix differs'):
                select(wrong, configurations, KEYED)
        # The legacy default belongs to an old application's provenance
        with self.assertRaisesRegex(ValueError, 'no unique required families'):
            select(new_engine(requiredSemanticModels=None), configurations, KEYED)

    def test_an_index_dry_run_is_read_only_when_asked_for(self):
        with self.assertRaisesRegex(ValueError, 'released index'):
            select(new_engine(channel='dry-run'), DAAS, KEYED)
        self.assertEqual(select(new_engine(channel='dry-run'), DAAS, KEYED, dry_run_index=True), DAAS)
        for channel in ('released', 'candidate', None):
            with self.assertRaisesRegex(ValueError, 'dry run'):
                select(new_engine(channel=channel), DAAS, KEYED, dry_run_index=True)

    def test_only_a_new_engine_adds_to_what_the_workflow_reads(self):
        with tempfile.TemporaryDirectory() as work:
            for name, provenance, more in (('old', {}, ''), ('new', new_engine(), 'OTZARIA_INDEX_ENGINE=new\n')):
                path = Path(work, name)
                path.write_text(json.dumps(provenance))
                script = [sys.executable, str(ROOT / 'released_families.py'), str(path)]
                out = subprocess.run([*script, LEGACY + ' ' + DAAS, '--keyed-prefixes', KEYED],
                                     capture_output=True, text=True, check=True).stdout
                self.assertEqual(out, f"OTZARIA_RELEASED_FAMILY_CONFIGS={LEGACY if name == 'old' else DAAS}\n{more}")
                out = subprocess.run([*script, '--engine'], capture_output=True, text=True, check=True).stdout
                self.assertEqual(out, name + '\n')

    def test_the_identity_from_the_model_alone_is_the_published_one(self):
        # identity and identityDigest of vectors-daas-p256-windows-v43-20261212161059
        model = ROOT / 'models/daas-p256-e4l8-v2/model.json'
        identity = plan_identity.identity_of(json.loads(model.read_text()), 'rot192-i8i4')
        self.assertEqual(identity['text'], {'line_text_version': 4, 'key_version': 1})
        self.assertEqual(identity['store'], {'backend_id': 'otzaria-oxv', 'store_format_version': 3,
                                             'vector_precision': 'rot192-i8i4', 'vector_normalization': 'rot-head-source-norm-v1'})
        self.assertEqual(plan_identity.digest_of(identity), 'bda2b58a580d1122ce519806aaf63b225ee907fc56fe4bb482321d7c71a898a8')
        script = [sys.executable, str(ROOT / 'plan_identity.py'), '--model', str(model), '--passage-quantization']
        out = subprocess.run([*script, 'fp32', '--codec', 'rot192-i8i4'], capture_output=True, text=True, check=True).stdout
        self.assertEqual(json.loads(out), {'identity': identity, 'identityDigest': plan_identity.digest_of(identity)})
        refused = subprocess.run([*script, 'fp16'], capture_output=True, text=True)
        self.assertEqual((refused.returncode, 'names no fp16 package' in refused.stderr), (1, True))

    def test_a_model_field_the_digest_would_not_cover_is_refused(self):
        with tempfile.TemporaryDirectory() as work:
            model = json.loads((ROOT / 'models/daas-p256-e4l8-v2/model.json').read_text())
            Path(work, 'model.json').write_text(json.dumps({**model, 'prefix_version': 2}))
            with self.assertRaisesRegex(ValueError, 'does not hash: prefix_version'):
                plan_identity.main(['--model', str(Path(work, 'model.json')), '--passage-quantization', 'fp32'])

    def test_daas_files_are_the_published_query_contract(self):
        model = json.loads((ROOT / 'models/daas-p256-e4l8-v2/model.json').read_text())
        self.assertEqual(model['family_id'], 'otzaria/Daas-P256-v1')
        self.assertEqual(model['chunking_identity'], 5649720201833056504)
        self.assertEqual({p['quantization'] for p in model['query_packages']}, {'fp32', 'int8'})

    def test_github_model_download_never_receives_the_hub_token(self):
        import tempfile
        self.assertIn('MODEL_REPO=github:Otzaria/SeforimSemanticSearch\nMODEL_REVISION=model-daas-p256-e4l8-v2\n',
                      (ROOT / 'model-pins/daas_p256.env').read_text())
        with tempfile.TemporaryDirectory() as work:
            with patch.dict('os.environ', {'OTZARIA_HF_TOKEN': 'hub-secret'}), \
                 patch.object(model_package, '_download') as download, \
                 patch.object(model_package, 'package_checksum', return_value='a' * 64):
                model_package.fetch_package(Path(work), 'a' * 64, 'model.onnx',
                    repo='github:Otzaria/SeforimSemanticSearch', revision='model-daas-p256-e4l8-v2')
                self.assertEqual(len(download.call_args_list), 2)
                for call in download.call_args_list:
                    self.assertTrue(call.args[0].startswith('https://github.com/Otzaria/SeforimSemanticSearch/releases/download/'))
                    self.assertIsNone(call.args[2])


if __name__ == '__main__':
    unittest.main()
