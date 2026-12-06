import json
from pathlib import Path
import unittest
from unittest.mock import patch

from released_families import select
import model_package

ROOT = Path(__file__).resolve().parent
LEGACY = 'config/models/meivin-qa491-onnx:vectors-qa491'
DAAS = 'models/daas-p256-e4l8-v2:vectors-daas-p256-windows:rot192-i8i4:0.99'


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

    def test_daas_files_are_the_published_query_contract(self):
        model = json.loads((ROOT / 'models/daas-p256-e4l8-v2/model.json').read_text())
        self.assertEqual(model['family_id'], 'otzaria/Daas-P256-v1')
        self.assertEqual(model['chunking_identity'], 5649720201833056504)
        self.assertEqual({p['quantization'] for p in model['query_packages']}, {'fp32', 'int8'})

    def test_github_model_download_never_receives_the_hub_token(self):
        import tempfile
        with tempfile.TemporaryDirectory() as work:
            with patch.dict('os.environ', {'OTZARIA_HF_TOKEN': 'hub-secret'}), \
                 patch.object(model_package, '_download') as download, \
                 patch.object(model_package, 'package_checksum', return_value='a' * 64):
                model_package.fetch_package(Path(work), 'a' * 64, 'model.onnx',
                    repo='github:Otzaria/otzaria-semantic-search', revision='model-daas-p256-e4l8-v2')
                self.assertEqual(len(download.call_args_list), 2)
                for call in download.call_args_list:
                    self.assertTrue(call.args[0].startswith('https://github.com/Otzaria/otzaria-semantic-search/releases/download/'))
                    self.assertIsNone(call.args[2])


if __name__ == '__main__':
    unittest.main()
