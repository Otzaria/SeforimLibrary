"""Seed exactly the locally verified Daas packages; no network or replacement."""
from pathlib import Path
import argparse,hashlib,json,shutil,tempfile,os
import model_package as mp
ROOT=Path('/mnt/d/OtzariaExperiments/daas_publication_v1')
ASSETS={'document.fp32.onnx':(735991553,'a62f43f19d914165da9f4004ecd8e19f9d9ac9e346a7496570d6897b94d9ffe7'),
'model.onnx':(146849632,'6eefb91b4a9f3f001a9e0ddeac021b03f6f12e26e559513711a8d8ff310797cf'),
 'tokenizer.json':(3511582,'ad4573ad3076ecb58509d044a79578d05fa695f7ef32fcb287327e3586bff94b')}
PACKAGES={'document.fp32.onnx':'42ef8fd6b4c75d5fae2831c7b685113809f660d33aba8be1326e0ed674864842',
 'model.onnx':'01fe459ce37d169522ac1d0eeee5f17b4e8c8fa199cf671607fa4730e58ba4a3'}
def seed(cache):
 assert json.loads((ROOT/'inputs-copy-receipt.json').read_text())['status']=='DAAS_FRESH_WORK_CERTIFIED_INPUTS_COPIED'
 cache.mkdir(parents=True,exist_ok=True)
 with tempfile.TemporaryDirectory(prefix='.daas-seed-',dir=cache) as tmp:
  for graph,checksum in PACKAGES.items():
   dest=cache/checksum
   if dest.exists():
    assert mp.package_checksum(dest,graph)==checksum,'Corrupt existing cache preserved'
    continue
   stage=Path(tmp)/checksum;stage.mkdir()
   for name in [graph,'tokenizer.json']:
    size,digest=ASSETS[name];source=ROOT/name
    assert source.stat().st_size==size and mp.file_entry(ROOT,name)[2]==digest
    shutil.copyfile(source,stage/name)
   assert mp.package_checksum(stage,graph)==checksum
   os.rename(stage,dest)
 print(json.dumps({'status':'DAAS_CACHE_SEEDED_VERIFIED_NO_HF','packages':PACKAGES}),flush=True)
if __name__=='__main__':
 ap=argparse.ArgumentParser();ap.add_argument('--cache',type=Path,required=True);seed(ap.parse_args().cache)
