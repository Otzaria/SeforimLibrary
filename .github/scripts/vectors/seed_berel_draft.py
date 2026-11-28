"""Fetch only immutable model assets from our authenticated GitHub draft.

Never downloads from Hugging Face; GitHub token stays in gh's environment.
Atomic, checksum-verified cache entries; existing entries are verified, not replaced.
"""
import argparse,hashlib,json,os,subprocess,tempfile
from pathlib import Path
import model_package as mp
import shutil

ASSETS={
 'document.fp32.onnx':(735204499,'54208725ca07d64da237fe4fc50348c9e8c8f2815b1fe5fe99daedc0c5c44ea8'),
 'model.onnx':(192653137,'081aef3b9a66e7f80cfab7d954bfdd44cd9ed43e89c9a54cd0c447524562ae75'),
 'tokenizer.json':(3511582,'ad4573ad3076ecb58509d044a79578d05fa695f7ef32fcb287327e3586bff94b')}
PACKAGES={
 'document.fp32.onnx':'d99d06edc2064ff75d7ebdfd9d0900b6fc610edc23b734547c456bca9eb5e7f3',
 'model.onnx':'1f77a76e9dd94c054441468a7ffbb8f64fcbfcd36855a2b3ec4b48f9f6efc5f5'}

def main():
 ap=argparse.ArgumentParser();ap.add_argument('--cache',type=Path,required=True);a=ap.parse_args()
 a.cache.mkdir(parents=True,exist_ok=True)
 with tempfile.TemporaryDirectory(prefix='.berel-draft-',dir=a.cache) as temp:
  temp=Path(temp)
  for graph,checksum in PACKAGES.items():
   dest=a.cache/checksum
   if dest.exists():
    assert mp.package_checksum(dest,graph)==checksum, 'existing model cache is corrupt; preserved for inspection'
    continue
   stage=temp/checksum;stage.mkdir()
   for name in (graph,'tokenizer.json'):
    local=Path('/mnt/d/OtzariaExperiments/berel_publication_v1')/name
    if local.is_file():
     shutil.copyfile(local,stage/name)
    else:
     subprocess.run(['gh','release','download','model-berel-qa387-int8-v1','-R','Otzaria/otzaria-semantic-search','--pattern',name,'--dir',str(stage)],check=True)
    path=stage/name;size,sha=ASSETS[name]
    assert path.stat().st_size==size and hashlib.file_digest(path.open('rb'),'sha256').hexdigest()==sha, 'draft asset differs: '+name
   assert mp.package_checksum(stage,graph)==checksum, 'package checksum differs'
   os.rename(stage,dest)
  print(json.dumps({'status':'VERIFIED_BEREL_DRAFT_PACKAGES','packages':PACKAGES}),flush=True)
if __name__=='__main__':main()
