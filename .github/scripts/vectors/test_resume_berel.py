"""Inputs-only recovery must preserve the verified DB/index and never invent a plan."""
import json
from pathlib import Path
import tempfile
import unittest
import resume_berel as rb
import vector_shard as vs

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
if __name__=='__main__':unittest.main()
