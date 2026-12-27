"""Contract checks for the Pardes worker."""
import unittest
from pathlib import Path
import types,sys
HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
import embed_worker
class PardesWorker(unittest.TestCase):
 def test_compact_cannot_silently_use_cuda_or_fp32_package(self):
  plan={'model':{'family_id':'otzaria/Pardes-QA491-int8-384'},'passage_package':{'quantization':'int8'}}
  with self.assertRaisesRegex(embed_worker.vector_shard.ContractError,'GPU emulation is not qualified'):
   embed_worker.compact_onnx_cpu(types.SimpleNamespace(device='cuda'),plan,1,0)
  plan['passage_package']['quantization']='fp32'
  with self.assertRaisesRegex(embed_worker.vector_shard.ContractError,'isolated INT8 family'):
   embed_worker.compact_onnx_cpu(types.SimpleNamespace(device='cpu'),plan,1,0)
 def test_cpu_parameters_require_positive_counts(self):
  for flag in ['--cpu-procs','--cpu-threads']:
   with self.assertRaises(SystemExit):embed_worker.parse_args(['--plan','p','--out','o',flag,'0'])
if __name__=='__main__':unittest.main()
