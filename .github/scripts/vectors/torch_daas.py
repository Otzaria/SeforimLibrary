"""Daas FP32 encoder + fixed FP32 P256; weights read from the exact passage ONNX.

The existing worker checks full package SHA and 1,000 CPU ORT vectors before
committing each atomic shard. No cleaner/prefix runs here: plan texts are final.
"""
import hashlib
import numpy as np
from torch_bert import MeivinTorch, ROLES

PROJECTION_SHA = "80ef3b949a0a0ccdeed5138dcf71389c805b6b3152ff9c737a0495cb972b8027"

def load_weights(path):
    import onnx
    from onnx import numpy_helper
    graph = onnx.load(path).graph
    ini = {x.name:numpy_helper.to_array(x) for x in graph.initializer}
    nodes = {o:n for n in graph.node for o in n.output}
    p = "encoder."
    def mm(name):
        n=nodes[name]
        if n.op_type != "MatMul" or n.input[1] not in ini:
            raise ValueError("Expected static fp32 MatMul: "+name)
        return ini[n.input[1]]
    w={"word":ini[p+"embeddings.word_embeddings.weight"],
       "pos":ini[p+"embeddings.position_embeddings.weight"],
       "tt":ini[p+"embeddings.token_type_embeddings.weight"],
       "emb_ln":tuple(ini[p+"embeddings.LayerNorm."+s] for s in ("weight","bias")),
       "proj":None,"layers":[]}
    for i in range(12):
        ip=p+f"encoder.layer.{i}."; nprefix=f"/encoder/layer.{i}/"
        layer={role:{"w":mm(nprefix+name+"/MatMul_output_0"),
                     "b":ini[ip+name.replace("/",".")+".bias"]} for role,name in ROLES.items()}
        layer["ln1"]=tuple(ini[ip+"attention.output.LayerNorm."+s] for s in ("weight","bias"))
        layer["ln2"]=tuple(ini[ip+"output.LayerNorm."+s] for s in ("weight","bias"))
        w["layers"].append(layer)
    if w["word"].shape != (128000,768):
        raise ValueError("Unexpected BEREL vocabulary/width")
    for n in graph.node:
        if n.op_type == "LayerNormalization":
            eps=next((a.f for a in n.attribute if a.name=="epsilon"),1e-5)
            if not np.isclose(eps,1e-12,rtol=1e-6,atol=0):
                raise ValueError("Unexpected BEREL LayerNorm epsilon")
    projection=ini["otzaria_compact_projection_v1_weights"]
    if projection.shape != (768,256) or not np.isfinite(projection).all():
        raise ValueError("Daas projection differs")
    return w,projection

class DaasTorch(MeivinTorch):
    def __init__(self,w,projection,mode,device):
        super().__init__(w,mode=mode,device=device,heads=12)
        import torch
        self.daas_projection=torch.from_numpy(np.array(projection,dtype=np.float32,copy=True)).to(self.dev)
        self.dim=256
        self.pad_id=3

    def forward(self,ids,lengths):
        import torch
        full=super().forward(ids,lengths)
        value=full@self.daas_projection
        return torch.nn.functional.normalize(value,p=2,dim=1,eps=1e-12)

def create(path,mode="fp32",device="cuda"):
    if mode not in ("fp32", "mixed"):
        raise ValueError("Daas supports FP32 or CPU-qualified mixed inference only")
    # The caller binds the entire ONNX+tokenizer package to the immutable plan checksum.
    w,projection=load_weights(path)
    return DaasTorch(w,projection,mode,device)
