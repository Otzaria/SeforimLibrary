"""BEREL QA387 fp32 graph, read directly; no Pardes/Meivin projection.

Uses the shared BERT arithmetic in fp32, qualified against this graph on CPU
before each atomic shard. Accepted graph is pinned by SHA-256 as well as package.
"""
import hashlib
import numpy as np
from torch_bert import MeivinTorch, ROLES

GRAPH_SHA = "54208725ca07d64da237fe4fc50348c9e8c8f2815b1fe5fe99daedc0c5c44ea8"

def load_weights(path):
    import onnx
    from onnx import numpy_helper
    with open(path, "rb") as stream:
        if hashlib.file_digest(stream,"sha256").hexdigest() != GRAPH_SHA:
            raise ValueError("BEREL fp32 graph digest differs")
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
    return w

def create(path, mode="fp32", device="cuda"):
    if mode != "fp32":
        raise ValueError("BEREL GPU path requires full fp32 until another precision is qualified")
    return MeivinTorch(load_weights(path),mode=mode,device=device,heads=12)
