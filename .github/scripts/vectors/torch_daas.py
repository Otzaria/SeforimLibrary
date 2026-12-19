"""Daas document encoder from the verified FP32 ONNX package used in v41."""

import torch

from torch_bert import MeivinTorch, load_weights


class DaasTorch(MeivinTorch):
    pad_id = 3

    def _init_projection(self, W, t):
        # This head remains FP32, including when the encoder qualifies for mixed mode.
        self.proj = None
        self.daas_projection = t(W["proj"])
        self.dim = self.daas_projection.shape[1]

    def _project(self, pooled):
        unit = torch.nn.functional.normalize(pooled, dim=1, eps=1e-12)
        return torch.nn.functional.normalize(unit @ self.daas_projection, dim=1, eps=1e-12)


def create(path, mode="fp32", device="cuda"):
    return DaasTorch(load_weights(path, daas=True), mode=mode, device=device, heads=12)
