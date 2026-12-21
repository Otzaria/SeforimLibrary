"""A built IVF index searched as a client does: its own codes, decoded, find themselves.

    ivf_check.py <index.ivf.faiss> [--queries N] [--k K] [--min-hit RATE]
    ivf_check.py --retrain <dir> --keys <key file>

Reads the index as clients do (IO_FLAG_MMAP_IFC), at the nprobe it stores, and searches N
codes drawn from its lists with a fixed seed; prints the share whose own id is in the top K,
with the list sizes' spread, as JSON. Exits 1 below --min-hit.

With --retrain, checks the retrain release retrain_ivf.py wrote in <dir> as a device's install
reads it: the manifest's files at their sizes and SHA-256, its key file's, one list below nlist
for every window of that file, and the quantizer for the next deltas on the same centroids and
SQ ranges.
"""
import argparse
import hashlib
import json
from pathlib import Path
import sys
import time

import faiss
import numpy as np


def check_retrain(directory, keys):
    directory = Path(directory)
    manifests = sorted(directory.glob("*.retrain.json"))
    if len(manifests) != 1:
        raise SystemExit(f"{directory}: {len(manifests)} retrain manifests")
    m = json.loads(manifests[0].read_text())
    assert m["format"] == "otzaria-ivf-retrain" and m["formatVersion"] == 2, "not a retrain release"
    assert Path(keys).read_bytes()[-32:].hex() == m["keysSha256"], "made for another key file"   # its trailer, the body's SHA-256
    assert m["codes"] == "sq8" and m["byResidual"] is False, "a retrain moves non-residual SQ8 codes only"
    blobs = {}
    for key in ("centroids", "assignment"):
        data = (directory / m[key]["file"]).read_bytes()
        assert len(data) == m[key]["size"] and hashlib.sha256(data).hexdigest() == m[key]["sha256"], key
        blobs[key] = data
    d, nlist = m["d"], m["nlist"]
    assert len(blobs["centroids"]) == 4 * nlist * d, "centroids are not nlist x d f32"
    lists = np.frombuffer(blobs["assignment"], "<u2")
    assert len(lists) == m["windows"], "not one list for every window of the key file"
    assert int(lists.max()) < nlist, "a window on a list past nlist"
    read = faiss.read_index(str(directory / f"{m['retrainId']}.quantizer.ivf.faiss"))
    quantizer = faiss.extract_index_ivf(read)
    centroids = quantizer.quantizer.reconstruct_n(0, nlist)
    assert quantizer.nlist == nlist and quantizer.d == d and quantizer.ntotal == 0 and not quantizer.by_residual
    assert centroids.astype("<f4").tobytes() == blobs["centroids"], "the quantizer is not on the release's centroids"
    sizes = np.bincount(lists, minlength=nlist)
    return {"retrain_id": m["retrainId"], "windows": int(len(lists)), "nlist": nlist,
            "lists_before": m["lists"]["before"], "lists_after_max_over_mean": round(float(sizes.max() / sizes.mean()), 3),
            "shipped": m["shipped"], "timings": m["timings"]}


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("index")
    p.add_argument("--retrain", action="store_true")
    p.add_argument("--keys")
    p.add_argument("--queries", type=int, default=500)
    p.add_argument("--k", type=int, default=10)
    p.add_argument("--min-hit", type=float, default=0.9)
    a = p.parse_args(argv)
    if a.retrain:
        print(json.dumps(check_retrain(a.index, a.keys)))
        return 0
    index = faiss.read_index(a.index, faiss.IO_FLAG_MMAP_IFC)
    ivf = faiss.downcast_index(faiss.extract_index_ivf(index))
    lists = ivf.invlists
    sizes = np.array([lists.list_size(i) for i in range(ivf.nlist)], dtype=np.int64)
    rng = np.random.default_rng(1234)
    picks = rng.choice(np.flatnonzero(sizes), size=a.queries)
    ids, codes = [], []
    for li in picks:
        n = int(sizes[li])
        j = int(rng.integers(n))
        ids.append(faiss.rev_swig_ptr(lists.get_ids(int(li)), n)[j])
        codes.append(faiss.rev_swig_ptr(lists.get_codes(int(li)), n * lists.code_size)
                     [j * lists.code_size:(j + 1) * lists.code_size].copy())
    queries = ivf.sq.decode(np.stack(codes))
    t = time.monotonic()
    _, found = index.search(queries, a.k)
    seconds = time.monotonic() - t
    hit = float(np.mean([qid in row for qid, row in zip(ids, found)]))
    report = {"ntotal": int(index.ntotal), "nlist": int(ivf.nlist), "nprobe": int(ivf.nprobe),
              "by_residual": bool(ivf.by_residual), "queries": a.queries, "k": a.k,
              "self_hit_rate": hit, "ms_per_query": round(1000 * seconds / a.queries, 3),
              "list_max_over_mean": round(float(sizes.max() / sizes.mean()), 3),
              "empty_lists": int((sizes == 0).sum())}
    print(json.dumps(report))
    return 0 if hit >= a.min_hit else 1


if __name__ == "__main__":
    sys.exit(main())
