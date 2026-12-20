"""A built IVF index searched as a client does: its own codes, decoded, find themselves.

    ivf_check.py <index.ivf.faiss> [--queries N] [--k K] [--min-hit RATE]

Reads the index as clients do (IO_FLAG_MMAP_IFC), at the nprobe it stores, and searches N
codes drawn from its lists with a fixed seed; prints the share whose own id is in the top K,
with the list sizes' spread, as JSON. Exits 1 below --min-hit.
"""
import argparse
import json
import sys
import time

import faiss
import numpy as np


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("index")
    p.add_argument("--queries", type=int, default=500)
    p.add_argument("--k", type=int, default=10)
    p.add_argument("--min-hit", type=float, default=0.9)
    a = p.parse_args(argv)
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
