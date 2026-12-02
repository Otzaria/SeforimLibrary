"""Persistent bounded CPU sessions; the shipped graph runs one text at a time.

Spawn avoids forking an already-threaded ONNX/tokenizer process. Each child's
provider, graph optimizations and thread settings match the application backend.
No Torch import, GPU calls, weight conversion or cross-text activation ranges.
"""
import multiprocessing as mp
import os
import queue
import time
import numpy as np
import reference

_SESSION = None


def initialize(graph, threads, ready=None, disable_kleidiai=True):
    global _SESSION
    try:
        _SESSION = reference.session(graph, threads, disable_kleidiai=disable_kleidiai)
        if _SESSION.get_providers() != ['CPUExecutionProvider']:
            raise RuntimeError('Exact worker must use CPUExecutionProvider only')
    except Exception as exc:
        if ready is not None:
            ready.put((os.getpid(), str(exc)))
        raise
    if ready is not None:
        ready.put((os.getpid(), None))


def encode_one(ids):
    return reference.run_ids(_SESSION, ids)


def encode_many(items):
    """Batch IPC only: graph activation ranges still belong to ONE text."""
    return np.stack([encode_one(ids) for ids in items]).astype(np.float32, copy=False)


class ExactOnnxPool:
    def __init__(self, graph, processes=8, threads=2, ipc_batch=8, startup_timeout=180,
                 dim=384, disable_kleidiai=True):
        if processes < 1 or threads < 1:
            raise ValueError('Positive process/thread counts required')
        self.graph, self.processes, self.threads = graph, processes, threads
        self.pool = None
        if ipc_batch < 1 or startup_timeout <= 0:
            raise ValueError('Positive IPC batch and startup timeout required')
        self.ipc_batch, self.startup_timeout = ipc_batch, startup_timeout
        self.startup_s = 0.0
        if dim < 1:
            raise ValueError('Positive embedding dimension required')
        self.dim, self.disable_kleidiai = dim, disable_kleidiai

    def __enter__(self):
        started = time.monotonic()
        ctx = mp.get_context('spawn')
        ready = ctx.Queue()
        self.pool = ctx.Pool(self.processes, initializer=initialize,
                             initargs=(self.graph, self.threads, ready, self.disable_kleidiai))
        try:
            seen = set()
            while len(seen) < self.processes:
                left = self.startup_timeout - (time.monotonic() - started)
                if left <= 0:
                    raise TimeoutError('Exact ONNX sessions did not initialize before the deadline')
                try:
                    pid, error = ready.get(timeout=left)
                except queue.Empty:
                    raise TimeoutError('Exact ONNX sessions did not initialize before the deadline') from None
                if error:
                    raise RuntimeError('Exact ONNX session initialization failed: ' + error)
                seen.add(pid)
        except BaseException:
            self.pool.terminate()
            self.pool.join()
            self.pool = None
            raise
        finally:
            ready.close()
            ready.join_thread()
        self.startup_s = time.monotonic() - started
        return self

    def embed(self, ids):
        if not ids:
            return np.empty((0,self.dim),dtype=np.float32)
        result = np.empty((len(ids), self.dim), dtype=np.float32)
        groups = (ids[i:i + self.ipc_batch] for i in range(0, len(ids), self.ipc_batch))
        start = 0
        for rows in self.pool.imap(encode_many, groups, chunksize=1):
            if rows.ndim != 2 or rows.shape[1] != self.dim or start + len(rows) > len(result):
                raise RuntimeError('Exact worker returned an invalid result shape')
            result[start:start + len(rows)] = rows
            start += len(rows)
        if start != len(result):
            raise RuntimeError('Exact worker returned too few vectors')
        return result

    def __exit__(self, exc_type, exc, tb):
        if self.pool is None:
            return
        if exc_type is not None:
            self.pool.terminate()
        else:
            self.pool.close()
        self.pool.join()
