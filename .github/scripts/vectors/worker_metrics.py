"""Monotonic worker metrics; no model import and no hardware polling subprocesses."""
from collections import defaultdict
from contextlib import contextmanager
import os
import resource
import threading
import time
from pathlib import Path
import math


class Metrics:
    def __init__(self):
        self.started = time.monotonic()
        self.cpu_started = time.process_time()
        self.children_started = self._children_cpu()
        self.seconds = defaultdict(float)
        self.counts = defaultdict(int)
        self.lock = threading.Lock()

    @staticmethod
    def _children_cpu():
        r = resource.getrusage(resource.RUSAGE_CHILDREN)
        return r.ru_utime + r.ru_stime

    @contextmanager
    def phase(self, name):
        started = time.monotonic()
        try:
            yield
        finally:
            with self.lock:
                self.seconds[name] += time.monotonic() - started

    def add(self, name, value):
        with self.lock:
            self.counts[name] += value

    def report(self):
        r = resource.getrusage(resource.RUSAGE_SELF)
        with self.lock:
            return {"elapsed_s": time.monotonic() - self.started,
                    "process_cpu_s": time.process_time() - self.cpu_started,
                    "reaped_children_cpu_s": self._children_cpu() - self.children_started,
                    "peak_process_rss_kib": r.ru_maxrss if os.uname().sysname != "Darwin" else r.ru_maxrss // 1024,
                    "phase_seconds": dict(self.seconds), "counts": dict(self.counts),
                    "note": "Prefetched phases overlap; do not sum their wall times. Child CPU is available after workers exit."}


def available_cpus():
    try:
        count = max(1, len(os.sched_getaffinity(0)))
    except (AttributeError, NotImplementedError, OSError):
        count = max(1, os.cpu_count() or 1)
    try:
        quota, period = Path("/sys/fs/cgroup/cpu.max").read_text().split()
        if quota != "max":
            count = min(count, max(1, math.ceil(int(quota) / int(period))))
    except (OSError, ValueError, ZeroDivisionError):
        pass
    configured = os.environ.get("OTZARIA_VECTOR_THREADS")
    if configured is not None:
        try:
            cap = int(configured)
        except ValueError:
            raise ValueError("OTZARIA_VECTOR_THREADS must be a positive integer") from None
        if cap < 1:
            raise ValueError("OTZARIA_VECTOR_THREADS must be a positive integer")
        count = min(count, cap)
    return count


def available_memory_bytes():
    limits = []
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemAvailable:"):
                limits.append(int(line.split()[1]) * 1024)
                break
    except (OSError, ValueError):
        pass
    try:
        maximum = Path("/sys/fs/cgroup/memory.max").read_text().strip()
        current = int(Path("/sys/fs/cgroup/memory.current").read_text())
        if maximum != "max":
            limits.append(max(0, int(maximum) - current))
    except (OSError, ValueError):
        pass
    return min(limits) if limits else None


def process_budget(requested, threads, graph_bytes, memory_mib=None, reserved_threads=0):
    """Bound concurrent sessions by effective CPUs and an explicit memory budget.

    The 3x graph-size allowance is conservative accounting, not an ORT RSS
    guarantee. The receipt reports it so a measured model profile can override
    the budget. No hidden inference-mode or graph changes occur.
    """
    if requested < 1 or threads < 1 or (memory_mib is not None and memory_mib < 1):
        raise ValueError("processes, threads and explicit memory budget must be positive")
    cpus = available_cpus()
    if reserved_threads < 0 or reserved_threads >= cpus:
        raise ValueError("overlapped host threads leave no CPU capacity for model sessions")
    inference_cpus = cpus - reserved_threads
    threads = min(threads, inference_cpus)
    processes = min(requested, max(1, inference_cpus // threads))
    estimated = max(64 << 20, graph_bytes * 3)
    available = available_memory_bytes()
    budget_bytes = memory_mib << 20 if memory_mib is not None else None
    if available is not None:
        # Leave a quarter of currently available memory for token buffers,
        # parent allocations and other live work. An explicit cap can lower it.
        observed_budget = int(available * 0.75)
        budget_bytes = min(budget_bytes, observed_budget) if budget_bytes is not None else observed_budget
    if budget_bytes is not None:
        slots = budget_bytes // estimated
        if slots < 1:
            raise ValueError("CPU memory budget cannot hold one estimated model session")
        processes = min(processes, slots)
    return processes, threads, {"available_cpus": cpus, "requested_processes": requested,
                               "reserved_overlapped_host_threads": reserved_threads,
                               "processes": processes, "threads_per_process": threads,
                               "cpu_memory_mib": memory_mib,
                               "observed_available_bytes": available,
                               "effective_session_budget_bytes": budget_bytes,
                               "estimated_session_bytes": estimated}


def host_thread_environment(prefetch_chunks, requested_tokenizer_threads=0):
    """Allocate simultaneous host work without counting sequential stages twice."""
    cpus = available_cpus()
    if requested_tokenizer_threads < 0:
        raise ValueError("tokenizer threads must be nonnegative (zero selects automatically)")
    effective_prefetch = prefetch_chunks if cpus > 1 else 0
    ceiling = max(1, cpus - 1) if effective_prefetch else cpus
    automatic = 2 if effective_prefetch else 4
    threads = min(ceiling, requested_tokenizer_threads or automatic)
    environment = {name: "1" for name in ("OMP_NUM_THREADS", "MKL_NUM_THREADS", "OPENBLAS_NUM_THREADS",
                                           "BLIS_NUM_THREADS", "VECLIB_MAXIMUM_THREADS", "NUMEXPR_NUM_THREADS")}
    environment.update(RAYON_NUM_THREADS=str(threads), TOKENIZERS_PARALLELISM="true" if threads > 1 else "false")
    return effective_prefetch, threads, environment
