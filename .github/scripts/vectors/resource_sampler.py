"""Bounded sampled RSS and filesystem pressure; never records argv or paths.

Linux RSS sums the measured process and its observed descendants. Shared pages
can occur in multiple processes, and short peaks between samples are missed.
Filesystem counters describe the whole filesystem, including unrelated writers.
This is diagnostic sampling, not an allocation quota or an ownership estimate.
"""
from __future__ import annotations

from collections import defaultdict, deque
import json
import math
import os
from pathlib import Path
import re
import threading
import time

MAX_PROCESSES = 4096
MAX_PATHS = 16
SCAN_BUDGET_S = 0.05


def _process(path):
    # /proc stat's comm field can contain spaces and ')' characters. Fields
    # after its final ')' contain PPID, start ticks and resident page count.
    with path.open("r") as stream:
        fields = stream.read(4096).rsplit(")", 1)[1].split()
    return int(fields[1]), int(fields[19]), max(0, int(fields[21]))


def process_tree(root_pid, root_start, tracked, proc_root=Path("/proc"),
                 max_processes=MAX_PROCESSES, scan_budget_s=SCAN_BUDGET_S):
    """Read one bounded process table; retain identities, never command names."""
    table, truncated, scanned = {}, False, 0
    started = time.monotonic()
    try:
        with os.scandir(proc_root) as entries:
            for entry in entries:
                if not entry.name.isdecimal():
                    continue
                if scanned >= max_processes or time.monotonic() - started >= scan_budget_s:
                    truncated = True
                    break
                scanned += 1
                try:
                    table[int(entry.name)] = _process(Path(entry.path) / "stat")
                except (OSError, ValueError, IndexError):
                    continue  # exited, inaccessible, or unavailable on this OS
    except OSError:
        return {"rss_bytes": None, "identities": {}, "truncated": False}
    seeds = {pid for pid, identity in tracked.items() if pid in table and table[pid][1] == identity}
    if root_pid in table and table[root_pid][1] == root_start:
        seeds.add(root_pid)
    children = defaultdict(list)
    for pid, (parent, _, _) in table.items():
        children[parent].append(pid)
    selected, queue = set(), deque(seeds)
    while queue:
        pid = queue.popleft()
        if pid in selected:
            continue
        selected.add(pid)
        queue.extend(children.get(pid, ()))
    if not selected:
        return {"rss_bytes": None, "identities": {}, "truncated": truncated}
    page_size = os.sysconf("SC_PAGE_SIZE")
    return {"rss_bytes": sum(table[pid][2] for pid in selected) * page_size,
            "identities": {pid: table[pid][1] for pid in selected}, "truncated": truncated}


def filesystem_snapshot(paths):
    """Deduplicate aliases by kernel device ID, without scanning any directory."""
    result, unavailable = {}, 0
    for label, path in paths.items():
        try:
            device = os.stat(path).st_dev
            key = f"{os.major(device)}:{os.minor(device)}"
            if key in result:
                result[key]["labels"].append(label)
                continue
            values = os.statvfs(path)
            fragment = values.f_frsize or values.f_bsize
            row = {"device": key, "labels": [label], "capacity_bytes": values.f_blocks * fragment,
                   "available_bytes": values.f_bavail * fragment,
                   "used_bytes": (values.f_blocks - values.f_bfree) * fragment}
            result[key] = row
        except (OSError, AttributeError, ValueError):
            unavailable += 1
    return result, unavailable


class ResourceSampler:
    def __init__(self, paths=None, interval_s=1.0, proc_root=Path("/proc")):
        self.paths = paths or {}
        self.interval_s = interval_s
        self.proc_root = Path(proc_root)
        self.root_pid, self.root_start = None, None
        self.tracked = {}
        self.stop_event, self.wake, self.ready = threading.Event(), threading.Event(), threading.Event()
        self.lock = threading.Lock()
        self.thread = None
        self.data = {"format": "otzaria-sampled-resources-v1", "interval_s": interval_s,
                     "started_unix_s": time.time(), "samples": 0, "process_samples": 0,
                     "peak_tree_rss_bytes": 0, "peak_processes": 0, "proc_scan_truncations": 0,
                     "unavailable_process_samples": 0, "unavailable_filesystem_samples": 0,
                     "monitor_errors": 0, "configuration_errors": 0, "filesystems": {},
                     "sampling_wall_s": 0, "sampling_cpu_s": 0, "omitted_filesystems": 0,
                     "scan_process_limit": MAX_PROCESSES, "scan_time_budget_s": SCAN_BUDGET_S}

    @classmethod
    def from_environment(cls):
        paths, errors = {}, 0
        try:
            raw = os.environ.get("VECTORS_RESOURCE_PATHS", "{}")
            if len(raw) > 65536:
                raise ValueError()
            supplied = json.loads(raw)
            if not isinstance(supplied, dict) or len(supplied) > MAX_PATHS:
                raise ValueError()
            for label, path in supplied.items():
                if (not isinstance(label, str) or re.fullmatch(r"[A-Za-z0-9_.-]{1,48}", label) is None
                        or not isinstance(path, str) or not path or len(path) > 4096 or "\0" in path):
                    raise ValueError()
            paths = supplied
        except (ValueError, TypeError):
            errors += 1
        try:
            interval = float(os.environ.get("VECTORS_RESOURCE_INTERVAL_S", "1"))
            if not math.isfinite(interval) or not 0.1 <= interval <= 60:
                raise ValueError()
        except ValueError:
            interval, errors = 1.0, errors + 1
        result = cls(paths, interval)
        result.data["configuration_errors"] = errors
        return result

    def start(self):
        self.thread = threading.Thread(target=self._run, name="vector-resource-sampler", daemon=True)
        self.thread.start()
        # Usually one local statvfs call per filesystem. A slow/unavailable
        # mount must not delay launching the actual command indefinitely.
        self.ready.wait(0.1)
        return self

    def attach(self, pid):
        try:
            identity = _process(self.proc_root / str(pid) / "stat")[1]
        except (OSError, ValueError, IndexError):
            identity = None
        with self.lock:
            self.root_pid, self.root_start = pid, identity
        self.wake.set()

    def _sample(self):
        with self.lock:
            root_pid, root_start, tracked = self.root_pid, self.root_start, dict(self.tracked)
        process = (process_tree(root_pid, root_start, tracked, self.proc_root) if root_pid is not None
                   else {"rss_bytes": None, "identities": {}, "truncated": False})
        volumes, unavailable = filesystem_snapshot(self.paths)
        with self.lock:
            self.data["samples"] += 1
            self.data["unavailable_filesystem_samples"] += unavailable
            if root_pid is not None:
                self.data["proc_scan_truncations"] += int(process["truncated"])
                if process["rss_bytes"] is not None:
                    self.tracked = process["identities"]
                    self.data["process_samples"] += 1
                    self.data["peak_tree_rss_bytes"] = max(self.data["peak_tree_rss_bytes"], process["rss_bytes"])
                    self.data["peak_processes"] = max(self.data["peak_processes"], len(process["identities"]))
                else:
                    self.data["unavailable_process_samples"] += 1
            for device, sample in volumes.items():
                if device not in self.data["filesystems"]:
                    if len(self.data["filesystems"]) >= MAX_PATHS:
                        self.data["omitted_filesystems"] += 1
                        continue
                    self.data["filesystems"][device] = {"device": device, "labels": sample["labels"],
                        "samples": 0, "initial_used_bytes": sample["used_bytes"],
                        "peak_used_bytes": sample["used_bytes"], "max_used_growth_bytes": 0,
                        "min_available_bytes": sample["available_bytes"],
                        "capacity_bytes": sample["capacity_bytes"]}
                row = self.data["filesystems"][device]
                row["samples"] += 1
                row["min_available_bytes"] = min(row["min_available_bytes"], sample["available_bytes"])
                row["peak_used_bytes"] = max(row["peak_used_bytes"], sample["used_bytes"])
                row["max_used_growth_bytes"] = max(0, row["peak_used_bytes"] - row["initial_used_bytes"])

    def _run(self):
        while True:
            started, cpu_started = time.monotonic(), time.thread_time()
            try:
                self._sample()
            except Exception:
                # No exception text: paths and system-specific errors can
                # contain sensitive material. Sampling never aborts a build.
                with self.lock:
                    self.data["monitor_errors"] += 1
            finally:
                with self.lock:
                    self.data["sampling_wall_s"] += time.monotonic() - started
                    self.data["sampling_cpu_s"] += time.thread_time() - cpu_started
                self.ready.set()
            if self.stop_event.is_set():
                return
            self.wake.wait(self.interval_s)
            self.wake.clear()

    def stop(self):
        self.stop_event.set()
        self.wake.set()
        if self.thread is not None:
            self.thread.join(0.5)
        with self.lock:
            result = dict(self.data)
            result["filesystems"] = [dict(row) for row in self.data["filesystems"].values()]
        result["sampler_stopped"] = self.thread is None or not self.thread.is_alive()
        result["notes"] = [
            "Sampled process-tree RSS sums resident pages; shared pages may be counted more than once.",
            "Short peaks and processes between samples can be missed; truncated scans are explicit.",
            "Filesystem high-water covers all writers on each device, not only this command.",
            "A blocked OS metrics read is abandoned after bounded shutdown; its daemon thread cannot keep the command wrapper alive.",
            "GPU VRAM is not included; worker GPU metrics remain separate."]
        return result
