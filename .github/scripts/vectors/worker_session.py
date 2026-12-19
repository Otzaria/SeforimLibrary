"""Bounded state shared by atomic shards in one embedding process.

No reference vectors are trusted from disk. A process may reuse the exact CPU
reference it computed for immutable inputs, but must evaluate and compare GPU
outputs again for every shard before committing that shard's manifest.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
import shutil
import time

import vector_shard as vs


@dataclass(frozen=True)
class ShardJob:
    out: Path
    skip: int
    take: int


def _count(value, name, minimum=0):
    if type(value) is not int or value < minimum:
        raise vs.ContractError(f"{name} must be an integer >= {minimum}")
    return value


def read_jobs(path, plan):
    """Read the driver's missing windows; retained windows were verified upstream."""
    try:
        doc = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise vs.ContractError(f"cannot read shard jobs: {error}") from error
    if (not isinstance(doc, dict) or doc.get("format") != "otzaria-embed-jobs"
            or type(doc.get("version")) is not int or doc["version"] != 1
            or doc.get("plan_sha256") != plan["plan_sha256"]):
        raise vs.ContractError("shard jobs do not identify this embedding plan")
    completed = _count(doc.get("completed_records"), "completed_records")
    if not isinstance(doc.get("jobs"), list):
        raise vs.ContractError("shard jobs must be a list")
    jobs, destinations, end, pending = [], set(), 0, 0
    for row in doc["jobs"]:
        if not isinstance(row, dict) or not isinstance(row.get("out"), str) or not row["out"]:
            raise vs.ContractError("each shard job needs an output path")
        skip = _count(row.get("skip"), "shard skip")
        take = _count(row.get("take"), "shard take", 1)
        out = Path(row["out"]).absolute()
        destination = out.resolve()
        if skip < end or skip >= plan["records"] or destination in destinations:
            raise vs.ContractError("shard jobs overlap, repeat an output, or exceed the plan")
        if any(destination in old.parents or old in destination.parents for old in destinations):
            raise vs.ContractError("shard output directories must not contain one another")
        destinations.add(destination)
        records = vs.owed(plan, skip, take)
        pending += records
        end = skip + records
        jobs.append(ShardJob(out, skip, take))
    if completed + pending != plan["records"]:
        raise vs.ContractError("retained records plus missing shard jobs do not cover the plan")
    checks = doc.get("space_checks", [])
    if not isinstance(checks, list):
        raise vs.ContractError("space_checks must be a list")
    for check in checks:
        if not isinstance(check, dict) or not isinstance(check.get("path"), str) or not check["path"]:
            raise vs.ContractError("each space check needs a path")
        _count(check.get("min_free_gb"), "min_free_gb")
    return jobs, completed, checks


def refuse_finished_jobs(jobs):
    """Fail before loading a model, without changing any retained output."""
    for job in jobs:
        manifest = job.out / vs.SHARD_MANIFEST_FILE
        # A manifest commits the shard. Missing data then means damaged retained
        # evidence, not permission to silently overwrite/recreate that shard.
        if manifest.exists() or manifest.is_symlink():
            raise vs.ContractError(f"{job.out} holds a finished shard; exclude it from the job list")


def check_space(checks):
    for check in checks:
        path = Path(check["path"])
        if not path.is_dir():
            raise vs.ContractError(f"storage path is unavailable: {path}")
        free = shutil.disk_usage(path).free
        if free < check["min_free_gb"] * 1024 ** 3:
            raise vs.ContractError(f"only {free / 1024 ** 3:.1f} GiB free on {path}, fewer than the "
                                   f"{check['min_free_gb']} GiB the next shard needs with the reserve; retained work is preserved")


class ImmutableInputs:
    """Reject a file replacement/edit during a process that retains derived state."""
    def __init__(self, paths):
        self.files = {Path(path): self._signature(Path(path)) for path in paths}

    def add(self, paths):
        self.check()
        self.files.update({Path(path): self._signature(Path(path)) for path in paths})

    @staticmethod
    def _signature(path):
        try:
            value = path.stat()
        except OSError as error:
            raise vs.ContractError(f"immutable worker input is unavailable: {path}") from error
        return (value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns, value.st_ctime_ns)

    def check(self):
        for path, signature in self.files.items():
            if self._signature(path) != signature:
                raise vs.ContractError(f"immutable worker input changed during this session: {path}")


class CpuReference:
    """One lazy, read-only CPU matrix for one process's fixed token-ID sample."""
    def __init__(self, loader, samples, dim, inputs):
        self.loader, self.samples, self.dim, self.inputs = loader, samples, dim, inputs
        self.values = None
        self.sha256 = None
        self.loads = 0
        self.seconds = 0.0

    def get(self):
        import numpy as np
        self.inputs.check()
        if self.values is None:
            started = time.monotonic()
            values = np.asarray(self.loader(), dtype="<f4")
            if values.shape != (self.samples, self.dim) or not np.isfinite(values).all():
                raise vs.ContractError("CPU parity reference has an invalid shape or nonfinite values")
            norms = np.linalg.norm(values.astype(np.float64), axis=1)
            if np.any(np.abs(norms - 1.0) > vs.UNIT_NORM_TOLERANCE):
                raise vs.ContractError("CPU parity reference contains a non-unit vector")
            self.inputs.check()
            self.values = np.array(values, dtype="<f4", order="C", copy=True)
            self.values.setflags(write=False)
            self.sha256 = hashlib.sha256(self.values.tobytes()).hexdigest()
            self.loads += 1
            self.seconds += time.monotonic() - started
        return self.values


class Progress:
    """Whole-plan progress; resumed records never inflate this process's rate."""
    def __init__(self, total, completed=0, started=None, clock=time.monotonic):
        self.total, self.retained, self.committed = total, completed, completed
        self.clock = clock
        self.started = self.clock() if started is None else started

    def snapshot(self, inflight=0):
        elapsed = max(0.0, self.clock() - self.started)
        new_records = self.committed - self.retained + inflight
        done = self.committed + inflight
        rate = new_records / elapsed if elapsed > 0 else 0.0
        return {"records": done, "committed_records": self.committed,
                "total_records": self.total, "retained_records": self.retained,
                "percent": 100 * done / self.total if self.total else 100.0,
                "session_seconds": elapsed, "session_records": new_records,
                "end_to_end_vec_per_s": rate,
                "eta_seconds": max(0, self.total - done) / rate if rate > 0 else None}

    def message(self, inflight=0):
        row = self.snapshot(inflight)
        eta = "pending" if row["eta_seconds"] is None else f"{row['eta_seconds'] / 3600:.2f} h"
        return (f"progress: {row['records']:,}/{self.total:,} ({row['percent']:.2f}%); "
                f"{self.committed:,} committed, {inflight:,} in current shard; "
                f"{row['end_to_end_vec_per_s']:.1f} vectors/s including session overhead; "
                f"estimated embedding remaining {eta}")

    def commit(self, records):
        self.committed += records
