#!/usr/bin/env python3
"""Opt-in bounded storage/compression experiment; never evicts system caches.

A read-only prefix sample (64 MiB by default) is copied into temporary scratch
directories. Every copy and compression is verified and removed after its run.
The first observation is NOT a cold-cache measurement. Three or more subsequent
runs follow an explicit sample read; conclusions apply only to this sample and
these filesystems. Upload/download costs require a supplied measured rate and
the reference identifying that measurement.
"""
import argparse
from contextlib import contextmanager
import hashlib
import json
import math
import os
from pathlib import Path
import resource
import shutil
import statistics
import subprocess
import tempfile
import time

import vector_shard as vs


def signature(path):
    stat = Path(path).stat()
    return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def usage():
    parent = resource.getrusage(resource.RUSAGE_SELF)
    child = resource.getrusage(resource.RUSAGE_CHILDREN)
    return {"cpu_s": parent.ru_utime + parent.ru_stime + child.ru_utime + child.ru_stime,
            "input_blocks": parent.ru_inblock + child.ru_inblock,
            "output_blocks": parent.ru_oublock + child.ru_oublock}


@contextmanager
def measured(row):
    before, began = usage(), time.monotonic()
    try:
        yield
    finally:
        row["wall_s"] = time.monotonic() - began
        row.update({key: value - before[key] for key, value in usage().items()})


def filesystem(path):
    path = Path(path).resolve()
    stat, mount = os.statvfs(path), {}
    try:
        for line in Path("/proc/self/mountinfo").read_text().splitlines():
            before, after = line.split(" - ", 1)
            fields = before.split()
            point = fields[4].replace("\\040", " ").replace("\\011", "\t").replace("\\134", "\\")
            candidate = Path(point)
            if (path == candidate or candidate in path.parents) and len(point) > len(mount.get("mountpoint", "")):
                mount = {"mountpoint": point, "type": after.split()[0], "mount_options": fields[5]}
    except (OSError, ValueError, IndexError):
        pass
    return {"path": str(path), "device": path.stat().st_dev, "block_size": stat.f_frsize,
            "available_bytes": stat.f_bavail * stat.f_frsize, **mount}


def file_digest(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def sync_file(path):
    with Path(path).open("rb") as stream:
        os.fsync(stream.fileno())


def sequential_read(path, wanted):
    if file_digest(path) != wanted:
        raise ValueError("sample bytes changed during benchmark")


def zstd_restore_digest(binary, compressed):
    # Stream verification rather than allocating an uncompressed sample copy.
    with tempfile.TemporaryFile() as errors:
        child = subprocess.Popen([binary, "-q", "-d", "-c", "--", str(compressed)], stdout=subprocess.PIPE, stderr=errors)
        try:
            got = hashlib.file_digest(child.stdout, "sha256").hexdigest()
            child.stdout.close()
            if child.wait() != 0:
                raise ValueError("zstd decompression failed")
            return got
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()


def summarize(rows, upload_rate=None, download_rate=None):
    groups = {}
    for row in rows:
        if row.get("status") != "complete" or row.get("cache_state") != "after_one_complete_read":
            continue
        key = (row["scratch"], row["operation"], row.get("level"), row.get("threads"))
        groups.setdefault(key, []).append(row)
    points = []
    for (scratch, operation, level, threads), group in groups.items():
        if len(group) < 3:
            continue
        point = {"scratch": scratch, "operation": operation, "level": level, "threads": threads,
                 "repeats": len(group), "median_wall_s": statistics.median(r["wall_s"] for r in group),
                 "min_wall_s": min(r["wall_s"] for r in group), "max_wall_s": max(r["wall_s"] for r in group),
                 "median_cpu_s": statistics.median(r["cpu_s"] for r in group)}
        if operation == "zstd":
            sizes = {r["compressed_bytes"] for r in group}
            if len(sizes) != 1:
                continue
            size = sizes.pop()
            point.update(compressed_bytes=size, median_decompress_s=statistics.median(r["decompress_wall_s"] for r in group))
            if upload_rate is not None:
                point["estimated_compress_and_upload_s"] = point["median_wall_s"] + size / upload_rate
            if download_rate is not None:
                point["estimated_download_and_decompress_s"] = size / download_rate + point["median_decompress_s"]
        points.append(point)
    return points


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--input", type=Path, required=True)
    ap.add_argument("--scratch", type=Path, action="append", required=True)
    ap.add_argument("--output", type=Path, required=True)
    ap.add_argument("--max-sample-mib", type=int, default=64)
    ap.add_argument("--sample-offset", type=int, default=0)
    ap.add_argument("--min-free-mib", type=int, default=128)
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--zstd-level", type=int, action="append")
    ap.add_argument("--zstd-threads", type=int, action="append")
    ap.add_argument("--skip-compression", action="store_true")
    ap.add_argument("--measured-upload-bytes-per-second", type=float)
    ap.add_argument("--upload-measurement-reference")
    ap.add_argument("--measured-download-bytes-per-second", type=float)
    ap.add_argument("--download-measurement-reference")
    a = ap.parse_args(argv)
    if a.repeats < 3 or a.max_sample_mib < 1 or min(a.sample_offset, a.min_free_mib) < 0:
        ap.error("at least three repeats, positive sample cap, nonnegative offset/reserve required")
    levels, threads = sorted(set(a.zstd_level or [1, 10])), sorted(set(a.zstd_threads or [1, 2]))
    if min(levels) < 1 or max(levels) > 19 or min(threads) < 1 or max(threads) > 64:
        ap.error("zstd levels must be 1..19 and explicit threads 1..64")
    for direction in ("upload", "download"):
        rate, reference = getattr(a, f"measured_{direction}_bytes_per_second"), getattr(a, f"{direction}_measurement_reference")
        if (rate is None) != (reference is None) or (rate is not None and (not math.isfinite(rate) or rate <= 0 or not reference.strip())):
            ap.error(f"{direction} estimates require a positive measured rate and its measurement reference")
    if not a.input.is_file() or a.input.resolve() == a.output.resolve():
        ap.error("input must be a file distinct from the output receipt")
    before = signature(a.input)
    sample_bytes = min(a.max_sample_mib << 20, before[2] - a.sample_offset)
    if sample_bytes <= 0:
        ap.error("sample offset is outside a nonempty input")
    scratch = list(dict.fromkeys(p.resolve() for p in a.scratch))
    for path in scratch:
        path.mkdir(parents=True, exist_ok=True)
        if shutil.disk_usage(path).free < 3 * sample_bytes + (a.min_free_mib << 20):
            ap.error(f"scratch location lacks the bounded sample + reserve: {path}")
    a.output.parent.mkdir(parents=True, exist_ok=True)
    binary = shutil.which("zstd")
    body = {"format": "otzaria-pipeline-benchmark", "version": 1, "status": "running",
            "source": {"path": str(a.input.resolve()), "signature": before, "offset": a.sample_offset, "sample_bytes": sample_bytes},
            "filesystems": [filesystem(path) for path in scratch], "runs": [], "cold_cache_status": "not_measured",
            "scope": "bounded byte sample; first observation has uncontrolled cache state; no system cache eviction",
            "network": {"upload_bytes_per_second": a.measured_upload_bytes_per_second, "upload_measurement_reference": a.upload_measurement_reference,
                        "download_bytes_per_second": a.measured_download_bytes_per_second, "download_measurement_reference": a.download_measurement_reference},
            "zstd": {"available": bool(binary), "path": binary}}

    def save():
        body["points"] = summarize(body["runs"], a.measured_upload_bytes_per_second, a.measured_download_bytes_per_second)
        vs.write_json_atomic(a.output, {"body": body, "seal": digest(body)})

    with tempfile.TemporaryDirectory(prefix="vector-io-sample-", dir=scratch[0]) as sample_dir:
        sample = Path(sample_dir) / "immutable.sample"
        with a.input.open("rb") as source, sample.open("wb") as target:
            source.seek(a.sample_offset)
            remaining = sample_bytes
            while remaining:
                data = source.read(min(1 << 20, remaining))
                if not data:
                    raise ValueError("source ended during sample copy")
                target.write(data)
                remaining -= len(data)
            target.flush()
            os.fsync(target.fileno())
        if signature(a.input) != before:
            raise ValueError("source changed while its bounded sample was read")
        sample.chmod(0o444)
        wanted = file_digest(sample)
        body["source"]["sample_sha256"] = wanted
        for location in scratch:
            with tempfile.TemporaryDirectory(prefix="vector-io-benchmark-", dir=location) as folder:
                root = Path(folder)
                local = root / "read.sample"
                shutil.copyfile(sample, local)
                sync_file(local)
                operations = [("sequential_read", None, None), ("copy", None, None), ("reflink", None, None)]
                if not a.skip_compression:
                    operations += [("zstd", level, thread) for level in levels for thread in threads]
                for operation, level, thread in operations:
                    for repeat in range(a.repeats + 1):
                        row = {"scratch": str(location), "operation": operation, "level": level, "threads": thread,
                               "repeat": repeat, "status": "failed", "sample_bytes": sample_bytes,
                               "cache_state": "first_observation_uncontrolled" if repeat == 0 else "after_one_complete_read"}
                        destination = root / ("result.zst" if operation == "zstd" else "result.sample")
                        try:
                            if repeat:
                                sequential_read(local if operation in ("sequential_read", "zstd") else sample, wanted)
                            if operation == "zstd" and binary is None:
                                row.update(status="unavailable", reason="zstd is not installed")
                            else:
                                with measured(row):
                                    if operation == "sequential_read":
                                        sequential_read(local, wanted)
                                    elif operation == "copy":
                                        shutil.copyfile(sample, destination)
                                        sync_file(destination)
                                    elif operation == "reflink":
                                        completed = subprocess.run(["cp", "--reflink=always", "--", str(sample), str(destination)],
                                                                   capture_output=True, text=True, check=False)
                                        if completed.returncode:
                                            row.update(status="unsupported", reason=completed.stderr[-500:])
                                        else:
                                            sync_file(destination)
                                    else:
                                        subprocess.run([binary, "-q", "-f", f"-{level}", f"-T{thread}", "-o", str(destination), "--", str(local)],
                                                       capture_output=True, check=True)
                                        sync_file(destination)
                                if row["status"] != "unsupported":
                                    if operation == "zstd":
                                        row["compressed_bytes"] = destination.stat().st_size
                                        began = time.monotonic()
                                        if zstd_restore_digest(binary, destination) != wanted:
                                            raise ValueError("zstd round-trip digest differs")
                                        row["decompress_wall_s"] = time.monotonic() - began
                                    elif operation in ("copy", "reflink"):
                                        sequential_read(destination, wanted)
                                    row["status"] = "complete"
                        except (OSError, ValueError, subprocess.SubprocessError) as error:
                            row.update(status="failed", error=f"{type(error).__name__}: {error}")
                        finally:
                            destination.unlink(missing_ok=True)
                        body["runs"].append(row)
                        save()
        if signature(a.input) != before:
            body["status"] = "invalid_source"
            save()
            raise ValueError("source changed during benchmark; sample receipt is not current")
    body["status"] = "complete"
    save()
    print(json.dumps({"report": str(a.output), "sample_bytes": sample_bytes, "measurement_points": len(body["points"])}))
    return 0 if body["points"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
