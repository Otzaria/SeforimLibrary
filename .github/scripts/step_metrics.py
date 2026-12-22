#!/usr/bin/env python3
"""Per-step resource measurement for the release job, and its rendered summary.

  step_metrics.py run --name NAME [--kind compute|wait|network] [--jvm] -- COMMAND...
  step_metrics.py begin --name NAME / end --name NAME [--kind KIND]
  step_metrics.py summary

`run` executes COMMAND unchanged (same process group, stdio, environment and
exit status) and appends one JSON record beneath $RUNNER_TEMP/step-metrics,
isolated by GitHub run ID, attempt and job (or $RUNNER_TEMP/step-metrics.jsonl
outside Actions):
wall, CPU, max single-process RSS and disk block I/O of the command's whole
process tree, sampled tree RSS and filesystem growth
(vectors/resource_sampler.py), host network bytes and, with --jvm, a GC summary
per JVM from -Xlog:gc added through JAVA_TOOL_OPTIONS. On Linux the wrapper is
a child subreaper: a descendant orphaned on the way (Gradle's single-use daemon
when its client exits first) is reparented here and reaped as it exits, and one
still running when the command exits adds its usage so far from /proc without
being waited for. Nothing is logged while the command runs. Measurement never
changes the command's outcome: every measurement failure is recorded and
reported as a warning by `summary`, which renders the records into
$GITHUB_STEP_SUMMARY (a table plus the raw JSON). begin/end time a span of
shell functions (wall and host network only; a span left open is reported).
"""
from __future__ import annotations

import argparse
from collections import defaultdict
import json
import os
from pathlib import Path
import re
import resource
import signal
import subprocess
import sys
import threading
import time

FORMAT = "otzaria-step-metrics-v1"
KINDS = ("compute", "wait", "network")
GC_PAUSE = re.compile(
    r"\bGC\(\d+\) Pause (?P<kind>[^()]+?) .*?(?P<before>\d+)(?P<bu>[KMG])->(?P<after>\d+)(?P<au>[KMG])"
    r"\((?P<cap>\d+)(?P<cu>[KMG])\) (?P<ms>[\d.]+)ms")
GC_USING = re.compile(r"\bUsing (?P<name>[A-Za-z0-9 ]+)$")
UNIT = {"K": 1 << 10, "M": 1 << 20, "G": 1 << 30}
PR_SET_CHILD_SUBREAPER = 36


def metrics_dir() -> Path:
    root = Path(os.environ.get("RUNNER_TEMP") or "/tmp")
    run_id = os.environ.get("GITHUB_RUN_ID")
    if not run_id:
        return root  # Keep the local CLI's shared log across separate invocations.
    attempt = os.environ.get("GITHUB_RUN_ATTEMPT") or "1"
    job = os.environ.get("GITHUB_JOB") or "job"
    if not re.fullmatch(r"[0-9]+", run_id) or not re.fullmatch(r"[0-9]+", attempt):
        raise ValueError("invalid GitHub run ID or attempt")
    if not re.fullmatch(r"[A-Za-z0-9_-]+", job):
        raise ValueError("invalid GitHub job ID")
    return root / "step-metrics" / f"{run_id}-{attempt}" / job


def records_path() -> Path:
    return metrics_dir() / "step-metrics.jsonl"


def network_bytes(proc_net=Path("/proc/net/dev")):
    """Host-wide rx/tx bytes over every non-loopback interface; None off Linux."""
    try:
        rx = tx = 0
        for line in proc_net.read_text().splitlines()[2:]:
            name, _, fields = line.partition(":")
            if name.strip() == "lo":
                continue
            values = fields.split()
            rx, tx = rx + int(values[0]), tx + int(values[8])
        return {"rx": rx, "tx": tx}
    except (OSError, ValueError, IndexError):
        return None


def jvm_main_class(cmdline: list) -> str | None:
    """The main class (or -jar file name) of a java argv; never any argument or classpath."""
    args = iter(cmdline[1:])
    for token in args:
        if token in ("-cp", "-classpath", "--class-path", "--module-path", "-p", "--add-opens", "--add-exports"):
            next(args, None)
        elif token == "-jar":
            jar = next(args, None)
            return Path(jar).name if jar else None
        elif token in ("-m", "--module"):
            return next(args, None)
        elif not token.startswith("-") and not token.startswith("@"):
            return token if re.fullmatch(r"[A-Za-z_$][\w$.]*", token) else None
    return None


class JvmWatcher:
    """Names the JVMs of the measured tree by pid, from /proc, while they run."""

    def __init__(self, sampler, proc_root=Path("/proc"), interval_s=2.0):
        self.sampler, self.proc_root, self.interval_s = sampler, proc_root, interval_s
        self.names, self.errors = {}, 0
        self.stop_event = threading.Event()
        self.thread = threading.Thread(target=self._run, name="step-metrics-jvms", daemon=True)

    def _scan(self):
        with self.sampler.lock:
            pids = list(self.sampler.tracked)
        for pid in pids:
            if pid in self.names:
                continue
            try:
                if (self.proc_root / str(pid) / "comm").read_text().strip() != "java":
                    continue
                raw = (self.proc_root / str(pid) / "cmdline").read_bytes()
            except OSError:
                continue
            self.names[pid] = jvm_main_class(raw.decode("utf-8", "replace").split("\0")) or "unidentified"

    def _run(self):
        while not self.stop_event.wait(self.interval_s):
            try:
                self._scan()
            except Exception:
                self.errors += 1

    def start(self):
        self.thread.start()
        return self

    def stop(self):
        self.stop_event.set()
        self.thread.join(0.5)
        return self.names


def gc_summary(path: Path) -> dict:
    """Pauses, total/max pause time and heap high-water from one -Xlog:gc file."""
    result = {"collector": None, "pauses": 0, "pause_total_ms": 0.0, "pause_max_ms": 0.0,
              "full_pauses": 0, "peak_heap_used_bytes": 0, "peak_heap_capacity_bytes": 0}
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        using = GC_USING.search(line)
        if using and result["collector"] is None:
            result["collector"] = using.group("name").strip()
        match = GC_PAUSE.search(line)
        if not match:
            continue
        ms = float(match.group("ms"))
        result["pauses"] += 1
        result["full_pauses"] += int(match.group("kind").startswith("Full"))
        result["pause_total_ms"] += ms
        result["pause_max_ms"] = max(result["pause_max_ms"], ms)
        result["peak_heap_used_bytes"] = max(
            result["peak_heap_used_bytes"], int(match.group("before")) * UNIT[match.group("bu")])
        result["peak_heap_capacity_bytes"] = max(
            result["peak_heap_capacity_bytes"], int(match.group("cap")) * UNIT[match.group("cu")])
    result["pause_total_ms"] = round(result["pause_total_ms"], 3)
    return result


def adopt_orphans() -> str | None:
    """Make this wrapper the reaper of every descendant orphaned while the command runs.

    RUSAGE_CHILDREN counts only descendants reaped up the chain to this process.
    Without this a descendant whose parent exits first is reparented to init and
    reaped there, its CPU, peak RSS and block I/O lost: Gradle's single-use daemon
    did the whole of a 98-minute generate-db, recorded as cpu=10.6s (run 50295358837).
    Returns why orphans cannot be counted, or None."""
    if not sys.platform.startswith("linux"):
        return "orphaned descendants not counted (no child subreaper on this OS)"
    import ctypes
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) != 0:
        return f"orphaned descendants not counted (prctl errno {ctypes.get_errno()})"
    return None


def wait_reaping(child) -> int:
    """Wait for the command, reaping each adopted orphan as it exits so that none
    lingers as a zombie (a `kill -0` liveness check sees it gone, as under init)."""
    while True:
        try:
            pid, status, _ = os.wait4(-1, 0)
        except ChildProcessError:
            return child.wait()
        if pid == child.pid:
            child.returncode = os.waitstatus_to_exitcode(status)
            return child.returncode


def reap_exited() -> bool:
    """Reap without blocking; report whether accounting changed."""
    reaped = False
    while True:
        try:
            pid, _, _ = os.wait4(-1, os.WNOHANG)
        except ChildProcessError:
            return reaped
        if pid == 0:
            return reaped
        reaped = True


def running_descendants(root_pid: int, proc_root=Path("/proc")) -> dict:
    """Best-effort live-tree snapshot, disjoint from RUSAGE_CHILDREN.

    Reap again after reading /proc: a daemon can exit during the scan, when its
    VmHWM has already disappeared. Retry in that case so wait4 supplies its full
    peak RSS and its CPU/I/O is not also included in the live snapshot. Retries
    are bounded; unstable trees become measurement warnings, never build failures.
    """
    for _ in range(3):
        reap_exited()
        try:
            usage = _running_snapshot(root_pid, proc_root)
        except ProcessLookupError:
            continue
        if not reap_exited():
            return usage
    raise RuntimeError("process tree changed during all snapshot attempts")


def _proc_usage(path):
    with path.open(encoding="utf-8", errors="replace") as stream:
        # comm may hold spaces and ')': fields follow its last ')'.
        fields = stream.read().rsplit(")", 1)[1].split()
    # ppid, starttime, state, utime, stime, cutime, cstime.
    return (int(fields[1]), int(fields[19]), fields[0], *map(int, fields[11:15]))


def _running_snapshot(root_pid, proc_root):
    table = {}
    with os.scandir(proc_root) as entries:
        for entry in entries:
            if not entry.name.isdecimal():
                continue
            try:
                table[int(entry.name)] = _proc_usage(Path(entry.path) / "stat")
            except (OSError, ValueError, IndexError):
                continue  # exited meanwhile
    children = defaultdict(list)
    for pid, (parent, *_) in table.items():
        children[parent].append(pid)
    found, queue = set(), list(children[root_pid])
    while queue:
        pid = queue.pop()
        if pid in found:
            continue
        found.add(pid)
        queue.extend(children[pid])
    tick = os.sysconf("SC_CLK_TCK")
    usage = {"processes": len(found), "user_s": 0.0, "system_s": 0.0, "max_rss_bytes": 0,
             "read_bytes": 0, "write_bytes": 0, "unreadable": 0, "inherited_rss_unknown": 0}
    for pid in found:
        _, _, _, utime, stime, cutime, cstime = table[pid]
        if cutime or cstime:
            # VmHWM covers this process only, unlike wait4's inherited maxrss.
            usage["inherited_rss_unknown"] += 1
        usage["user_s"] += (utime + cutime) / tick
        usage["system_s"] += (stime + cstime) / tick
        unreadable = False
        try:
            status = (proc_root / str(pid) / "status").read_text(encoding="utf-8", errors="replace")
            hwm = re.search(r"^VmHWM:\s+(\d+) kB", status, re.M)  # absent once a zombie
            if hwm is None:
                unreadable = True
            usage["max_rss_bytes"] = max(usage["max_rss_bytes"], int(hwm.group(1)) << 10 if hwm else 0)
            io = dict(line.split(":", 1) for line in (proc_root / str(pid) / "io").read_text().splitlines())
            usage["read_bytes"] += int(io["read_bytes"])
            usage["write_bytes"] += int(io["write_bytes"])
        except (OSError, ValueError, KeyError):
            unreadable = True  # e.g. a setuid descendant's io; its CPU above still counts
        usage["unreadable"] += int(unreadable)
    # A parent may have waited for a child between our reads. Its cumulative
    # CPU/I/O then includes that child: discard the snapshot rather than count
    # it twice. Also reject reparenting, PID reuse, exit, or vanished processes.
    for pid in found:
        try:
            current = _proc_usage(proc_root / str(pid) / "stat")
        except (OSError, ValueError, IndexError) as error:
            raise ProcessLookupError() from error
        previous = table[pid]
        if (current[:2] != previous[:2] or (current[2] == "Z") != (previous[2] == "Z")
                or current[5:] != previous[5:]):
            raise ProcessLookupError()
    return usage


def append_record(record: dict) -> None:
    # One O_APPEND write per record: a background run and a step may append at once.
    data = (json.dumps(record, sort_keys=True) + "\n").encode("utf-8")
    path = records_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        if os.write(fd, data) != len(data):
            raise OSError("short write")
    finally:
        os.close(fd)


def run(name: str, kind: str, jvm: bool, command: list) -> int:
    errors, sampler, watcher, gc_dir = [], None, None, None
    env = dict(os.environ)
    try:
        if jvm:
            gc_dir = metrics_dir() / "step-metrics-gc" / f"{name}-{os.getpid()}"
            gc_dir.mkdir(parents=True, exist_ok=True)
            flag = f"-Xlog:gc:file={gc_dir}/gc-%p.log"
            env["JAVA_TOOL_OPTIONS"] = (env.get("JAVA_TOOL_OPTIONS", "") + " " + flag).strip()
    except Exception as error:
        errors.append(f"gc log setup: {type(error).__name__}")
        gc_dir = None
    try:
        sys.path.insert(0, str(Path(__file__).resolve().parent / "vectors"))
        from resource_sampler import ResourceSampler
        sampler = ResourceSampler({"build": "build", "workspace": "."}, interval_s=2.0).start()
    except Exception as error:
        errors.append(f"sampler start: {type(error).__name__}")
        sampler = None
    try:
        adopted = adopt_orphans()
        if adopted:
            errors.append(adopted)
    except Exception as error:
        errors.append(f"orphaned descendants not counted ({type(error).__name__})")
    before = resource.getrusage(resource.RUSAGE_CHILDREN)
    net_before = network_bytes()
    started, started_unix = time.monotonic(), time.time()
    # Signals reach the command exactly as without this wrapper (same process
    # group); the wrapper itself only keeps waiting so it can report.
    received = []
    previous = {sig: signal.signal(sig, lambda signum, _f: received.append(signum))
                for sig in (signal.SIGINT, signal.SIGTERM)}
    try:
        child = subprocess.Popen(command, env=env)
    except OSError as error:
        # What bash itself reports for a command it cannot execute.
        print(f"{command[0]}: {error.strerror}", file=sys.stderr)
        for sig, handler in previous.items():
            signal.signal(sig, handler)
        if sampler is not None:
            sampler.stop()
        return 127 if isinstance(error, FileNotFoundError) else 126
    try:
        if sampler is not None:
            sampler.attach(child.pid)
            watcher = JvmWatcher(sampler).start() if jvm else None
    except Exception as error:
        errors.append(f"sampler attach: {type(error).__name__}")
    code = wait_reaping(child)
    wall = time.monotonic() - started
    for sig, handler in previous.items():
        signal.signal(sig, handler)
    reap_exited()
    try:
        record = measure_record(name, kind, command, code, wall, started_unix, before, net_before,
                                sampler, watcher, gc_dir, errors, received)
        append_record(record)
        print(f"metrics: {name} ({kind}) wall={wall:.1f}s cpu={record['cpu_user_s'] + record['cpu_system_s']:.1f}s "
              f"max_rss={record['max_rss_bytes'] / 1048576:.0f}MiB exit={code}"
              + (f" — {len(record['measurement_errors'])} measurement error(s)" if record["measurement_errors"] else ""))
    except Exception as error:
        print(f"::warning::step metrics: {name}: record lost ({type(error).__name__})")
    return code if code >= 0 else 128 - code


def measure_record(name, kind, command, code, wall, started_unix, before, net_before,
                   sampler, watcher, gc_dir, errors, received):
    errors, running = list(errors), None
    if sys.platform.startswith("linux"):
        try:
            running = running_descendants(os.getpid())
            if running["inherited_rss_unknown"]:
                errors.append("peak RSS is a lower bound: live descendants have reaped children")
            if running["unreadable"]:
                errors.append(f"{running['unreadable']} running descendant(s): peak RSS/disk I/O unreadable")
        except Exception as error:
            errors.append(f"running descendants: {type(error).__name__}")
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    extra = running or {"user_s": 0, "system_s": 0, "max_rss_bytes": 0, "read_bytes": 0, "write_bytes": 0}
    net_after = network_bytes()
    # ru_maxrss is KiB on Linux, bytes on macOS.
    scale = 1 if sys.platform == "darwin" else 1024
    record = {
        "format": FORMAT, "name": name, "kind": kind, "exit_code": code, "wall_s": round(wall, 3),
        "started_unix_s": round(started_unix, 3), "program": Path(command[0]).name,
        "cpu_user_s": round(after.ru_utime - before.ru_utime + extra["user_s"], 3),
        "cpu_system_s": round(after.ru_stime - before.ru_stime + extra["system_s"], 3),
        "max_rss_bytes": max(after.ru_maxrss * scale, extra["max_rss_bytes"]),
        "disk_read_bytes": (after.ru_inblock - before.ru_inblock) * 512 + extra["read_bytes"],
        "disk_write_bytes": (after.ru_oublock - before.ru_oublock) * 512 + extra["write_bytes"],
        "descendants_running_at_exit": None if running is None else running["processes"],
        "network_bytes": None if net_before is None or net_after is None else
        {"rx": net_after["rx"] - net_before["rx"], "tx": net_after["tx"] - net_before["tx"]},
        "signals": received, "sampled": None, "jvms": None, "measurement_errors": errors,
    }
    if sampler is not None:
        try:
            record["sampled"] = sampler.stop()
            del record["sampled"]["notes"]
        except Exception as error:
            record["measurement_errors"].append(f"sampler stop: {type(error).__name__}")
    names = {}
    if watcher is not None:
        names = watcher.stop()
        if watcher.errors:
            record["measurement_errors"].append(f"jvm naming: {watcher.errors} scan error(s)")
    if gc_dir is not None:
        try:
            jvms = []
            for log in sorted(gc_dir.glob("gc-*.log")):
                pid = int(log.stem.split("-", 1)[1])
                jvms.append({"pid": pid, "main": names.get(pid, "unidentified"), **gc_summary(log)})
            record["jvms"] = jvms
            if not jvms:
                record["measurement_errors"].append("gc: no -Xlog:gc file was written")
        except Exception as error:
            record["measurement_errors"].append(f"gc summary: {type(error).__name__}")
    return record


def span_path(name: str) -> Path:
    return records_path().with_name(f"step-metrics-span-{name}.json")


def begin(name: str) -> int:
    try:
        path = span_path(name)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(
            {"monotonic": time.monotonic(), "unix": time.time(), "net": network_bytes()}), encoding="utf-8")
    except Exception as error:
        print(f"::warning::step metrics: {name}: span not started ({type(error).__name__})")
    return 0


def end(name: str, kind: str) -> int:
    try:
        path = span_path(name)
        start = json.loads(path.read_text(encoding="utf-8"))
        path.unlink()
        net = network_bytes()
        append_record({
            "format": FORMAT, "name": name, "kind": kind, "exit_code": 0,
            "wall_s": round(time.monotonic() - start["monotonic"], 3), "started_unix_s": round(start["unix"], 3),
            "program": None, "cpu_user_s": None, "cpu_system_s": None, "max_rss_bytes": None,
            "disk_read_bytes": None, "disk_write_bytes": None,
            "network_bytes": None if net is None or start["net"] is None else
            {"rx": net["rx"] - start["net"]["rx"], "tx": net["tx"] - start["net"]["tx"]},
            "signals": [], "sampled": None, "jvms": None, "measurement_errors": [],
        })
    except Exception as error:
        print(f"::warning::step metrics: {name}: span not recorded ({type(error).__name__})")
    return 0


def sampler_warnings(sampled) -> list:
    if sampled is None:
        return []
    warnings = []
    for key in ("monitor_errors", "configuration_errors", "proc_scan_truncations"):
        if sampled.get(key):
            warnings.append(f"sampler {key}={sampled[key]}")
    if sampled.get("process_samples", 0) == 0:
        warnings.append("sampler took no process sample")
    if sampled.get("sampler_stopped") is False:
        warnings.append("sampler thread did not stop")
    return warnings


def mib(value) -> str:
    return "–" if value is None else f"{value / 1048576:,.0f}"


def render(records: list, unreadable: int, open_spans=()) -> tuple[str, list]:
    warnings = [f"{unreadable} unreadable record line(s)"] if unreadable else []
    warnings += [f"span {name} began but never ended" for name in open_spans]
    lines = ["## Step metrics", "",
             "| step | kind | exit | wall s | CPU s | CPU/wall | max RSS MiB | tree RSS MiB | disk r/w MiB | net rx/tx MiB | GC |",
             "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|"]
    totals = dict.fromkeys(KINDS, 0.0)
    for record in records:
        cpu = None if record["cpu_user_s"] is None else record["cpu_user_s"] + record["cpu_system_s"]
        wall = record["wall_s"]
        sampled = record.get("sampled") or {}
        net = record.get("network_bytes")
        gc = "; ".join(
            f"{jvm['main'].rsplit('.', 1)[-1]}: {jvm['pauses']} pauses {jvm['pause_total_ms'] / 1000:.1f}s"
            f" (max {jvm['pause_max_ms']:.0f}ms, full {jvm['full_pauses']}) heap {mib(jvm['peak_heap_used_bytes'])}"
            f"/{mib(jvm['peak_heap_capacity_bytes'])}MiB"
            for jvm in record.get("jvms") or [] if jvm["pauses"])
        cpu_text = "–" if cpu is None else f"{cpu:,.1f}"
        ratio = "–" if cpu is None or not wall else f"{cpu / wall:.2f}"
        disk = "–" if record["disk_read_bytes"] is None else \
            f"{mib(record['disk_read_bytes'])}/{mib(record['disk_write_bytes'])}"
        network = "–" if net is None else f"{mib(net['rx'])}/{mib(net['tx'])}"
        lines.append(
            f"| {record['name']} | {record['kind']} | {record['exit_code']} | {wall:,.1f} | {cpu_text} | {ratio} | "
            f"{mib(record['max_rss_bytes'])} | {mib(sampled.get('peak_tree_rss_bytes'))} | {disk} | {network} | "
            f"{gc or '–'} |")
        totals[record["kind"]] = totals.get(record["kind"], 0.0) + record["wall_s"]
        for problem in record.get("measurement_errors", []) + sampler_warnings(record.get("sampled")):
            warnings.append(f"{record['name']}: {problem}")
    lines += ["", "Measured wall by kind: " + ", ".join(f"{kind} {totals[kind]:,.0f}s" for kind in totals), ""]
    lines.append("Max RSS is the largest observed single-process peak (a lower bound for live descendants); "
                 "tree RSS sums sampled "
                 "resident pages (shared pages may count twice); network is host-wide.")
    if warnings:
        lines += ["", "**Measurement warnings (the build outcome is unaffected):**", ""]
        lines += [f"- {warning}" for warning in warnings]
    lines += ["", "<details><summary>raw records</summary>", "", "```json",
              json.dumps(records, indent=1, sort_keys=True), "```", "", "</details>", ""]
    return "\n".join(lines), warnings


def summary() -> int:
    try:
        path = records_path()
        records, unreadable = [], 0
        if path.exists():
            for line in path.read_text(encoding="utf-8").splitlines():
                try:
                    record = json.loads(line)
                    if record.get("format") != FORMAT:
                        raise ValueError()
                    records.append(record)
                except ValueError:
                    unreadable += 1
        open_spans = [span.stem.removeprefix("step-metrics-span-")
                      for span in sorted(path.parent.glob("step-metrics-span-*.json"))]
        text, warnings = render(records, unreadable, open_spans)
        target = os.environ.get("GITHUB_STEP_SUMMARY")
        if target:
            with open(target, "a", encoding="utf-8") as stream:
                stream.write(text)
        print(f"step metrics: {len(records)} record(s) summarised")
        for warning in warnings:
            print(f"::warning::step metrics: {warning}")
    except Exception as error:
        print(f"::warning::step metrics: summary failed ({type(error).__name__})")
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="action", required=True)
    p = sub.add_parser("run")
    p.add_argument("--name", required=True)
    p.add_argument("--kind", choices=KINDS, default="compute")
    p.add_argument("--jvm", action="store_true")
    p.add_argument("command", nargs=argparse.REMAINDER)
    for action in ("begin", "end"):
        p = sub.add_parser(action)
        p.add_argument("--name", required=True)
        p.add_argument("--kind", choices=KINDS, default="compute")
    sub.add_parser("summary")
    args = parser.parse_args(argv)
    if args.action == "summary":
        return summary()
    if args.action in ("begin", "end") and not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", args.name):
        parser.error("invalid --name")
    if args.action == "begin":
        return begin(args.name)
    if args.action == "end":
        return end(args.name, args.kind)
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command or not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", args.name):
        parser.error("run needs a valid --name and a command after --")
    return run(args.name, args.kind, args.jvm, command)


if __name__ == "__main__":
    raise SystemExit(main())
