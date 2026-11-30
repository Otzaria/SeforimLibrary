"""Durable, content-verified checkpoints and command resource accounting.

Receipts are an optimization, never an integrity oracle: reuse rehashes both
the declared inputs and outputs. Callers hold the pipeline's filesystem lock.
No production format or embedding identity is changed by this module.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import subprocess
import sys
import tempfile
import time

FORMAT = "otzaria-vector-stage-v1"


def atomic_json(path: Path, value) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=path.name + ".partial-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(value, stream, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        parent = os.open(path.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(parent)
        finally:
            os.close(parent)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def fingerprint(path: Path):
    if path.is_symlink():
        raise ValueError(f"checkpoint paths must not be symbolic links: {path}")
    if path.is_file():
        before = path.stat()
        digest = sha256(path)
        after = path.stat()
        if (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns) != (
            after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns
        ):
            raise ValueError(f"file changed while hashing: {path}")
        return {"kind": "file", "size": after.st_size, "sha256": digest}
    if path.is_dir():
        return {"kind": "directory", "files": {
            item.relative_to(path).as_posix(): fingerprint(item)
            for item in sorted(path.rglob("*")) if not item.is_dir() or item.is_symlink()
        }}
    raise ValueError(f"checkpoint input/output does not exist: {path}")


def inventory(paths):
    return {str(Path(path).absolute()): fingerprint(Path(path)) for path in sorted(set(paths))}


def receipt_path(journal: Path, name: str) -> Path:
    # A caller-controlled logical name can never escape the journal directory.
    key = hashlib.sha256(name.encode("utf-8")).hexdigest()
    return journal / (key + ".json")


def seal(journal: Path, name: str, context: Path, inputs, outputs):
    if not outputs:
        raise ValueError("a checkpoint must certify at least one output")
    receipt = {"format": FORMAT, "name": name, "context": sha256(context),
               "inputs": inventory(inputs), "outputs": inventory(outputs)}
    atomic_json(receipt_path(journal, name), receipt)
    return receipt


def valid(journal: Path, name: str, context: Path, inputs=None) -> bool:
    path = receipt_path(journal, name)
    if not path.exists() or path.is_symlink():
        return False
    try:
        receipt = json.loads(path.read_text(encoding="utf-8"))
        if (not isinstance(receipt, dict)
                or not isinstance(receipt.get("inputs"), dict)
                or not isinstance(receipt.get("outputs"), dict) or not receipt["outputs"]
                or receipt.get("format") != FORMAT or receipt.get("name") != name
                or receipt.get("context") != sha256(context)):
            return False
        if inputs is not None and sorted(receipt["inputs"]) != sorted(
                str(Path(p).absolute()) for p in set(inputs)):
            return False
        return (inventory(receipt["inputs"]) == receipt["inputs"]
                and inventory(receipt["outputs"]) == receipt["outputs"])
    except (OSError, ValueError, KeyError, TypeError):
        return False


def warehouse_extends(baseline: Path, current: Path) -> bool:
    """A fully verified current warehouse must still contain the plan's prefix.

    The driver has already run warehouse-verify. Comparing committed batch
    digests permits append-only growth without invalidating every saved plan.
    """
    try:
        old = json.loads(baseline.read_text())
        if old == {"empty": True}:
            return True
        new = json.loads(current.read_text())
        return (old["format"] == new["format"] == "otzaria-vector-warehouse"
                and old["version"] == new["version"] == 1
                and old["identity"] == new["identity"]
                and old["records"] <= new["records"]
                and old["batches"] == new["batches"][:len(old["batches"])])
    except (OSError, ValueError, KeyError, TypeError):
        return False


def append_event(path: Path, event):
    import fcntl
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX)
        stream.write(json.dumps(event, sort_keys=True, ensure_ascii=False) + "\n")
        stream.flush()
        fcntl.flock(stream, fcntl.LOCK_UN)


def measured(command, report: Path, name: str) -> int:
    before = resource.getrusage(resource.RUSAGE_CHILDREN)
    started = time.monotonic()
    child, sampler, sampled = None, None, None
    handlers, pending_signals = {}, []
    def forward(signum, _frame):
        if child is None:
            pending_signals.append(signum)
            return
        try:
            os.killpg(child.pid, signum)
        except ProcessLookupError:
            pass
    for signum in (signal.SIGTERM, signal.SIGINT):
        handlers[signum] = signal.signal(signum, forward)
    try:
        try:
            from resource_sampler import ResourceSampler
            sampler = ResourceSampler.from_environment().start()
        except Exception:
            sampled = {"format": "otzaria-sampled-resources-v1", "monitor_errors": 1}
        # Do not persist argv: it may contain an access token or private path.
        child = subprocess.Popen(command, start_new_session=True)
        if sampler is not None:
            try:
                sampler.attach(child.pid)
            except Exception:
                pass  # optional diagnostics must not change command execution
        for signum in pending_signals:
            forward(signum, None)
        code = child.wait()
    finally:
        if sampler is not None:
            try:
                sampled = sampler.stop()
            except Exception:
                sampled = {"format": "otzaria-sampled-resources-v1", "monitor_errors": 1}
        for signum, previous in handlers.items():
            signal.signal(signum, previous)
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    event = {
        "format": "otzaria-vector-metrics-v1", "phase": name, "kind": "command",
        "wall_s": time.monotonic() - started, "exit_code": code,
        "cpu_user_s": after.ru_utime - before.ru_utime,
        "cpu_system_s": after.ru_stime - before.ru_stime,
        "max_rss_kib": after.ru_maxrss,
        "block_inputs": after.ru_inblock - before.ru_inblock,
        "block_outputs": after.ru_oublock - before.ru_oublock,
        "voluntary_switches": after.ru_nvcsw - before.ru_nvcsw,
        "involuntary_switches": after.ru_nivcsw - before.ru_nivcsw,
        "at_unix_s": time.time(),
        "sampled_resources": sampled,
    }
    try:
        append_event(report, event)
    except Exception:
        # A full diagnostics filesystem cannot turn a successful command into
        # a failure, nor replace its original failure/status with a log error.
        print("::warning::resource diagnostics could not be written", file=sys.stderr)
    return code if code >= 0 else 128 - code


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    for action in ("check", "seal"):
        p = sub.add_parser(action)
        p.add_argument("--journal", type=Path, required=True)
        p.add_argument("--name", required=True)
        p.add_argument("--context", type=Path, required=True)
        p.add_argument("--input", action="append", default=None)
        p.add_argument("--output", action="append", default=[])
    p = sub.add_parser("measure")
    p.add_argument("--report", type=Path, required=True)
    p.add_argument("--name", required=True)
    p.add_argument("command", nargs=argparse.REMAINDER)
    p = sub.add_parser("event")
    p.add_argument("--report", type=Path, required=True)
    p.add_argument("--name", required=True)
    p.add_argument("--kind", required=True)
    p.add_argument("--status", type=int)
    p = sub.add_parser("context")
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--value", action="append", default=[])
    p.add_argument("--file", action="append", default=[])
    p = sub.add_parser("warehouse-extends")
    p.add_argument("--baseline", type=Path, required=True)
    p.add_argument("--current", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.action == "warehouse-extends":
        return 0 if warehouse_extends(args.baseline, args.current) else 3
    if args.action == "check":
        return 0 if valid(args.journal, args.name, args.context, args.input) else 3
    if args.action == "seal":
        seal(args.journal, args.name, args.context, args.input or [], args.output)
    elif args.action == "measure":
        command = args.command[1:] if args.command[:1] == ["--"] else args.command
        if not command:
            parser.error("measure requires a command after --")
        return measured(command, args.report, args.name)
    elif args.action == "event":
        append_event(args.report, {"format": "otzaria-vector-metrics-v1", "phase": args.name,
                                  "kind": args.kind, "status": args.status,
                                  "at_unix_s": time.time()})
    elif args.action == "context":
        values = {}
        for value in args.value:
            key, sep, data = value.partition("=")
            if not sep or key in values:
                parser.error("context values must be unique key=value pairs")
            values[key] = data
        atomic_json(args.out, {"format": "otzaria-vector-context-v1", "values": values,
                              "files": inventory(args.file)})
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (ValueError, OSError) as error:
        print(f"checkpoint: {error}", file=sys.stderr)
        raise SystemExit(2)
