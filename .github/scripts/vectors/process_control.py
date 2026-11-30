"""Terminate one pipeline's descendants, including separately grouped commands."""
import argparse
import os
from pathlib import Path
import signal
import time


def processes():
    result = {}
    for path in Path("/proc").glob("[0-9]*/stat"):
        try:
            fields = path.read_text().rsplit(")", 1)[1].split()
            result[int(path.parent.name)] = (int(fields[1]), fields[19])
        except (OSError, ValueError, IndexError):
            continue
    return result


def descendants(root, table):
    selected = set()
    frontier = {root}
    while frontier:
        frontier = {pid for pid, (parent, _) in table.items() if parent in frontier} - selected
        selected.update(frontier)
    return selected


def terminate(root, grace=3):
    original = processes()
    selected = descendants(root, original) - {os.getpid()}
    for sig in (signal.SIGTERM, signal.SIGKILL):
        current = processes()
        for pid in selected:
            if pid in current and current[pid][1] == original[pid][1]:
                try:
                    os.kill(pid, sig)
                except ProcessLookupError:
                    pass
        if sig == signal.SIGTERM and selected:
            time.sleep(grace)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=int, required=True)
    parser.add_argument("--grace", type=float, default=3)
    args = parser.parse_args()
    if args.root <= 1 or not 0 <= args.grace <= 10:
        parser.error("invalid process root/grace")
    terminate(args.root, args.grace)
