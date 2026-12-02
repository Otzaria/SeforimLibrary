#!/usr/bin/env python3
"""Run every selected vector test and fail on empty discovery or any skip.

This must be a guarded file-backed entry point: ONNX worker tests use Python's
spawn start method, which imports the parent's main module in each child.
Executing the discovery loop from stdin either breaks that import or starts a
second recursive test run. Per-class timings make CI timeout decisions visible.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path
import sys
import time
import unittest


class TimedResult(unittest.TextTestResult):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.class_seconds = defaultdict(float)
        self.class_counts = Counter()
        self.case_started = 0.0

    def startTest(self, test):
        self.case_started = time.monotonic()
        super().startTest(test)

    def stopTest(self, test):
        name = f"{type(test).__module__}.{type(test).__name__}"
        self.class_seconds[name] += time.monotonic() - self.case_started
        self.class_counts[name] += 1
        super().stopTest(test)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", nargs="?", type=Path, default=Path(__file__).resolve().parent)
    parser.add_argument("--pattern", default="test_*.py")
    parser.add_argument("--verbosity", type=int, choices=(0, 1, 2), default=2)
    args = parser.parse_args(argv)
    started = time.monotonic()
    suite = unittest.TestLoader().discover(str(args.directory.resolve()), pattern=args.pattern)
    discovered = suite.countTestCases()
    print(f"DISCOVERED {discovered}", flush=True)
    result = unittest.TextTestRunner(verbosity=args.verbosity, resultclass=TimedResult).run(suite)
    summary = {
        "discovered": discovered,
        "tests": result.testsRun,
        "failures": len(result.failures),
        "errors": len(result.errors),
        "skipped": len(result.skipped),
        "unexpected_successes": len(result.unexpectedSuccesses),
        "elapsed_seconds": round(time.monotonic() - started, 3),
        "class_timings": {
            name: {"tests": result.class_counts[name], "elapsed_seconds": round(seconds, 3)}
            for name, seconds in sorted(result.class_seconds.items())
        },
    }
    print(f"tests: vector pipeline {result.testsRun} run, {len(result.skipped)} skipped", flush=True)
    print("FINAL_GATE " + json.dumps(summary, sort_keys=True), flush=True)
    return 0 if (discovered > 0 and result.testsRun == discovered and result.wasSuccessful()
                 and not result.skipped) else 1


if __name__ == "__main__":
    sys.exit(main())
