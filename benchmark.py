#!/usr/bin/env python3
"""Benchmark the two parsing strategies on a generated event log.

Usage:
    python3 benchmark.py                 # generates 1M lines in a temp file
    python3 benchmark.py --lines 2000000 --repeats 3
    python3 benchmark.py --file events.jsonl
"""

from __future__ import annotations

import argparse
import os
import tempfile
import time

from generate_data import generate
from jsonl_event_parser import aggregate_file


def bench(path: str, strategy: str, repeats: int) -> float:
    best = None
    for _ in range(repeats):
        start = time.perf_counter()
        agg = aggregate_file(path, strategy=strategy)
        elapsed = time.perf_counter() - start
        assert agg.malformed == 0, (strategy, agg.malformed)
        if best is None or elapsed < best:
            best = elapsed
    return best


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--lines", type=int, default=1_000_000)
    ap.add_argument("--users", type=int, default=50_000)
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--file", default=None, help="benchmark this file instead of generating one")
    args = ap.parse_args(argv)

    cleanup = None
    path = args.file
    if path is None:
        fd, path = tempfile.mkstemp(suffix=".jsonl")
        cleanup = path
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            generate(args.lines, args.users, seed=42, out=fh)

    try:
        size = os.path.getsize(path)
        with open(path, "rb") as fh:
            lines = sum(1 for _ in fh)
        print(f"file: {lines:,} lines, {size / 2**20:.1f} MiB "
              f"({size / max(lines, 1):.0f} bytes/line)")
        results = {}
        for strategy in ("json", "fast"):
            elapsed = bench(path, strategy, args.repeats)
            results[strategy] = elapsed
            print(f"{strategy:>5}: {elapsed:7.3f}s  "
                  f"{lines / elapsed:>10,.0f} lines/s  "
                  f"{size / 2**20 / elapsed:6.1f} MiB/s")
        ratio = results["json"] / results["fast"]
        faster = "fast" if ratio > 1 else "json"
        print(f"ratio: {faster} is {max(ratio, 1 / ratio):.2f}x the other strategy "
              f"(best of {args.repeats})")
    finally:
        if cleanup:
            os.unlink(cleanup)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
