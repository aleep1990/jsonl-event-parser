"""CLI: python3 -m jsonl_event_parser <file> [--top K] [--bucket SECONDS]"""

from __future__ import annotations

import argparse
import json
import sys
import time

from .core import aggregate_file


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(
        prog="jsonl_event_parser",
        description="Stream a JSONL event log and print aggregate statistics as JSON.",
    )
    ap.add_argument("file", help="JSONL file to read ('-' for stdin)")
    ap.add_argument("--top", type=int, default=10,
                    help="how many top users to report (default 10)")
    ap.add_argument("--bucket", type=int, default=3600,
                    help="time-bucket width in seconds (default 3600)")
    ap.add_argument("--strategy", choices=("auto", "json", "fast"), default="auto",
                    help="parsing strategy (default auto = fast extractor with json fallback)")
    ap.add_argument("--stats", action="store_true",
                    help="print lines/elapsed/rate to stderr")
    args = ap.parse_args(argv)

    start = time.perf_counter()
    try:
        agg = aggregate_file(args.file, strategy=args.strategy,
                             bucket_seconds=args.bucket)
    except OSError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    elapsed = time.perf_counter() - start

    print(json.dumps(agg.summary(top=args.top), indent=2, ensure_ascii=False))
    if args.stats:
        rate = agg.lines / elapsed if elapsed > 0 else 0.0
        print(f"lines={agg.lines} events={agg.events} malformed={agg.malformed} "
              f"blank={agg.blank} strategy={args.strategy} "
              f"elapsed={elapsed:.3f}s rate={rate:,.0f} lines/s", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
