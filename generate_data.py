#!/usr/bin/env python3
"""Generate a synthetic JSONL event log for testing/benchmarking.

Usage:
    python3 generate_data.py --lines 1000000 --out events.jsonl
"""

from __future__ import annotations

import argparse
import json
import random
import sys

TYPES = ["click", "view", "purchase", "signup", "login", "logout",
         "search", "share", "comment", "like"]
WEIGHTS = [30, 25, 5, 2, 8, 6, 10, 3, 6, 5]


def generate(lines: int, users: int, seed: int, out) -> None:
    rng = random.Random(seed)
    base_ts = 1735689600  # 2025-01-01T00:00:00Z
    span = 7 * 24 * 3600  # one week
    write = out.write
    for _ in range(lines):
        event = {
            "ts": base_ts + rng.randrange(span),
            "type": rng.choices(TYPES, WEIGHTS)[0],
            "user_id": f"u{rng.randrange(users)}",
            "value": round(rng.uniform(0, 100), 2),
        }
        write(json.dumps(event, separators=(",", ":")))
        write("\n")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--lines", type=int, default=1_000_000)
    ap.add_argument("--users", type=int, default=50_000)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--out", default="-", help="output file ('-' for stdout)")
    args = ap.parse_args(argv)

    if args.out == "-":
        generate(args.lines, args.users, args.seed, sys.stdout)
    else:
        with open(args.out, "w", encoding="utf-8") as fh:
            generate(args.lines, args.users, args.seed, fh)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
