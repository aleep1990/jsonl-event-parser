# JSONL Event Parser

Stream a large JSON Lines event log and compute aggregate statistics —
per-type counts, per-user totals, top-K users, value sums/means, and a
time-bucket histogram — using nothing but the Python standard library.

The file is never loaded into memory. Lines are consumed one at a time
and only the aggregate state is kept, so memory grows with the number
of distinct types, users and time buckets, not with the number of
lines. A multi-gigabyte log aggregates in the same footprint as a
small one with the same cardinality.

## Input format

One JSON object per line:

```json
{"ts": 1735689600, "type": "click", "user_id": "u123", "value": 4.5}
```

- `ts` — epoch seconds (int or float), required
- `type` — event type string, required
- `user_id` — string or integer, required
- `value` — optional number; events without it still count everywhere
  except the value statistics

Extra fields are ignored. Blank lines are skipped and counted.
Malformed lines (bad JSON, missing/wrong-typed required fields) are
skipped and counted — one bad line never aborts the run.

## Usage

```bash
# Aggregate a file, top 10 users, hourly buckets (defaults)
python3 -m jsonl_event_parser events.jsonl

# Top 25 users, daily buckets, timing stats on stderr
python3 -m jsonl_event_parser events.jsonl --top 25 --bucket 86400 --stats

# From stdin
zcat events.jsonl.gz | python3 -m jsonl_event_parser -
```

Output is a JSON summary on stdout: line/blank/malformed/event counts,
distinct type and user counts, per-type counts, value sum/count/mean,
min/max timestamps, the bucket histogram, and top users by both event
count and total value.

As a library:

```python
from jsonl_event_parser import aggregate_file, aggregate_lines

agg = aggregate_file("events.jsonl", bucket_seconds=3600)
print(agg.type_counts)
print(agg.top_users(10, by="value"))
print(agg.summary())
```

## Two parsing strategies

- **`json`** — `json.loads` per line. Fully general: any field order,
  nested extra fields, escaped strings, unicode.
- **`fast`** — a hand-rolled extractor for the known flat schema.
  Lines in the canonical field order (`ts`, `type`, `user_id`,
  `value`) match a single compiled regex; other flat lines are read
  by locating the known keys with `str.find` and slicing the raw
  values out, so no dict is built per line. Anything it cannot read
  safely (nested objects, backslash escapes, missing fields) is
  refused and falls back to `json.loads` for that line.

Both strategies produce **identical aggregates** on every input —
the test suite cross-checks them against a naive reference
implementation, including messy inputs with blank/malformed lines,
unicode, escapes, nested extra fields and integer user ids. The
default `auto` strategy is the fast extractor with the json fallback.

## Benchmark

Synthetic log from `generate_data.py`: 1,000,000 lines, 62.7 MiB
(66 bytes/line), 50,000 distinct users, 10 event types, one week of
timestamps. Best of 3 runs, end-to-end (read + parse + aggregate),
Python 3.12 on a small shared VM (~1.5 vCPU) — absolute numbers will
be higher on a typical desktop; the ratio is the interesting part.

| strategy | time | lines/s | MiB/s |
|----------|-----:|--------:|------:|
| `json`   | 5.81 s | 172,176 | 10.8 |
| `fast`   | 4.68 s | 213,878 | 13.4 |

The fast extractor is **1.24×** end-to-end. Parse-only, the gap is
wider (the regex matches a canonical line several times faster than
`json.loads` builds a dict), but aggregation — counter increments,
bucket math, per-user bookkeeping — is shared by both strategies and
dominates the total, which caps the end-to-end win. That is the
honest shape of this workload: once parsing is "fast enough", the
bookkeeping is the bottleneck.

Reproduce:

```bash
python3 generate_data.py --lines 1000000 --out events.jsonl
python3 benchmark.py --file events.jsonl --repeats 3
# or let the benchmark generate its own temp file:
python3 benchmark.py --lines 1000000
```

## Tests

```bash
python3 -m unittest -v
```

13 tests: both strategies vs a naive reference on sample, generated
and randomized messy inputs; blank/malformed counting; unicode and
escaped strings; nested extra fields ignored (a nested `"type"` must
not shadow the real one); value formats (negative, exponent, absent);
integer user ids; top-K and bucket correctness; empty input.

## Design notes

- **Streaming by construction.** `aggregate_lines` takes any iterable
  of lines; `aggregate_file` feeds it a file object. There is no code
  path that materializes the input.
- **Fallback, not failure.** The fast extractor is an optimization,
  never a correctness risk: any line it is unsure about goes through
  `json.loads`, which either parses it or confirms it is malformed.
- **Stdlib only.** No third-party dependencies; runs anywhere
  Python 3.9+ does.

## License

MIT — see [LICENSE](LICENSE).
