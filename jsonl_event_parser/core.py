"""Core streaming aggregation for JSON Lines event logs.

Each line is one JSON object with the fields:

    {"ts": 1735689600, "type": "click", "user_id": "u123", "value": 4.5}

``ts`` is epoch seconds (int or float), ``type`` and ``user_id`` are
strings (``user_id`` may also be an integer), and ``value`` is an
optional number. Extra fields are ignored.

Two parsing strategies are provided:

``json``
    ``json.loads`` per line. Fully general: any field order, nested
    extra fields, escaped strings, unicode -- all handled by the
    stdlib C scanner.

``fast``
    A hand-rolled field extractor for the known flat schema. Lines
    in the canonical field order (ts, type, user_id, value) match a
    single compiled regex; other flat lines are read by locating the
    four known keys with ``str.find`` and slicing the raw values
    out, avoiding construction of a dict for every line. It refuses
    (returns ``None``) anything it cannot read safely -- nested
    objects, backslash escapes, missing fields -- and the caller
    falls back to ``json`` for those lines, so results are identical
    either way.

Aggregation is streaming: lines are consumed one at a time and only
the aggregate state is kept (per-type counts, per-user totals,
time-bucket histogram). Memory grows with the number of distinct
types/users/buckets, never with the number of lines.
"""

from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from typing import Iterable, Iterator, Optional, Tuple

# (ts, type, user_id, value-or-None)
Event = Tuple[float, str, str, Optional[float]]

_MISSING = object()

_NUM = r"-?[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?"
# Fast path for the canonical field order (ts, type, user_id, value).
# Anything else falls through to the order-independent extractor and
# then to json.loads, so this pattern only ever speeds up lines it
# matches exactly.
_ORDERED_RE = re.compile(
    r'^\s*\{\s*"ts"\s*:\s*(' + _NUM + r')\s*,\s*"type"\s*:\s*"([^"\\]*)"'
    r'\s*,\s*"user_id"\s*:\s*(?:"([^"\\]*)"|(-?[0-9]+))'
    r'(?:\s*,\s*"value"\s*:\s*(' + _NUM + r"))?\s*\}\s*$"
)


def parse_event_json(line: str) -> Optional[Event]:
    """Parse one line with json.loads. Return None if malformed."""
    try:
        obj = json.loads(line)
    except (ValueError, RecursionError):
        return None
    if not isinstance(obj, dict):
        return None
    ts = obj.get("ts", _MISSING)
    typ = obj.get("type", _MISSING)
    uid = obj.get("user_id", _MISSING)
    if ts is _MISSING or typ is _MISSING or uid is _MISSING:
        return None
    if isinstance(ts, bool) or not isinstance(ts, (int, float)):
        return None
    if not isinstance(typ, str):
        return None
    if isinstance(uid, bool) or not isinstance(uid, (str, int)):
        return None
    value = obj.get("value")
    if value is not None:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return None
        value = float(value)
    return (float(ts), typ, str(uid), value)


def _extract_number(line: str, key: str) -> Optional[Tuple[float, bool]]:
    """Find ``"key": <number>``; return (value, found)."""
    marker = '"' + key + '"'
    i = line.find(marker)
    if i < 0:
        return None
    j = line.find(":", i + len(marker))
    if j < 0:
        return None
    j += 1
    n = len(line)
    while j < n and line[j] in " \t":
        j += 1
    start = j
    while j < n and line[j] in "-+0123456789.eE":
        j += 1
    if j == start:
        return None
    try:
        return (float(line[start:j]), True)
    except ValueError:
        return None


def _extract_string(line: str, key: str) -> Optional[str]:
    """Find ``"key": "<string>"`` (no escapes; caller checked)."""
    marker = '"' + key + '"'
    i = line.find(marker)
    if i < 0:
        return None
    j = line.find(":", i + len(marker))
    if j < 0:
        return None
    j += 1
    n = len(line)
    while j < n and line[j] in " \t":
        j += 1
    if j >= n or line[j] != '"':
        return None  # value is not a string (e.g. integer user_id)
    k = line.find('"', j + 1)
    if k < 0:
        return None
    return line[j + 1:k]


def parse_event_fast(line: str) -> Optional[Event]:
    """Extract the known fields without building a dict.

    Returns None for anything outside the flat, escape-free schema;
    the caller then falls back to :func:`parse_event_json`, which
    either parses it properly or confirms it is malformed.
    """
    m = _ORDERED_RE.match(line)
    if m is not None:
        ts, typ, uid_str, uid_int, value = m.groups()
        return (float(ts), typ, uid_str if uid_str is not None else uid_int,
                float(value) if value is not None else None)
    # Nested objects/arrays or escapes could make naive key search
    # pick up the wrong occurrence -- refuse and let json handle it.
    if line.count("{") != 1 or "[" in line or "\\" in line:
        return None
    ts = _extract_number(line, "ts")
    if ts is None:
        return None
    typ = _extract_string(line, "type")
    if typ is None:
        return None
    uid = _extract_string(line, "user_id")
    if uid is None:
        # user_id may be a bare integer.
        uid_num = _extract_number(line, "user_id")
        if uid_num is None:
            return None
        uid = str(int(uid_num[0])) if uid_num[0] == int(uid_num[0]) else None
        if uid is None:
            return None
    value = None
    if '"value"' in line:
        got = _extract_number(line, "value")
        if got is None:
            return None  # present but not a plain number: defer to json
        value = got[0]
    return (ts[0], typ, uid, value)


class Aggregator:
    """Streaming aggregate state over an event stream."""

    def __init__(self, bucket_seconds: int = 3600) -> None:
        if bucket_seconds <= 0:
            raise ValueError("bucket_seconds must be positive")
        self.bucket_seconds = bucket_seconds
        self.lines = 0
        self.blank = 0
        self.malformed = 0
        self.events = 0
        self.type_counts: Counter = Counter()
        self.user_counts: Counter = Counter()
        self.user_value: defaultdict = defaultdict(float)
        self.buckets: Counter = Counter()
        self.value_sum = 0.0
        self.value_count = 0
        self.min_ts: Optional[float] = None
        self.max_ts: Optional[float] = None

    def add(self, event: Event) -> None:
        ts, typ, uid, value = event
        self.events += 1
        self.type_counts[typ] += 1
        self.user_counts[uid] += 1
        bucket = int(ts // self.bucket_seconds) * self.bucket_seconds
        self.buckets[bucket] += 1
        if value is not None:
            self.value_sum += value
            self.value_count += 1
            self.user_value[uid] += value
        if self.min_ts is None or ts < self.min_ts:
            self.min_ts = ts
        if self.max_ts is None or ts > self.max_ts:
            self.max_ts = ts

    def top_users(self, k: int = 10, by: str = "count"):
        """Top-K users by event count (default) or by total value."""
        if by == "value":
            return sorted(self.user_value.items(), key=lambda kv: (-kv[1], kv[0]))[:k]
        return sorted(self.user_counts.items(), key=lambda kv: (-kv[1], kv[0]))[:k]

    def summary(self, top: int = 10) -> dict:
        return {
            "lines": self.lines,
            "blank": self.blank,
            "malformed": self.malformed,
            "events": self.events,
            "distinct_types": len(self.type_counts),
            "distinct_users": len(self.user_counts),
            "type_counts": dict(self.type_counts.most_common()),
            "value_sum": self.value_sum,
            "value_count": self.value_count,
            "value_mean": (self.value_sum / self.value_count) if self.value_count else None,
            "min_ts": self.min_ts,
            "max_ts": self.max_ts,
            "bucket_seconds": self.bucket_seconds,
            "buckets": {str(b): self.buckets[b] for b in sorted(self.buckets)},
            "top_users_by_count": self.top_users(top, "count"),
            "top_users_by_value": self.top_users(top, "value"),
        }


def _iter_events(lines: Iterable[str], strategy: str) -> Iterator[Tuple[str, Optional[Event]]]:
    """Yield (kind, event) where kind is 'blank', 'malformed' or 'event'."""
    for line in lines:
        if not line.strip():
            yield ("blank", None)
            continue
        event = None
        if strategy in ("fast", "auto"):
            event = parse_event_fast(line)
        if event is None and strategy in ("json", "auto", "fast"):
            # 'fast' still falls back to json for lines it refuses, so
            # both strategies produce identical aggregates; they only
            # differ in how the common flat line is read.
            event = parse_event_json(line)
        if event is None:
            yield ("malformed", None)
        else:
            yield ("event", event)


def aggregate_lines(lines: Iterable[str], strategy: str = "auto",
                    bucket_seconds: int = 3600) -> Aggregator:
    """Aggregate an iterable of JSONL lines (streaming)."""
    if strategy not in ("json", "fast", "auto"):
        raise ValueError(f"unknown strategy: {strategy!r}")
    agg = Aggregator(bucket_seconds=bucket_seconds)
    for kind, event in _iter_events(lines, strategy):
        agg.lines += 1
        if kind == "blank":
            agg.blank += 1
        elif kind == "malformed":
            agg.malformed += 1
        else:
            agg.add(event)  # type: ignore[arg-type]
    return agg


def aggregate_file(path: str, strategy: str = "auto",
                   bucket_seconds: int = 3600) -> Aggregator:
    """Aggregate a JSONL file, streaming line by line.

    ``path`` may be ``"-"`` to read from stdin.
    """
    if path == "-":
        import sys
        return aggregate_lines(sys.stdin, strategy=strategy,
                               bucket_seconds=bucket_seconds)
    with open(path, "r", encoding="utf-8", errors="replace") as fh:
        return aggregate_lines(fh, strategy=strategy,
                               bucket_seconds=bucket_seconds)
