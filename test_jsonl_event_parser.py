#!/usr/bin/env python3
"""Tests: run with `python3 -m unittest -v` or `python3 test_jsonl_event_parser.py`."""

import io
import json
import random
import unittest
from collections import Counter, defaultdict

from generate_data import generate
from jsonl_event_parser import aggregate_lines, parse_event_fast, parse_event_json


def naive_reference(lines, bucket=3600):
    """Deliberately simple reference implementation for cross-checking."""
    type_counts = Counter()
    user_counts = Counter()
    user_value = defaultdict(float)
    buckets = Counter()
    malformed = blank = events = 0
    value_sum = 0.0
    value_count = 0
    for line in lines:
        if not line.strip():
            blank += 1
            continue
        try:
            obj = json.loads(line)
            ts = float(obj["ts"])
            typ = obj["type"]
            uid = str(obj["user_id"])
            assert isinstance(typ, str)
            value = obj.get("value")
            if value is not None:
                value = float(value)
        except Exception:
            malformed += 1
            continue
        events += 1
        type_counts[typ] += 1
        user_counts[uid] += 1
        buckets[int(ts // bucket) * bucket] += 1
        if value is not None:
            value_sum += value
            value_count += 1
            user_value[uid] += value
    return {
        "events": events, "malformed": malformed, "blank": blank,
        "type_counts": dict(type_counts), "user_counts": dict(user_counts),
        "user_value": dict(user_value), "buckets": dict(buckets),
        "value_sum": value_sum, "value_count": value_count,
    }


def assert_matches(testcase, agg, ref):
    testcase.assertEqual(agg.events, ref["events"])
    testcase.assertEqual(agg.malformed, ref["malformed"])
    testcase.assertEqual(agg.blank, ref["blank"])
    testcase.assertEqual(dict(agg.type_counts), ref["type_counts"])
    testcase.assertEqual(dict(agg.user_counts), ref["user_counts"])
    testcase.assertEqual(dict(agg.buckets), ref["buckets"])
    testcase.assertEqual(agg.value_count, ref["value_count"])
    testcase.assertAlmostEqual(agg.value_sum, ref["value_sum"], places=6)
    for uid, total in ref["user_value"].items():
        testcase.assertAlmostEqual(agg.user_value[uid], total, places=6)


SAMPLE = [
    '{"ts": 1735689600, "type": "click", "user_id": "u1", "value": 1.5}',
    '{"ts": 1735689700, "type": "view", "user_id": "u2"}',
    '{"type": "click", "user_id": "u1", "value": 2.5, "ts": 1735693300}',
    '{"ts": 1735693400, "type": "purchase", "user_id": 42, "value": 99}',
]


class TestStrategiesAgree(unittest.TestCase):
    def test_sample_all_strategies(self):
        ref = naive_reference(SAMPLE)
        for strategy in ("json", "fast", "auto"):
            with self.subTest(strategy=strategy):
                assert_matches(self, aggregate_lines(SAMPLE, strategy=strategy), ref)

    def test_generated_data_matches_reference(self):
        buf = io.StringIO()
        generate(5000, users=200, seed=7, out=buf)
        lines = buf.getvalue().splitlines()
        ref = naive_reference(lines, bucket=600)
        for strategy in ("json", "fast"):
            with self.subTest(strategy=strategy):
                agg = aggregate_lines(lines, strategy=strategy, bucket_seconds=600)
                assert_matches(self, agg, ref)

    def test_random_messy_input_matches_reference(self):
        rng = random.Random(123)
        lines = []
        for _ in range(2000):
            r = rng.random()
            if r < 0.7:
                lines.append(json.dumps({
                    "ts": 1735689600 + rng.randrange(86400),
                    "type": rng.choice(["a", "b", "c"]),
                    "user_id": f"u{rng.randrange(50)}",
                    "value": round(rng.uniform(-10, 10), 3),
                }))
            elif r < 0.8:
                lines.append("")
            elif r < 0.9:
                lines.append("{not json")
            else:
                lines.append(json.dumps({"ts": 1735689600, "type": "a"}))  # missing user_id
        ref = naive_reference(lines)
        for strategy in ("json", "fast", "auto"):
            with self.subTest(strategy=strategy):
                assert_matches(self, aggregate_lines(lines, strategy=strategy), ref)


class TestEdgeCases(unittest.TestCase):
    def test_empty_input(self):
        agg = aggregate_lines([])
        self.assertEqual((agg.lines, agg.events, agg.malformed), (0, 0, 0))
        self.assertIsNone(agg.summary()["value_mean"])

    def test_blank_and_malformed_counted(self):
        lines = ["", "   ", "not json", '{"ts": 1}', "[1,2,3]", "42",
                 '{"ts": "soon", "type": "a", "user_id": "u1"}',
                 '{"ts": 1735689600, "type": "a", "user_id": "u1", "value": "lots"}']
        agg = aggregate_lines(lines)
        self.assertEqual(agg.blank, 2)
        self.assertEqual(agg.malformed, 6)
        self.assertEqual(agg.events, 0)

    def test_unicode_and_escapes(self):
        lines = [
            '{"ts": 1735689600, "type": "کلیک", "user_id": "کاربر۱", "value": 3}',
            '{"ts": 1735689600, "type": "a\\"b", "user_id": "u\\\\1", "value": 1}',
            '{"ts": 1735689600, "type": "\\u00e9v\\u00e9nement", "user_id": "u2"}',
        ]
        ref = naive_reference(lines)
        for strategy in ("json", "fast", "auto"):
            with self.subTest(strategy=strategy):
                assert_matches(self, aggregate_lines(lines, strategy=strategy), ref)

    def test_nested_extra_fields_ignored(self):
        lines = [
            '{"ts": 1735689600, "type": "click", "user_id": "u1", "value": 5,'
            ' "meta": {"type": "WRONG", "user_id": "WRONG", "value": 999}}',
            '{"ts": 1735689600, "type": "view", "user_id": "u2", "tags": ["a", "b"]}',
        ]
        agg = aggregate_lines(lines, strategy="fast")
        self.assertEqual(dict(agg.type_counts), {"click": 1, "view": 1})
        self.assertEqual(dict(agg.user_counts), {"u1": 1, "u2": 1})
        self.assertEqual(agg.value_sum, 5.0)

    def test_value_formats(self):
        lines = [
            '{"ts": 1735689600.5, "type": "a", "user_id": "u1", "value": -2.5e2}',
            '{"ts": 1735689601, "type": "a", "user_id": "u1", "value": 0}',
            '{"ts": 1735689602, "type": "a", "user_id": "u1"}',
        ]
        for strategy in ("json", "fast"):
            agg = aggregate_lines(lines, strategy=strategy)
            self.assertEqual(agg.value_count, 2)
            self.assertEqual(agg.value_sum, -250.0)
            self.assertEqual(agg.summary()["value_mean"], -125.0)

    def test_integer_user_id(self):
        lines = ['{"ts": 1735689600, "type": "a", "user_id": 42, "value": 1}']
        for strategy in ("json", "fast"):
            agg = aggregate_lines(lines, strategy=strategy)
            self.assertEqual(dict(agg.user_counts), {"42": 1})

    def test_top_users_and_buckets(self):
        lines = []
        for i in range(5):
            lines.append(json.dumps({"ts": 1735689600 + i * 60, "type": "a",
                                     "user_id": "busy", "value": 1}))
        for i in range(2):
            lines.append(json.dumps({"ts": 1735689600 + 7200 + i, "type": "a",
                                     "user_id": "rich", "value": 100}))
        agg = aggregate_lines(lines, bucket_seconds=3600)
        self.assertEqual(agg.top_users(1, "count"), [("busy", 5)])
        self.assertEqual(agg.top_users(1, "value"), [("rich", 200.0)])
        self.assertEqual(agg.buckets[1735689600], 5)
        self.assertEqual(agg.buckets[1735689600 + 7200], 2)
        self.assertEqual(agg.min_ts, 1735689600)
        self.assertEqual(agg.max_ts, 1735689600 + 7201)

    def test_fast_parser_refuses_unsafe_lines(self):
        # Nested object, escape, and missing field must defer to json.
        self.assertIsNone(parse_event_fast(
            '{"ts": 1, "type": "a", "user_id": "u", "meta": {"x": 1}}'))
        self.assertIsNone(parse_event_fast(
            '{"ts": 1, "type": "a\\"b", "user_id": "u"}'))
        self.assertIsNone(parse_event_fast('{"ts": 1, "type": "a"}'))
        self.assertIsNotNone(parse_event_fast(
            '{"ts": 1, "type": "a", "user_id": "u", "value": 2}'))

    def test_json_parser_rejects_bools(self):
        self.assertIsNone(parse_event_json(
            '{"ts": true, "type": "a", "user_id": "u"}'))
        self.assertIsNone(parse_event_json(
            '{"ts": 1, "type": "a", "user_id": "u", "value": false}'))

    def test_unknown_strategy_rejected(self):
        with self.assertRaises(ValueError):
            aggregate_lines([], strategy="turbo")


if __name__ == "__main__":
    unittest.main(verbosity=2)
