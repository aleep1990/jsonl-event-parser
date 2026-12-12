"""Streaming JSONL event parser and aggregator (stdlib only)."""

from .core import Aggregator, aggregate_file, aggregate_lines, parse_event_fast, parse_event_json

__all__ = [
    "Aggregator",
    "aggregate_file",
    "aggregate_lines",
    "parse_event_fast",
    "parse_event_json",
]

__version__ = "1.0.0"
