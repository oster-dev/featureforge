"""A record is decided by the rule of its policy: by direction or by the events seen."""

import json
from pathlib import Path

import pytest

from featureforge.spec.loader import load_spec
from featureforge.streaming.contracts.count_vector import UpdateConflictError
from featureforge.streaming.contracts.feature_record import (
    decide_record_update,
    parse_feature_record,
)

HEAD = """\
name: play_seconds_decision_test
version: 1
owner: test
description: Decision test.
entity: user_id
source: interaction-events.validated.v1
aggregations:
"""
TAIL = """\
window: {size: 1h, slide: 1m, boundary: right_closed}
lateness: {watermark_delay: 10m, allowed: 30m}
dedupe: {key: event_id, ttl: 24h}
online: {store: redis, ttl: 2h, update_policy: %s}
offline: {store: iceberg, table: features.play_seconds_decision_test}
freshness_slo: 15m
"""
REPLACE = """\
  - {name: play_count, op: count, filter: "event_type == 'play'"}
  - {name: last_play_seconds, op: last_k, column: play_seconds, k: 2, filter: "event_type == 'play'"}
"""
MONOTONE = """\
  - {name: play_count, op: count, filter: "event_type == 'play'"}
  - {name: play_seconds_sum, op: sum, column: play_seconds, filter: "event_type == 'play'"}
"""


def load(tmp_path: Path, aggregations: str, policy: str):
    path = tmp_path / "spec.yaml"
    path.write_text(HEAD + aggregations + TAIL % policy, encoding="utf-8")
    return load_spec(path)


def parse(spec, **fields: object):
    record: dict[str, object] = {
        "feature_schema_version": "v1",
        "feature_name": "play_seconds_decision_test",
        "user_id": "user000001",
        "observation_time": "2026-01-01T11:00:00Z",
        "window_start_exclusive": "2026-01-01T10:00:00Z",
    }
    record.update(fields)
    return parse_feature_record(json.dumps(record), spec)


@pytest.fixture
def replace(tmp_path: Path):
    return load(tmp_path, REPLACE, "window_replace")


@pytest.fixture
def monotone(tmp_path: Path):
    return load(tmp_path, MONOTONE, "componentwise_monotonic")


def replaced(spec, *, seen: int, recent: list[int], plays: int = 3):
    return parse(spec, play_count=plays, last_play_seconds=recent, events_seen=seen)


def test_a_first_record_is_written_under_both_policies(replace, monotone):
    assert decide_record_update(None, replaced(replace, seen=3, recent=[1, 2])) == "written"
    assert (
        decide_record_update(None, parse(monotone, play_count=1, play_seconds_sum=5)) == "written"
    )


def test_a_window_replace_record_with_more_events_seen_is_written_with_the_same_count(replace):
    stored = replaced(replace, seen=3, recent=[10, 20])
    incoming = replaced(replace, seen=4, recent=[20, 30])

    assert stored.counts == incoming.counts  # a count vector would call this unchanged
    assert stored.sequences != incoming.sequences
    assert decide_record_update(stored, incoming) == "written"


def test_a_window_replace_record_with_fewer_events_seen_is_stale(replace):
    stored = replaced(replace, seen=4, recent=[20, 30])
    incoming = replaced(replace, seen=3, recent=[10, 20])

    assert decide_record_update(stored, incoming) == "stale"


def test_a_window_replace_record_is_unchanged_when_nothing_differs(replace):
    record = replaced(replace, seen=3, recent=[10, 20])

    assert decide_record_update(record, replaced(replace, seen=3, recent=[10, 20])) == "unchanged"


def test_the_same_events_seen_with_another_list_is_a_conflict(replace):
    with pytest.raises(UpdateConflictError, match="events_seen=3"):
        decide_record_update(
            replaced(replace, seen=3, recent=[10, 20]),
            replaced(replace, seen=3, recent=[10, 30]),
        )


def test_a_count_vector_record_still_follows_the_direction_of_its_components(monotone):
    stored = parse(monotone, play_count=2, play_seconds_sum=100)

    assert (
        decide_record_update(stored, parse(monotone, play_count=3, play_seconds_sum=150))
        == "written"
    )
    assert (
        decide_record_update(stored, parse(monotone, play_count=1, play_seconds_sum=50)) == "stale"
    )
    with pytest.raises(UpdateConflictError):
        decide_record_update(stored, parse(monotone, play_count=3, play_seconds_sum=90))
