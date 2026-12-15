"""Feature records of a window_replace spec: a last_k list and the events seen (ADR-017)."""

import json
from pathlib import Path

import pytest

from featureforge.spec.loader import load_spec
from featureforge.streaming.contracts.feature_record import RecordDecoder, parse_feature_record
from featureforge.streaming.contracts.window_replace import WindowState

HEAD = """\
name: play_seconds_replace_record_test
version: 1
owner: test
description: Record parser test.
entity: user_id
source: interaction-events.validated.v1
aggregations:
"""
TAIL = """\
window: {size: 1h, slide: 1m, boundary: right_closed}
lateness: {watermark_delay: 10m, allowed: 30m}
dedupe: {key: event_id, ttl: 24h}
online: {store: redis, ttl: 2h, update_policy: %s}
offline: {store: iceberg, table: features.play_seconds_replace_record_test}
freshness_slo: 15m
"""
LAST_K = """\
  - {name: play_count, op: count, filter: "event_type == 'play'"}
  - {name: last_play_seconds, op: last_k, column: play_seconds, k: 2, filter: "event_type == 'play'"}
"""
SUM = """\
  - {name: play_seconds_sum, op: sum, column: play_seconds, filter: "event_type == 'play'"}
"""


def load(tmp_path: Path, aggregations: str, policy: str = "window_replace", derived: str = ""):
    path = tmp_path / "spec.yaml"
    path.write_text(HEAD + aggregations + derived + TAIL % policy, encoding="utf-8")
    return load_spec(path)


@pytest.fixture
def spec(tmp_path: Path):
    return load(tmp_path, LAST_K)


def payload(**overrides: object) -> str:
    record: dict[str, object] = {
        "feature_schema_version": "v1",
        "feature_name": "play_seconds_replace_record_test",
        "user_id": "user000001",
        "observation_time": "2026-01-01T11:00:00Z",
        "window_start_exclusive": "2026-01-01T10:00:00Z",
        "play_count": 3,
        "last_play_seconds": [60, 90],
        "events_seen": 4,
    }
    record.update(overrides)
    return json.dumps(record)


def test_a_record_holds_scalar_components_a_list_and_the_events_seen(spec):
    record = parse_feature_record(payload(), spec)

    assert dict(record.counts) == {"play_count": 3}
    assert dict(record.sequences) == {"last_play_seconds": (60, 90)}
    assert record.events_seen == 4


def test_the_window_state_joins_the_components_and_orders_by_the_events_seen(spec):
    state = parse_feature_record(payload(), spec).window_state()

    assert isinstance(state, WindowState)
    assert state.events_seen == 4
    assert dict(state.values) == {"play_count": 3, "last_play_seconds": (60, 90)}


def test_a_record_survives_a_round_trip_through_json(spec):
    record = parse_feature_record(payload(), spec)

    assert parse_feature_record(record.to_json(), spec) == record
    assert json.loads(record.to_json())["last_play_seconds"] == [60, 90]


def test_a_window_with_only_filtered_events_has_an_empty_list(spec):
    record = parse_feature_record(payload(play_count=0, last_play_seconds=[], events_seen=1), spec)

    assert record.sequences["last_play_seconds"] == ()


def test_the_events_seen_are_required(spec):
    record = json.loads(payload())
    del record["events_seen"]

    with pytest.raises(ValueError, match=r"missing \['events_seen'\]"):
        parse_feature_record(json.dumps(record), spec)


@pytest.mark.parametrize("seen", [0, -1, True, "4", None, 1.5])
def test_the_events_seen_must_be_a_positive_integer(spec, seen):
    with pytest.raises(ValueError, match="events_seen must be an integer of at least 1"):
        parse_feature_record(payload(events_seen=seen), spec)


@pytest.mark.parametrize(
    "value",
    [[1, 2, 3], ["a"], [True], [1.5], None, 5, "60"],
    ids=["too long", "string", "bool", "float", "null", "scalar", "text"],
)
def test_a_last_k_value_must_be_a_short_list_of_integers(spec, value):
    with pytest.raises(ValueError, match="last_play_seconds"):
        parse_feature_record(payload(last_play_seconds=value, events_seen=5), spec)


def test_a_list_cannot_be_longer_than_the_events_seen(spec):
    with pytest.raises(ValueError, match="more values than events_seen"):
        parse_feature_record(payload(last_play_seconds=[60, 90], events_seen=1, play_count=1), spec)


def test_a_count_cannot_exceed_the_events_seen(spec):
    with pytest.raises(ValueError, match="play_count cannot exceed events_seen"):
        parse_feature_record(payload(play_count=5, events_seen=4), spec)


def test_a_record_of_another_policy_has_no_events_seen(tmp_path):
    monotone = load(tmp_path, SUM, policy="componentwise_monotonic")
    record = json.loads(payload(play_seconds_sum=10))
    for name in ("play_count", "last_play_seconds"):
        del record[name]

    with pytest.raises(ValueError, match=r"unexpected \['events_seen'\]"):
        parse_feature_record(json.dumps(record), monotone)


def test_a_sum_may_be_negative_only_under_window_replace(tmp_path):
    replace = load(tmp_path, SUM)
    record = json.loads(payload(play_seconds_sum=-5, events_seen=1))
    for name in ("play_count", "last_play_seconds"):
        del record[name]

    assert parse_feature_record(json.dumps(record), replace).counts["play_seconds_sum"] == -5

    monotone = load(tmp_path, SUM, policy="componentwise_monotonic")
    del record["events_seen"]
    with pytest.raises(ValueError, match="play_seconds_sum must be a non-negative integer"):
        parse_feature_record(json.dumps(record), monotone)


def test_a_derived_value_over_a_last_k_is_rejected(tmp_path):
    spec = load(tmp_path, LAST_K, derived='derived:\n  double: "last_play_seconds * 2"\n')

    with pytest.raises(ValueError, match="cannot use a last_k aggregation"):
        RecordDecoder(spec)


def test_a_window_replace_record_has_no_count_vector(spec):
    record = parse_feature_record(payload(), spec)

    with pytest.raises(ValueError, match="no count vector"):
        record.vector()
