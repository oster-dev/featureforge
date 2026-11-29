"""The record parser accepts the estimate of an approx_distinct as a plain integer (ADR-017)."""

import json
from pathlib import Path

import pytest

from featureforge.spec.loader import load_spec
from featureforge.streaming.contracts.feature_record import parse_feature_record

SPEC = load_spec(
    Path(__file__).resolve().parents[2] / "fixtures" / "specs" / "user_distinct_content_1h.yaml"
)


def record(**changes: object) -> str:
    data: dict[str, object] = {
        "feature_schema_version": "v1",
        "feature_name": SPEC.name,
        "user_id": "user000001",
        "observation_time": "2026-01-01T11:00:00Z",
        "window_start_exclusive": "2026-01-01T10:00:00Z",
        "play_count": 3,
        "distinct_content": 2,
        "events_seen": 4,
    }
    data.update(changes)
    return json.dumps(data)


def test_the_estimate_is_a_plain_integer_in_the_counts():
    parsed = parse_feature_record(record(), SPEC)

    assert parsed.counts == {"play_count": 3, "distinct_content": 2}
    assert parsed.sequences == {}
    assert parsed.window_state().values == {"play_count": 3, "distinct_content": 2}
    assert parsed.window_state().events_seen == 4


def test_the_estimate_may_exceed_the_events_seen_but_a_count_may_not():
    parsed = parse_feature_record(record(play_count=2, distinct_content=3, events_seen=2), SPEC)

    assert parsed.counts["distinct_content"] == 3
    with pytest.raises(ValueError, match="play_count cannot exceed events_seen"):
        parse_feature_record(record(play_count=3, events_seen=2), SPEC)


@pytest.mark.parametrize("value", [-1, True, 2.5, "2", None, [2]])
def test_the_estimate_must_be_a_non_negative_integer(value):
    with pytest.raises(ValueError, match="distinct_content must be a non-negative integer"):
        parse_feature_record(record(distinct_content=value), SPEC)


def test_an_empty_estimate_is_a_value_and_not_a_missing_value():
    parsed = parse_feature_record(record(play_count=0, distinct_content=0), SPEC)

    assert parsed.counts["distinct_content"] == 0


def test_the_record_round_trips_through_its_json():
    parsed = parse_feature_record(record(), SPEC)

    assert json.loads(parsed.to_json()) == json.loads(record())
    assert parse_feature_record(parsed.to_json(), SPEC) == parsed


def test_a_record_without_the_estimate_is_refused():
    data = json.loads(record())
    del data["distinct_content"]

    with pytest.raises(ValueError, match="missing"):
        parse_feature_record(json.dumps(data), SPEC)
