"""The Flink plan computes approx_distinct with the sketch of ADR-017."""

import json
from pathlib import Path

import pytest

from featureforge.spec import kmv
from featureforge.spec.flink_plan import (
    accumulate,
    aggregate_values,
    build_flink_plan,
    feature_record,
    merge,
)
from featureforge.spec.loader import load_spec
from featureforge.spec.model import EVENTS_SEEN, Aggregation, Op

SPEC_PATH = (
    Path(__file__).resolve().parents[2] / "fixtures" / "specs" / "user_distinct_content_1h.yaml"
)
SPEC = load_spec(SPEC_PATH)
PLAN = build_flink_plan(SPEC)


def event(number, content, event_type="play", play_seconds=10):
    return {
        "event_id": f"00000000-0000-4000-8000-{number:012d}",
        "event_time": "2026-01-01T10:00:00Z",
        "user_id": "user000001",
        "content_id": f"content{content:06d}",
        "event_type": event_type,
        "play_seconds": play_seconds,
    }


def fold(events, plan=PLAN, start=None):
    state = plan.zero if start is None else start
    for item in events:
        state = accumulate(plan, item, state)
    return state


MANY = [event(number, number) for number in range(5000)]


def test_the_sketch_has_a_slot_of_its_own_and_makes_the_state_buffered():
    assert PLAN.zero == (0, (), 0)
    assert PLAN.slots == 3
    assert PLAN.buffered is True
    assert [(a.name, a.slot) for a in PLAN.aggregations] == [
        ("play_count", 0),
        ("distinct_content", 1),
    ]


def test_a_repeated_value_counts_once_and_a_skip_counts_not_at_all():
    state = fold([event(1, 1), event(2, 2), event(3, 1), event(4, 3, "skip")])

    assert state[0] == 3
    assert state[1] == kmv.sketch_of(["content000001", "content000002"])
    assert state[2] == 4
    assert aggregate_values(PLAN, state) == {"play_count": 3, "distinct_content": 2}


def test_a_window_without_matching_events_has_zero_distinct_values():
    assert aggregate_values(PLAN, PLAN.zero) == {"play_count": 0, "distinct_content": 0}


def test_above_k_the_value_is_the_estimate_of_the_sketch_and_not_the_exact_count():
    values = aggregate_values(PLAN, fold(MANY))

    assert values == {"play_count": 5000, "distinct_content": 5114}


@pytest.mark.parametrize("split", [1, 1000, 2500, 4999])
def test_merging_two_halves_gives_the_state_of_the_whole(split):
    whole = fold(MANY)

    merged = merge(PLAN, fold(MANY[:split]), fold(MANY[split:]))

    assert merged == whole
    assert merge(PLAN, fold(MANY[split:]), fold(MANY[:split])) == whole


def test_the_order_of_the_events_does_not_matter():
    assert fold(list(reversed(MANY))) == fold(MANY)


def test_halves_that_overlap_still_give_the_sketch_of_the_union():
    merged = merge(PLAN, fold(MANY[:3000]), fold(MANY[2000:]))

    assert merged[1] == fold(MANY)[1]


def test_the_record_holds_the_estimate_as_a_plain_integer_and_the_events_seen():
    state = fold([event(1, 1), event(2, 1), event(3, 2, "skip")])

    record = json.loads(feature_record(PLAN, "user000001", 0, 3_600_000, state))

    assert record["distinct_content"] == 1
    assert type(record["distinct_content"]) is int
    assert record["play_count"] == 2
    assert record[EVENTS_SEEN] == 3


def test_an_integer_field_is_hashed_as_an_integer():
    spec = SPEC.model_copy(
        update={
            "aggregations": [
                Aggregation(name="distinct_seconds", op=Op.APPROX_DISTINCT, column="play_seconds")
            ],
            "derived": {},
        }
    )
    plan = build_flink_plan(spec)

    state = fold([event(n, 1, play_seconds=s) for n, s in enumerate([10, 10, 20])], plan)

    assert state[0] == kmv.sketch_of([10, 20])
    assert aggregate_values(plan, state) == {"distinct_seconds": 2}
