"""The Spark backfill computes approx_distinct like the sketch, exact below K (ADR-017)."""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from featureforge.spec.kmv import K, estimate, sketch_of
from featureforge.spec.loader import load_spec
from featureforge.spec.reference import evaluate_spec
from featureforge.spec.spark_backfill import backfill_spec, create_local_session, events_to_frame
from featureforge.streaming.contracts.events import InteractionEventV1

ROOT = Path(__file__).resolve().parents[2]
SPEC_PATH = ROOT / "fixtures" / "specs" / "user_distinct_content_1h.yaml"
FIXTURE_PATH = ROOT / "fixtures" / "streaming" / "user_play_seconds_1h_v1.jsonl"
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
ONE_MICROSECOND = timedelta(microseconds=1)


def micros(moment: datetime) -> int:
    return (moment - EPOCH) // ONE_MICROSECOND


def at(hour: int, minute: int = 0, second: int = 0) -> datetime:
    return datetime(2026, 1, 1, hour, minute, second, tzinfo=UTC)


def event(
    number: int, moment: datetime, content: int, event_type: str = "play"
) -> InteractionEventV1:
    return InteractionEventV1.model_validate_json(
        json.dumps(
            {
                "event_id": f"00000000-0000-4000-8000-{number:012d}",
                "event_time": moment.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "ingested_at": (moment + timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "user_id": "user000001",
                "content_id": f"content{content:06d}",
                "event_type": event_type,
                "play_seconds": 10,
                "source": "web",
                "schema_version": "v1",
            }
        )
    )


FIXTURE_CASES = [
    ("user000001", at(10), 1, 1),
    ("user000001", at(10, 1), 2, 1),
    ("user000001", at(10, 30), 3, 1),
    ("user000001", at(10, 45), 3, 1),
    ("user000001", at(11), 3, 1),
    ("user000001", at(11, 0, 1), 3, 1),
    ("user000001", at(11, 30), 2, 1),
    ("user000001", at(12), 1, 1),
    ("user000001", at(12, 0, 1), 0, 0),
    ("user000002", at(11), 1, 1),
    ("user000002", at(11, 15), 0, 0),
    ("user000003", at(11), 0, 0),
]

# Content 1 is played at 10:00 and 10:20, content 2 at 10:10 and 11:05, content 3 at 10:30,
# and content 4 is only skipped at 10:40, so the filter must not count it.
REPEATED = [
    event(1, at(10, 0), 1),
    event(2, at(10, 10), 2),
    event(3, at(10, 20), 1),
    event(4, at(10, 30), 3),
    event(5, at(10, 40), 4, "skip"),
    event(6, at(11, 5), 2),
]
REPEATED_CASES = [
    ("user000001", at(10, 20), 3, 2),
    ("user000001", at(10, 30), 4, 3),
    ("user000001", at(10, 40), 4, 3),
    ("user000001", at(10, 45), 4, 3),
    ("user000001", at(11, 10), 3, 3),
    ("user000001", at(11, 20), 2, 2),
    ("user000001", at(11, 30), 1, 1),
    ("user000001", at(12, 10), 0, 0),
]


def run(spark, spec, events, observations):
    event_frame = events_to_frame(spark, events)
    frame = (
        spark.createDataFrame(
            [(user, micros(observation)) for user, observation in observations],
            ["user_id", "observation_us"],
        )
        .withColumn("observation_time", F.timestamp_micros("observation_us"))
        .drop("observation_us")
    )
    result = backfill_spec(spec, event_frame, frame).withColumn(
        "observation_us", F.unix_micros("observation_time")
    )
    return {(row["user_id"], row["observation_us"]): row for row in result.collect()}


@pytest.fixture(scope="module")
def spark():
    session = create_local_session("featureforge-spark-approx-distinct-tests")
    yield session
    session.stop()


@pytest.fixture(scope="module")
def spec():
    return load_spec(SPEC_PATH)


@pytest.fixture(scope="module")
def fixture_events() -> list[InteractionEventV1]:
    return [
        InteractionEventV1.model_validate_json(line)
        for line in FIXTURE_PATH.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


@pytest.fixture(scope="module")
def fixture_rows(spark, spec, fixture_events):
    return run(
        spark,
        spec,
        fixture_events,
        [(user, observation) for user, observation, *_ in FIXTURE_CASES],
    )


@pytest.fixture(scope="module")
def repeated_rows(spark, spec):
    return run(
        spark, spec, REPEATED, [(user, observation) for user, observation, *_ in REPEATED_CASES]
    )


@pytest.mark.parametrize(("user_id", "observation", "plays", "distinct"), FIXTURE_CASES)
def test_the_fixture_matches_the_hand_calculated_values(
    fixture_rows, user_id, observation, plays, distinct
):
    row = fixture_rows[(user_id, micros(observation))]

    assert (row["play_count"], row["distinct_content"]) == (plays, distinct)


@pytest.mark.parametrize(("user_id", "observation", "plays", "distinct"), REPEATED_CASES)
def test_repeated_values_count_once_and_a_skip_counts_not_at_all(
    repeated_rows, user_id, observation, plays, distinct
):
    row = repeated_rows[(user_id, micros(observation))]

    assert (row["play_count"], row["distinct_content"]) == (plays, distinct)


@pytest.mark.parametrize(("user_id", "observation", "plays", "distinct"), REPEATED_CASES)
def test_below_k_the_backfill_equals_the_exact_reference(
    spec, repeated_rows, user_id, observation, plays, distinct
):
    expected = evaluate_spec(
        spec, REPEATED, entity={"user_id": user_id}, observation_time=observation
    ).values
    row = repeated_rows[(user_id, micros(observation))]

    assert {name: row[name] for name in expected} == expected


def test_above_k_the_backfill_returns_the_estimate_of_the_sketch_and_not_the_exact_count(
    spark, spec
):
    events = [
        event(number, at(10, 0) + timedelta(seconds=number // 2), number) for number in range(5000)
    ]
    rows = run(spark, spec, events, [("user000001", at(10, 45))])
    row = rows[("user000001", micros(at(10, 45)))]

    expected = estimate(sketch_of(f"content{number:06d}" for number in range(5000)))
    assert expected == 5114
    assert row["play_count"] == 5000
    assert row["distinct_content"] == expected
    assert abs(row["distinct_content"] - 5000) / 5000 <= 3 / (K - 2) ** 0.5


def test_a_window_without_matching_events_has_zero_distinct_values(spark, spec):
    rows = run(spark, spec, [event(1, at(10), 1, "skip")], [("user000001", at(10, 30))])

    row = rows[("user000001", micros(at(10, 30)))]
    assert (row["play_count"], row["distinct_content"]) == (0, 0)
