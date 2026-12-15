"""Command-line contract of backfill-spec."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID

import pandas as pd
import pytest
import yaml
from pyspark.sql import SparkSession

from featureforge.cli import build_parser, run_backfill_spec_command
from featureforge.spec.loader import load_spec
from featureforge.spec.reference import evaluate_spec
from featureforge.spec.spark_backfill import create_local_session
from featureforge.streaming.contracts.events import InteractionEventV1

ROOT = Path(__file__).resolve().parents[2]
SPEC = ROOT / "feature_repo" / "specs" / "user_skip_rate_24h.yaml"
EVENTS = ROOT / "fixtures" / "streaming" / "user_skip_rate_24h_v1.jsonl"
TIMES = [
    datetime(2026, 1, 1, 12, 0, tzinfo=UTC),
    datetime(2026, 1, 1, 18, 0, tzinfo=UTC),
    datetime(2026, 1, 2, 18, 0, tzinfo=UTC),
]
UNSUPPORTED_SPEC = """name: user_play_seconds_1h
version: 1
owner: test
description: The distinct content in the last hour
entity: user_id
source: interaction-events.validated.v1
aggregations:
  - {name: distinct_content, op: approx_distinct, column: content_id}
window: {size: 1h, slide: 1m, boundary: right_closed}
lateness: {watermark_delay: 10m, allowed: 30m}
dedupe: {key: event_id, ttl: 24h}
online: {store: redis, ttl: 2h, update_policy: window_replace}
offline: {store: iceberg, table: features.user_play_seconds_1h}
freshness_slo: 15m
"""


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[2]")
        .appName("featureforge-cli-backfill-spec-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


def read_events():
    lines = EVENTS.read_text().splitlines()
    return [InteractionEventV1.model_validate_json(line) for line in lines if line.strip()]


def write_rows(path, rows):
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))


def valid_observations(path):
    users = sorted({event.user_id for event in read_events()}) + ["user_absent"]
    rows = [
        {"user_id": user, "observation_time": moment.isoformat()}
        for user in users
        for moment in TIMES
    ]
    write_rows(path, rows)
    return len(rows)


def test_backfill_spec_writes_values_equal_to_the_reference(spark, tmp_path):
    observations = tmp_path / "observations.jsonl"
    expected_rows = valid_observations(observations)
    output = tmp_path / "out"

    status = run_backfill_spec_command(SPEC, EVENTS, observations, output, spark=spark)

    assert status == 0
    frame = pd.read_parquet(output)
    assert str(frame["observation_time"].dt.tz) == "UTC"
    assert str(frame["window_start_exclusive"].dt.tz) == "UTC"
    frame["observation_time"] = pd.to_datetime(frame["observation_time"], utc=True)
    assert len(frame) == expected_rows
    spec = load_spec(SPEC)
    events = read_events()
    for row in frame.to_dict("records"):
        expected = evaluate_spec(
            spec,
            events,
            entity={"user_id": row["user_id"]},
            observation_time=row["observation_time"].to_pydatetime(),
        )
        for name, value in expected.values.items():
            assert row[name] == value, (row["user_id"], row["observation_time"], name)


def test_missing_files_return_status_2(spark, tmp_path):
    observations = tmp_path / "observations.jsonl"
    valid_observations(observations)
    missing = tmp_path / "missing.jsonl"

    assert run_backfill_spec_command(SPEC, missing, observations, tmp_path / "a", spark) == 2
    assert run_backfill_spec_command(SPEC, EVENTS, missing, tmp_path / "b", spark) == 2
    assert not (tmp_path / "a").exists()
    assert not (tmp_path / "b").exists()


@pytest.mark.parametrize(
    "row",
    [
        {"user_id": "user000001"},
        {"user_id": "user000001", "observation_time": "2026-01-01T12:00:00"},
        {"user_id": "user 1", "observation_time": "2026-01-01T12:00:00+00:00"},
        {"user_id": 5, "observation_time": "2026-01-01T12:00:00+00:00"},
        {"user_id": "user000001", "observation_time": "2026-01-01T12:00:00+00:00", "x": 1},
    ],
    ids=["missing-time", "naive-time", "whitespace-entity", "non-string-entity", "extra-key"],
)
def test_invalid_observations_fail_before_anything_is_written(spark, tmp_path, row):
    observations = tmp_path / "observations.jsonl"
    write_rows(observations, [row])
    output = tmp_path / "out"

    assert run_backfill_spec_command(SPEC, EVENTS, observations, output, spark) == 1
    assert not output.exists()


def test_conflicting_event_identity_fails_without_output(spark, tmp_path):
    lines = [line for line in EVENTS.read_text().splitlines() if line.strip()]
    conflicting = {**json.loads(lines[0]), "event_type": "complete"}
    events = tmp_path / "events.jsonl"
    events.write_text("\n".join([*lines, json.dumps(conflicting)]) + "\n")
    observations = tmp_path / "observations.jsonl"
    valid_observations(observations)
    output = tmp_path / "out"

    assert run_backfill_spec_command(SPEC, events, observations, output, spark) == 1
    assert not output.exists()


def test_existing_output_is_never_overwritten(spark, tmp_path):
    observations = tmp_path / "observations.jsonl"
    valid_observations(observations)
    output = tmp_path / "out"
    output.mkdir()
    (output / "keep.txt").write_text("keep")

    assert run_backfill_spec_command(SPEC, EVENTS, observations, output, spark) == 1
    assert (output / "keep.txt").read_text() == "keep"


def test_unsupported_operator_is_reported(spark, tmp_path, capsys, monkeypatch):
    monkeypatch.setattr("featureforge.spec.spark_backfill._SUPPORTED_OPS", frozenset())
    spec = tmp_path / "approx_distinct_spec.yaml"
    spec.write_text(UNSUPPORTED_SPEC)
    observations = tmp_path / "observations.jsonl"
    valid_observations(observations)
    output = tmp_path / "out"

    assert run_backfill_spec_command(spec, EVENTS, observations, output, spark) == 1
    assert "unsupported: ['approx_distinct']" in capsys.readouterr().out
    assert not output.exists()


def test_parser_accepts_backfill_spec():
    args = build_parser().parse_args(
        [
            "backfill-spec",
            "spec.yaml",
            "--events",
            "events.jsonl",
            "--observations",
            "observations.jsonl",
            "--output",
            "out",
        ]
    )

    assert args.command == "backfill-spec"
    assert args.spec == Path("spec.yaml")
    assert args.output == Path("out")


def test_local_session_is_pinned_to_utc(spark):
    session = create_local_session()

    assert session.conf.get("spark.sql.session.timeZone") == "UTC"


T0 = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


def play_event(number, offset, user, content):
    moment = T0 + offset
    return InteractionEventV1(
        event_id=UUID(f"00000000-0000-4000-8000-{number:012d}"),
        event_time=moment,
        ingested_at=moment,
        user_id=user,
        content_id=content,
        event_type="play",
        play_seconds=0,
        source="web",
        schema_version="v1",
    )


def test_backfill_spec_writes_one_row_per_composite_key_and_time(spark, tmp_path):
    data = yaml.safe_load((ROOT / "feature_repo" / "specs" / "user_play_count_1h.yaml").read_text())
    data["entity"] = ["user_id", "content_id"]
    spec_path = tmp_path / "spec.yaml"
    spec_path.write_text(yaml.safe_dump(data))
    events = [
        play_event(1, timedelta(0), "user_000001", "content_000001"),
        play_event(2, timedelta(seconds=1), "user_000001", "content_000001"),
        play_event(3, timedelta(minutes=10), "user_000001", "content_000002"),
        play_event(4, timedelta(minutes=20), "user_000002", "content_000001"),
    ]
    events_path = tmp_path / "events.jsonl"
    events_path.write_text("".join(event.model_dump_json() + "\n" for event in events))
    pairs = [
        (user, content)
        for user in ("user_000001", "user_000002")
        for content in ("content_000001", "content_000002")
    ]
    times = [T0 + timedelta(minutes=30), T0 + timedelta(hours=2)]
    rows = [
        {"user_id": user, "content_id": content, "observation_time": moment.isoformat()}
        for user, content in pairs
        for moment in times
    ]
    observations = tmp_path / "observations.jsonl"
    write_rows(observations, rows)
    output = tmp_path / "out"

    status = run_backfill_spec_command(spec_path, events_path, observations, output, spark=spark)

    assert status == 0
    frame = pd.read_parquet(output)
    frame["observation_time"] = pd.to_datetime(frame["observation_time"], utc=True)
    assert len(frame) == len(rows)
    spec = load_spec(spec_path)
    records = frame.to_dict("records")
    for row in records:
        expected = evaluate_spec(
            spec,
            events,
            entity={"user_id": row["user_id"], "content_id": row["content_id"]},
            observation_time=row["observation_time"].to_pydatetime(),
        )
        for name, value in expected.values.items():
            assert row[name] == value, (row["user_id"], row["content_id"], name)
    counts = {
        (row["user_id"], row["content_id"]): row["play_count"]
        for row in records
        if row["observation_time"] == pd.Timestamp(times[0])
    }
    assert counts == {
        ("user_000001", "content_000001"): 2,
        ("user_000001", "content_000002"): 1,
        ("user_000002", "content_000001"): 1,
        ("user_000002", "content_000002"): 0,
    }
