"""History column, update identity and version ranking for approx_distinct (ADR-017)."""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pytest

from featureforge.spec.loader import load_spec
from featureforge.streaming.contracts.feature_record import parse_feature_record
from featureforge.streaming.history import (
    Evidence,
    HistoryTable,
    history_arrow_schema,
    history_columns,
    open_local_catalog,
    update_id,
)
from featureforge.streaming.published_as_of import published_as_of

SPEC = """\
name: distinct_replace_history_test
version: 1
owner: test
description: History test.
entity: user_id
source: interaction-events.validated.v1
aggregations:
  - {name: play_count, op: count, filter: "event_type == 'play'"}
  - {name: distinct_content, op: approx_distinct, column: content_id, filter: "event_type == 'play'"}
window: {size: 1h, slide: 1m, boundary: right_closed}
lateness: {watermark_delay: 10m, allowed: 30m}
dedupe: {key: event_id, ttl: 24h}
online: {store: redis, ttl: 2h, update_policy: window_replace}
offline: {store: iceberg, table: features.distinct_replace_history_test}
freshness_slo: 15m
"""
PUBLISHED = datetime(2026, 1, 1, 11, 0, 5, tzinfo=UTC)


def parse(spec, **fields: object):
    record: dict[str, object] = {
        "feature_schema_version": "v1",
        "feature_name": "distinct_replace_history_test",
        "user_id": "user000001",
        "observation_time": "2026-01-01T11:00:00Z",
        "window_start_exclusive": "2026-01-01T10:00:00Z",
        "play_count": 3,
        "distinct_content": 2,
        "events_seen": 4,
    }
    record.update(fields)
    return parse_feature_record(json.dumps(record), spec)


@pytest.fixture
def spec(tmp_path: Path):
    path = tmp_path / "spec.yaml"
    path.write_text(SPEC, encoding="utf-8")
    return load_spec(path)


@pytest.fixture
def history(tmp_path: Path, spec):
    return HistoryTable(open_local_catalog(tmp_path / "catalog"), spec)


def rows(history):
    return history.table.scan().to_arrow().to_pylist()


def test_the_estimate_is_a_required_long_column_next_to_the_events_seen(spec):
    columns = {column.name: column for column in history_columns(spec)}

    assert str(columns["distinct_content"].iceberg_type) == "long"
    assert columns["distinct_content"].required
    assert str(columns["events_seen"].iceberg_type) == "long"
    assert [column.name for column in history_columns(spec)][-2:] == [
        "events_seen",
        "published_at",
    ]
    assert history_arrow_schema(spec).field("distinct_content").type == pa.int64()


def test_the_update_id_follows_the_estimate_and_the_events_seen(spec):
    base = update_id(spec, parse(spec))

    assert update_id(spec, parse(spec)) == base
    assert update_id(spec, parse(spec, distinct_content=3)) != base
    assert update_id(spec, parse(spec, events_seen=5)) != base


def test_the_history_stores_the_estimate_and_appends_idempotently(history, spec):
    evidence = Evidence(parse(spec), PUBLISHED)

    assert history.append([evidence]) == 1
    assert history.append([evidence]) == 0
    row = rows(history)[0]
    assert (row["distinct_content"], row["play_count"], row["events_seen"]) == (2, 3, 4)


def test_an_estimate_above_the_events_seen_is_stored_as_it_is(history, spec):
    record = parse(spec, play_count=2, distinct_content=9, events_seen=3)

    assert history.append([Evidence(record, PUBLISHED)]) == 1
    row = rows(history)[0]
    assert (row["distinct_content"], row["events_seen"]) == (9, 3)


@pytest.mark.parametrize("newer_first", [True, False], ids=["newer first", "older first"])
def test_published_as_of_returns_the_estimate_of_the_version_with_most_events_seen(
    history, spec, newer_first
):
    older = Evidence(parse(spec, events_seen=3, distinct_content=2, play_count=2), PUBLISHED)
    newer = Evidence(parse(spec, events_seen=4, distinct_content=3, play_count=2), PUBLISHED)
    history.append([newer, older] if newer_first else [older, newer])

    result = published_as_of(history, ["user000001"], PUBLISHED + timedelta(minutes=1))[
        "user000001"
    ]

    assert result.status == "present"
    assert result.record is not None
    assert result.record.events_seen == 4
    assert result.record.counts["distinct_content"] == 3
    assert not result.record.sequences
