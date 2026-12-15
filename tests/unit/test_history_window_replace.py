"""History columns, update identity and version ranking for window_replace (ADR-017)."""

import hashlib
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

HEAD = """\
name: play_seconds_replace_history_test
version: 1
owner: test
description: History test.
entity: user_id
source: interaction-events.validated.v1
aggregations:
"""
TAIL = """\
window: {size: 1h, slide: 1m, boundary: right_closed}
lateness: {watermark_delay: 10m, allowed: 30m}
dedupe: {key: event_id, ttl: 24h}
online: {store: redis, ttl: 2h, update_policy: %s}
offline: {store: iceberg, table: features.play_seconds_replace_history_test}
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
PUBLISHED = datetime(2026, 1, 1, 11, 0, 5, tzinfo=UTC)


def load(tmp_path: Path, aggregations: str, policy: str):
    path = tmp_path / "spec.yaml"
    path.write_text(HEAD + aggregations + TAIL % policy, encoding="utf-8")
    return load_spec(path)


def parse(spec, **fields: object):
    record: dict[str, object] = {
        "feature_schema_version": "v1",
        "feature_name": "play_seconds_replace_history_test",
        "user_id": "user000001",
        "observation_time": "2026-01-01T11:00:00Z",
        "window_start_exclusive": "2026-01-01T10:00:00Z",
        "play_count": 3,
        "last_play_seconds": [60, 90],
        "events_seen": 4,
    }
    record.update(fields)
    return parse_feature_record(json.dumps(record), spec)


@pytest.fixture
def spec(tmp_path: Path):
    return load(tmp_path, REPLACE, "window_replace")


@pytest.fixture
def catalog(tmp_path: Path):
    return open_local_catalog(tmp_path / "catalog")


@pytest.fixture
def history(catalog, spec):
    return HistoryTable(catalog, spec)


def test_the_list_is_a_list_column_and_the_events_seen_a_required_long(spec):
    columns = {column.name: column for column in history_columns(spec)}

    assert str(columns["last_play_seconds"].iceberg_type) == "list<long>"
    assert columns["last_play_seconds"].required
    assert str(columns["events_seen"].iceberg_type) == "long"
    assert columns["events_seen"].required
    assert columns["play_count"].required
    assert [column.name for column in history_columns(spec)][-2:] == [
        "events_seen",
        "published_at",
    ]
    assert history_arrow_schema(spec).field("last_play_seconds").type == pa.list_(pa.int64())


def test_a_count_vector_history_has_no_events_seen_column(tmp_path):
    spec = load(tmp_path, MONOTONE, "componentwise_monotonic")

    assert "events_seen" not in [column.name for column in history_columns(spec)]


def test_the_update_id_follows_the_list_and_the_events_seen(spec):
    base = update_id(spec, parse(spec))

    assert update_id(spec, parse(spec)) == base
    assert update_id(spec, parse(spec, last_play_seconds=[60, 91])) != base
    assert update_id(spec, parse(spec, events_seen=5)) != base


def test_the_update_id_of_a_count_vector_record_does_not_change(tmp_path):
    spec = load(tmp_path, MONOTONE, "componentwise_monotonic")
    record = parse_feature_record(
        json.dumps(
            {
                "feature_schema_version": "v1",
                "feature_name": "play_seconds_replace_history_test",
                "user_id": "user000001",
                "observation_time": "2026-01-01T11:00:00Z",
                "window_start_exclusive": "2026-01-01T10:00:00Z",
                "play_count": 2,
                "play_seconds_sum": 100,
            }
        ),
        spec,
    )
    identity = {
        "spec_name": "play_seconds_replace_history_test",
        "spec_version": 1,
        "entity": "user000001",
        "observation_time": "2026-01-01T11:00:00.000000+00:00",
        "counts": [["play_count", 2], ["play_seconds_sum", 100]],
    }
    expected = hashlib.sha256(
        json.dumps(identity, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()

    assert update_id(spec, record) == expected


def test_the_history_stores_the_list_and_the_events_seen_and_appends_idempotently(
    catalog, history, spec
):
    evidence = Evidence(parse(spec), PUBLISHED)

    assert history.append([evidence]) == 1
    assert history.append([evidence]) == 0
    row = history.table.scan().to_arrow().to_pylist()[0]
    assert row["last_play_seconds"] == [60, 90]
    assert row["events_seen"] == 4
    assert row["play_count"] == 3
    HistoryTable(catalog, spec)


@pytest.mark.parametrize("newer_first", [True, False], ids=["newer first", "older first"])
def test_published_as_of_returns_the_list_and_prefers_more_events_seen(history, spec, newer_first):
    older = Evidence(
        parse(spec, events_seen=3, last_play_seconds=[10, 20], play_count=2), PUBLISHED
    )
    newer = Evidence(
        parse(spec, events_seen=4, last_play_seconds=[20, 30], play_count=2), PUBLISHED
    )
    history.append([newer, older] if newer_first else [older, newer])

    result = published_as_of(history, ["user000001"], PUBLISHED + timedelta(minutes=1))[
        "user000001"
    ]

    assert result.status == "present"
    assert result.record is not None
    assert result.record.events_seen == 4
    assert result.record.sequences["last_play_seconds"] == (20, 30)
    assert result.record.counts["play_count"] == 2


def test_a_later_publication_wins_over_more_events_seen(history, spec):
    earlier = Evidence(
        parse(spec, events_seen=5, last_play_seconds=[1, 2], play_count=3), PUBLISHED
    )
    later = Evidence(
        parse(spec, events_seen=4, last_play_seconds=[3, 4], play_count=3),
        PUBLISHED + timedelta(seconds=10),
    )
    history.append([earlier, later])

    result = published_as_of(history, ["user000001"], PUBLISHED + timedelta(minutes=1))[
        "user000001"
    ]

    assert result.record is not None
    assert result.record.events_seen == 4


def test_the_most_events_seen_wins_among_many_versions(history, spec):
    versions = [
        parse(spec, events_seen=seen, last_play_seconds=[seen, seen + 1], play_count=2)
        for seen in range(2, 8)
    ]
    history.append([Evidence(version, PUBLISHED) for version in versions])

    result = published_as_of(history, ["user000001"], PUBLISHED + timedelta(minutes=1))[
        "user000001"
    ]

    assert result.record is not None
    assert result.record.events_seen == 7
    assert result.record.sequences["last_play_seconds"] == (7, 8)
