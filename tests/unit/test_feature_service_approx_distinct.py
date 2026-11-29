"""An approx_distinct read through the Redis reader is served as a plain integer (ADR-017)."""

import json
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import Mock

from featureforge.feature_service import FeatureRef, FeatureServer
from featureforge.redis_serving_reader import RedisServingReader
from featureforge.spec.loader import load_spec

ROOT = Path(__file__).resolve().parents[2]
SPEC = load_spec(ROOT / "fixtures" / "specs" / "user_distinct_content_1h.yaml")
REFERENCE = datetime(2026, 1, 1, 11, 1, tzinfo=UTC)


def payload(**fields: object) -> str:
    record: dict[str, object] = {
        "feature_schema_version": "v1",
        "feature_name": SPEC.name,
        "user_id": "user000001",
        "observation_time": "2026-01-01T11:00:00Z",
        "window_start_exclusive": "2026-01-01T10:00:00Z",
        "play_count": 3,
        "distinct_content": 2,
        "events_seen": 4,
    }
    record.update(fields)
    return json.dumps(record)


def server_for(data: dict[str, str]) -> FeatureServer:
    client = Mock()
    client.mget.side_effect = lambda keys: [data.get(key) for key in keys]
    return FeatureServer(RedisServingReader(client, [SPEC], namespace="ns"), [SPEC])


def key(entity: str) -> str:
    return f"ns:v{SPEC.version}:{SPEC.name}:{entity}"


def lookup(server: FeatureServer, reference: datetime = REFERENCE):
    return server.lookup(
        [FeatureRef(SPEC.name)], [{"user_id": "user000001"}], reference_time=reference
    ).entries


def test_the_estimate_is_served_as_a_plain_integer():
    server = server_for({key("user000001"): payload()})

    (entry,) = lookup(server)

    assert entry.status == "ok"
    assert entry.values == {"play_count": 3, "distinct_content": 2}
    assert type(entry.values["distinct_content"]) is int


def test_an_estimate_above_the_events_seen_is_served_as_it_is():
    server = server_for(
        {key("user000001"): payload(play_count=2, distinct_content=9, events_seen=3)}
    )

    (entry,) = lookup(server)

    assert entry.status == "ok"
    assert entry.values == {"play_count": 2, "distinct_content": 9}


def test_a_stale_estimate_keeps_its_value():
    server = server_for({key("user000001"): payload()})

    (entry,) = lookup(server, datetime(2026, 1, 1, 12, tzinfo=UTC))

    assert entry.status == "stale"
    assert entry.values == {"play_count": 3, "distinct_content": 2}


def test_an_estimate_of_zero_is_a_value():
    server = server_for(
        {key("user000001"): payload(play_count=0, distinct_content=0, events_seen=1)}
    )

    (entry,) = lookup(server)

    assert entry.status == "ok"
    assert entry.values == {"play_count": 0, "distinct_content": 0}


def test_an_invalid_estimate_fails_only_its_own_entry():
    server = server_for(
        {
            key("user000001"): payload(distinct_content=-1),
            key("user000002"): payload(user_id="user000002"),
        }
    )

    bad, good = server.lookup(
        [FeatureRef(SPEC.name)],
        [{"user_id": "user000001"}, {"user_id": "user000002"}],
        reference_time=REFERENCE,
    ).entries

    assert bad.status == "backend_error"
    assert good.status == "ok"
