"""A last_k read through the Redis reader is served with its list (ADR-017)."""

import json
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import Mock

from featureforge.feature_service import FeatureRef, FeatureServer
from featureforge.redis_serving_reader import RedisServingReader
from featureforge.spec.loader import load_spec

ROOT = Path(__file__).resolve().parents[2]
SPEC = load_spec(ROOT / "fixtures" / "specs" / "user_play_seconds_last2_1h.yaml")
REFERENCE = datetime(2026, 1, 1, 11, 1, tzinfo=UTC)


def payload(**fields: object) -> str:
    record: dict[str, object] = {
        "feature_schema_version": "v1",
        "feature_name": SPEC.name,
        "user_id": "user000001",
        "observation_time": "2026-01-01T11:00:00Z",
        "window_start_exclusive": "2026-01-01T10:00:00Z",
        "play_count": 3,
        "last_play_seconds": [60, 90],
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


def test_a_last_k_record_is_served_with_its_list():
    server = server_for({key("user000001"): payload()})

    (entry,) = server.lookup(
        [FeatureRef(SPEC.name)], [{"user_id": "user000001"}], reference_time=REFERENCE
    ).entries

    assert entry.status == "ok"
    assert entry.values == {"play_count": 3, "last_play_seconds": [60, 90]}


def test_a_stale_last_k_keeps_its_list():
    server = server_for({key("user000001"): payload()})
    late = datetime(2026, 1, 1, 12, tzinfo=UTC)

    (entry,) = server.lookup(
        [FeatureRef(SPEC.name)], [{"user_id": "user000001"}], reference_time=late
    ).entries

    assert entry.status == "stale"
    assert entry.values == {"play_count": 3, "last_play_seconds": [60, 90]}


def test_a_corrupt_list_fails_only_its_own_entry():
    server = server_for(
        {
            key("user000001"): payload(last_play_seconds=[1, 2, 3]),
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
