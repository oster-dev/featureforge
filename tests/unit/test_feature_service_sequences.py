"""A serving entry holds the list of a last_k and serves it as a JSON array (ADR-017)."""

import json
from datetime import UTC, datetime
from pathlib import Path

from featureforge.feature_service import _build_entry
from featureforge.spec.loader import load_spec
from featureforge.streaming.contracts.feature_record import parse_feature_record
from featureforge.streaming.store_common import RecordRead

ROOT = Path(__file__).resolve().parents[2]
SPEC = load_spec(ROOT / "fixtures" / "specs" / "user_play_seconds_last2_1h.yaml")
PAYLOAD = json.dumps(
    {
        "feature_schema_version": "v1",
        "feature_name": "user_play_seconds_last2_1h",
        "user_id": "user000001",
        "observation_time": "2026-01-01T11:00:00Z",
        "window_start_exclusive": "2026-01-01T10:00:00Z",
        "play_count": 3,
        "last_play_seconds": [60, 90],
        "events_seen": 4,
    }
)


def entry(payload: str = PAYLOAD):
    record = parse_feature_record(payload, SPEC)
    return _build_entry(
        SPEC,
        "user000001",
        RecordRead(record=record),
        None,
        datetime(2026, 1, 1, 11, 1, tzinfo=UTC),
    )


def test_a_record_with_a_list_is_served_with_the_list():
    served = entry()

    assert served.status == "ok"
    assert served.values == {"play_count": 3, "last_play_seconds": [60, 90]}


def test_the_events_seen_are_a_version_and_not_a_served_value():
    assert "events_seen" not in (entry().values or {})


def test_the_list_is_a_json_array_in_the_response():
    body = json.loads(json.dumps(entry().to_dict()))

    assert body["values"] == {"play_count": 3, "last_play_seconds": [60, 90]}


def test_an_empty_list_is_served_as_an_empty_list():
    payload = json.loads(PAYLOAD)
    payload.update(play_count=0, last_play_seconds=[], events_seen=1)

    assert entry(json.dumps(payload)).values == {"play_count": 0, "last_play_seconds": []}
