"""A serving entry does not drop the list of a last_k silently (ADR-017)."""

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


def test_a_record_with_a_list_is_a_backend_error_and_not_a_value_without_the_list():
    record = parse_feature_record(PAYLOAD, SPEC)

    entry = _build_entry(
        SPEC,
        "user000001",
        RecordRead(record=record),
        None,
        datetime(2026, 1, 1, 11, 1, tzinfo=UTC),
    )

    assert entry.status == "backend_error"
    assert entry.error_type == "SequenceValuesNotServed"
    assert entry.values is None
