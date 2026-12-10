"""The materializer path accepts a spec with several entity keys on Redis (ADR-022)."""

from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import Mock

import pytest

from featureforge.spec.entity_key import encode_entity_value
from featureforge.spec.loader import load_spec
from featureforge.streaming.contracts.feature_record import FeatureRecord, parse_feature_record
from featureforge.streaming.spec_store import RedisSpecStore
from featureforge.streaming.store_protocol import create_online_store

SPEC_DIR = Path(__file__).resolve().parents[2] / "feature_repo" / "specs"
PLAY_COUNT = load_spec(SPEC_DIR / "user_play_count_1h.yaml")
COMPOSITE = PLAY_COUNT.model_copy(update={"entity": ["user_id", "content_id"]})
PARTS = {"user_id": "u1", "content_id": "c:9"}
VALUE = encode_entity_value(COMPOSITE.keys, PARTS)


def payload() -> str:
    when = datetime(2026, 11, 20, 12, 0, tzinfo=UTC)
    return FeatureRecord(
        feature_name=COMPOSITE.name,
        entity_key=",".join(COMPOSITE.keys),
        entity_value=VALUE,
        observation_time=when,
        window_start_exclusive=when - COMPOSITE.window.size,
        counts={"play_count": 3},
        derived={},
        key_parts=PARTS,
    ).to_json()


def test_parse_feature_record_rejects_several_keys_by_default() -> None:
    with pytest.raises(ValueError, match="composite"):
        parse_feature_record(payload(), COMPOSITE)


def test_parse_feature_record_accepts_several_keys_when_asked() -> None:
    record = parse_feature_record(payload(), COMPOSITE, composite_keys=True)
    assert record.entity_value == VALUE


def test_redis_store_of_the_factory_holds_a_composite_spec() -> None:
    store = create_online_store(COMPOSITE, redis_client=Mock(), key_prefix="p")
    assert isinstance(store, RedisSpecStore)
    assert store.key_for(VALUE).endswith(f":{VALUE}")


def test_cassandra_store_of_the_factory_still_rejects_a_composite_spec() -> None:
    online = COMPOSITE.online.model_copy(update={"store": "cassandra"})
    spec = COMPOSITE.model_copy(update={"online": online})
    with pytest.raises(ValueError, match="composite"):
        create_online_store(spec, cassandra_session=Mock())
