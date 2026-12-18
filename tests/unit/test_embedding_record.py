import json
import math
from datetime import UTC, datetime

import pytest

from featureforge.spec.embedding_model import EmbeddingSpec
from featureforge.streaming.contracts.embedding_record import (
    EmbeddingRecord,
    parse_embedding_record,
)

EMBEDDING = {"dim": 4, "dtype": "float32", "model": "two-tower", "model_version": "2026-12"}
BASE = {
    "kind": "embedding",
    "name": "user_embedding",
    "version": 1,
    "owner": "personalization-team",
    "description": "Latest taste vector of a user",
    "entity": "user_id",
    "source": "user-embeddings.validated.v1",
    "embedding": EMBEDDING,
    "lateness": {"allowed": "30m"},
    "dedupe": {"key": "event_id", "ttl": "24h"},
    "online": {"store": "redis", "ttl": "48h"},
    "offline": {"store": "iceberg", "table": "features.user_embedding"},
    "freshness_slo": "24h",
}
SPEC = EmbeddingSpec.model_validate(BASE)
UNIT = EmbeddingSpec.model_validate({**BASE, "embedding": {**EMBEDDING, "normalized": True}})


def payload(**overrides: object) -> str:
    data: dict[str, object] = {
        "feature_schema_version": "v1",
        "feature_name": "user_embedding",
        "user_id": "u1",
        "model_version": "2026-12",
        "observation_time": "2026-12-18T09:00:00Z",
        "embedding": [0.5, -0.25, 0.0, 1.0],
    }
    data.update(overrides)
    return json.dumps(data)


def test_a_valid_record_parses():
    record = parse_embedding_record(payload(), SPEC)
    assert record.entity_value == "u1"
    assert record.vector == (0.5, -0.25, 0.0, 1.0)
    assert record.observation_time == datetime(2026, 12, 18, 9, 0, tzinfo=UTC)


def test_a_record_round_trips_through_its_json():
    record = parse_embedding_record(payload(), SPEC)
    assert parse_embedding_record(record.to_json(), SPEC) == record


def test_the_json_is_stable():
    record = parse_embedding_record(payload(), SPEC)
    assert record.to_json() == record.to_json()
    assert isinstance(record, EmbeddingRecord)


@pytest.mark.parametrize("vector", [[0.5, 0.5, 0.5], [0.5] * 5, []])
def test_a_wrong_length_is_rejected(vector: list[float]):
    with pytest.raises(ValueError, match="list of 4 numbers"):
        parse_embedding_record(payload(embedding=vector), SPEC)


def test_a_non_list_vector_is_rejected():
    with pytest.raises(ValueError, match="list of 4 numbers"):
        parse_embedding_record(payload(embedding="1,2,3,4"), SPEC)


@pytest.mark.parametrize("bad", ["NaN", "Infinity", "-Infinity"])
def test_a_non_finite_number_is_rejected(bad: str):
    text = payload().replace("0.5, -0.25, 0.0, 1.0", f"{bad}, 0.0, 0.0, 1.0")
    with pytest.raises(ValueError, match="finite"):
        parse_embedding_record(text, SPEC)


def test_a_huge_integer_is_rejected():
    text = payload().replace("0.5, -0.25, 0.0, 1.0", "1" + "0" * 400 + ", 0, 0, 1")
    with pytest.raises(ValueError, match="finite"):
        parse_embedding_record(text, SPEC)


@pytest.mark.parametrize("item", [True, "1.0", None])
def test_a_non_number_is_rejected(item: object):
    with pytest.raises(ValueError, match="only numbers"):
        parse_embedding_record(payload(embedding=[item, 0.0, 0.0, 1.0]), SPEC)


def test_another_model_version_is_rejected():
    with pytest.raises(ValueError, match="model_version must be 2026-12"):
        parse_embedding_record(payload(model_version="2027-01"), SPEC)


def test_another_feature_name_is_rejected():
    with pytest.raises(ValueError, match="feature_name"):
        parse_embedding_record(payload(feature_name="other"), SPEC)


def test_another_schema_version_is_rejected():
    with pytest.raises(ValueError, match="feature_schema_version"):
        parse_embedding_record(payload(feature_schema_version="v2"), SPEC)


def test_an_unexpected_field_is_rejected():
    with pytest.raises(ValueError, match="unexpected"):
        parse_embedding_record(payload(extra=1), SPEC)


def test_a_missing_field_is_rejected():
    data = json.loads(payload())
    del data["model_version"]
    with pytest.raises(ValueError, match="missing"):
        parse_embedding_record(json.dumps(data), SPEC)


@pytest.mark.parametrize("entity", ["", "a b", 7, None])
def test_a_bad_entity_is_rejected(entity: object):
    with pytest.raises(ValueError, match="user_id must be"):
        parse_embedding_record(payload(user_id=entity), SPEC)


def test_a_naive_timestamp_is_rejected():
    with pytest.raises(ValueError, match="timezone-aware"):
        parse_embedding_record(payload(observation_time="2026-12-18T09:00:00"), SPEC)


def test_a_record_that_is_not_an_object_is_rejected():
    with pytest.raises(ValueError, match="JSON object"):
        parse_embedding_record("[1, 2]", SPEC)


def test_a_unit_vector_is_accepted_by_a_normalized_spec():
    vector = [0.5, 0.5, 0.5, 0.5]
    assert math.isclose(sum(v * v for v in vector), 1.0)
    assert parse_embedding_record(payload(embedding=vector), UNIT).vector == tuple(vector)


def test_a_vector_that_is_not_unit_length_is_rejected_by_a_normalized_spec():
    with pytest.raises(ValueError, match="unit length"):
        parse_embedding_record(payload(), UNIT)
