from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import yaml

from featureforge.embedding_serving import (
    EmbeddingRead,
    EmbeddingRef,
    EmbeddingServer,
)
from featureforge.feature_service import RequestError
from featureforge.spec.embedding_model import EmbeddingSpec
from featureforge.streaming.contracts.embedding_record import EmbeddingRecord

SPEC_PATH = (
    Path(__file__).resolve().parents[2] / "feature_repo" / "embeddings" / "user_embedding.yaml"
)
RAW = yaml.safe_load(SPEC_PATH.read_text(encoding="utf-8"))
USER = EmbeddingSpec.model_validate(RAW)
ITEM = EmbeddingSpec.model_validate({**RAW, "name": "item_embedding", "entity": "item_id"})
REF = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


def unit(index, dim=8):
    return tuple(1.0 if position == index else 0.0 for position in range(dim))


def record(spec=USER, entity="u1", *, at=None, index=0):
    return EmbeddingRecord(
        feature_name=spec.name,
        entity_key=spec.entity,
        entity_value=entity,
        model_version="2026-12",
        observation_time=REF - timedelta(minutes=10) if at is None else at,
        vector=unit(index),
    )


class FakeReader:
    def __init__(self, reads=None, error=None):
        self.reads = reads
        self.error = error
        self.calls = []

    def fetch(self, plan):
        self.calls.append(list(plan))
        if self.error is not None:
            raise self.error
        return self.reads(plan)

    def ping(self):
        return True


def one(reads, spec=USER, entity=None):
    reader = FakeReader(reads)
    server = EmbeddingServer(reader, [spec])
    entity = {spec.entity: "u1"} if entity is None else entity
    result = server.lookup([EmbeddingRef(spec.name)], [entity], reference_time=REF)
    return result.entries[0]


def test_a_fresh_vector_is_ok_and_carries_its_metadata():
    entry = one(lambda plan: [EmbeddingRead(record=record(index=2))])

    assert entry.status == "ok"
    assert entry.vector == unit(2)
    assert entry.model_version == "2026-12"
    assert entry.age_seconds == 600.0
    assert entry.freshness == "fresh"
    assert entry.entity == {"user_id": "u1"}


def test_a_vector_older_than_the_freshness_slo_is_stale_and_keeps_its_vector():
    entry = one(lambda plan: [EmbeddingRead(record=record(at=REF - timedelta(hours=25)))])

    assert (entry.status, entry.freshness) == ("stale", "stale")
    assert entry.vector == unit(0)


def test_a_vector_from_the_future_is_stale():
    entry = one(lambda plan: [EmbeddingRead(record=record(at=REF + timedelta(minutes=1)))])

    assert (entry.status, entry.freshness) == ("stale", "future")


def test_an_unknown_entity_is_missing_and_never_filled():
    entry = one(lambda plan: [EmbeddingRead()])

    assert entry.status == "missing"
    assert entry.vector is None
    assert entry.model_version is None


def test_a_corrupt_record_fails_only_its_own_entry():
    def reads(plan):
        return [
            EmbeddingRead(record=record(entity="u1")),
            EmbeddingRead(error_type="ValidationError"),
            EmbeddingRead(),
        ]

    server = EmbeddingServer(FakeReader(reads), [USER])
    entities = [{"user_id": "u1"}, {"user_id": "u2"}, {"user_id": "u3"}]
    result = server.lookup([EmbeddingRef("user_embedding")], entities, reference_time=REF)

    assert [entry.status for entry in result.entries] == ["ok", "backend_error", "missing"]
    assert result.entries[1].error_type == "ValidationError"


def test_a_failing_reader_turns_every_entry_into_backend_error_without_its_message():
    server = EmbeddingServer(FakeReader(error=RuntimeError("secret detail")), [USER])
    entities = [{"user_id": "u1"}, {"user_id": "u2"}]
    result = server.lookup([EmbeddingRef("user_embedding")], entities, reference_time=REF)

    assert [entry.status for entry in result.entries] == ["backend_error"] * 2
    assert {entry.error_type for entry in result.entries} == {"RuntimeError"}
    assert "secret" not in str(result.to_dict())


def test_a_reader_that_answers_the_wrong_count_is_a_protocol_error():
    entry = one(lambda plan: [])

    assert (entry.status, entry.error_type) == ("backend_error", "ProtocolError")


def test_a_request_makes_one_fetch_and_orders_entries_by_entity_then_embedding():
    def reads(plan):
        return [EmbeddingRead() for _ in plan]

    reader = FakeReader(reads)
    server = EmbeddingServer(reader, [USER, ITEM])
    entities = [{"user_id": "u1", "item_id": "i1"}, {"user_id": "u2", "item_id": "i2"}]
    result = server.lookup(
        [EmbeddingRef("user_embedding"), EmbeddingRef("item_embedding")],
        entities,
        reference_time=REF,
    )

    assert len(reader.calls) == 1
    assert len(reader.calls[0]) == 4
    assert [(entry.embedding, entry.entity) for entry in result.entries] == [
        ("user_embedding", {"user_id": "u1"}),
        ("item_embedding", {"item_id": "i1"}),
        ("user_embedding", {"user_id": "u2"}),
        ("item_embedding", {"item_id": "i2"}),
    ]


def test_the_response_dict_holds_the_vector_as_a_list():
    server = EmbeddingServer(FakeReader(lambda plan: [EmbeddingRead(record=record())]), [USER])
    result = server.lookup(
        [EmbeddingRef("user_embedding")], [{"user_id": "u1"}], reference_time=REF
    )
    body = result.to_dict()

    assert body["atomic"] is False
    assert body["entries"][0]["vector"] == list(unit(0))
    assert body["entries"][0]["status"] == "ok"


@pytest.mark.parametrize(
    ("refs", "entities"),
    [
        ([EmbeddingRef("nope")], [{"user_id": "u1"}]),
        ([EmbeddingRef("user_embedding", 9)], [{"user_id": "u1"}]),
        ([EmbeddingRef("user_embedding"), EmbeddingRef("user_embedding")], [{"user_id": "u1"}]),
        ([EmbeddingRef("user_embedding")], [{"item_id": "i1"}]),
        ([EmbeddingRef("user_embedding")], [{"user_id": "u 1"}]),
        ([], [{"user_id": "u1"}]),
        ([EmbeddingRef("user_embedding")], []),
        ([EmbeddingRef("user_embedding")], [{"user_id": f"u{n}"} for n in range(101)]),
    ],
    ids=[
        "unknown-embedding",
        "unknown-version",
        "requested-twice",
        "missing-key",
        "whitespace-value",
        "no-embeddings",
        "no-entities",
        "too-many-entities",
    ],
)
def test_a_malformed_request_is_refused_before_the_reader_is_asked(refs, entities):
    reader = FakeReader(lambda plan: [])
    server = EmbeddingServer(reader, [USER])

    with pytest.raises(RequestError):
        server.lookup(refs, entities, reference_time=REF)
    assert reader.calls == []


def test_a_reference_time_without_a_time_zone_is_refused():
    server = EmbeddingServer(FakeReader(lambda plan: []), [USER])

    with pytest.raises(RequestError):
        server.lookup(
            [EmbeddingRef("user_embedding")],
            [{"user_id": "u1"}],
            reference_time=datetime(2026, 12, 1, 12, 0),
        )


def test_the_server_refuses_duplicate_or_no_specs():
    with pytest.raises(ValueError, match="duplicate"):
        EmbeddingServer(FakeReader(), [USER, USER])
    with pytest.raises(ValueError, match="at least one"):
        EmbeddingServer(FakeReader(), [])
