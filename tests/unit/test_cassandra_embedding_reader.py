"""CassandraEmbeddingReader asks once per entity partition and fails as a whole (ADR-033)."""

from collections import namedtuple
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from cassandra import ConsistencyLevel

from featureforge.cassandra_embedding_reader import CassandraEmbeddingReader
from featureforge.embedding_serving import EmbeddingRead, EmbeddingRef, EmbeddingServer
from featureforge.spec.embedding_model import EmbeddingSpec
from featureforge.streaming.contracts.embedding_record import EmbeddingRecord

SPEC_PATH = (
    Path(__file__).resolve().parents[2] / "feature_repo" / "embeddings" / "user_embedding.yaml"
)
RAW = yaml.safe_load(SPEC_PATH.read_text(encoding="utf-8"))
REDIS_SPEC = EmbeddingSpec.model_validate(RAW)
SPEC = EmbeddingSpec.model_validate({**RAW, "online": {"store": "cassandra", "ttl": "48h"}})
OTHER = SPEC.model_copy(update={"name": "other_embedding"})
T0 = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)

Row = namedtuple("Row", ["feature", "payload"])
PRESENT = object()


def prefix(spec):
    return f"v{spec.version}:{spec.name}"


def unit(index, dim=8):
    return tuple(1.0 if position == index else 0.0 for position in range(dim))


def record(entity, *, spec=SPEC, index=0, minutes=0):
    return EmbeddingRecord(
        feature_name=spec.name,
        entity_key=spec.entity,
        entity_value=entity,
        model_version="2026-12",
        observation_time=T0 + timedelta(minutes=minutes),
        vector=unit(index),
    )


class FakeFuture:
    def __init__(self, rows=None, error=None):
        self.rows = rows or []
        self.error = error

    def result(self):
        if self.error is not None:
            raise self.error
        return self.rows


class FakeSession:
    def __init__(self, stored=None, error=None, ping_row=PRESENT):
        self.stored = stored or {}
        self.error = error
        self.ping_row = ping_row
        self.prepared = []
        self.calls = []

    def prepare(self, cql):
        statement = SimpleNamespace(cql=cql, consistency_level=None)
        self.prepared.append(statement)
        return statement

    def execute_async(self, statement, parameters, timeout=None):
        self.calls.append((statement, parameters, timeout))
        entity_key, entity_value, features = parameters
        rows = [
            Row(feature, self.stored[(entity_key, entity_value, feature)])
            for feature in features
            if (entity_key, entity_value, feature) in self.stored
        ]
        return FakeFuture(rows, self.error)

    def execute(self, query, timeout=None):
        return SimpleNamespace(one=lambda: self.ping_row)


def test_the_statement_is_prepared_once_with_the_configured_consistency():
    session = FakeSession()

    CassandraEmbeddingReader(session, [SPEC])

    assert len(session.prepared) == 1
    assert session.prepared[0].cql == (
        "SELECT feature, payload FROM featureforge.online_features "
        "WHERE entity_key = ? AND entity_value = ? AND feature IN ?"
    )
    assert session.prepared[0].consistency_level == ConsistencyLevel.LOCAL_QUORUM


def test_a_spec_for_another_backend_is_rejected():
    with pytest.raises(ValueError, match="not cassandra"):
        CassandraEmbeddingReader(FakeSession(), [REDIS_SPEC])


def test_a_non_positive_timeout_is_rejected():
    with pytest.raises(ValueError, match="timeout"):
        CassandraEmbeddingReader(FakeSession(), [SPEC], timeout=0)


def test_two_embeddings_of_one_entity_are_one_query_over_both_prefixes():
    session = FakeSession({(SPEC.entity, "u1", prefix(SPEC)): record("u1", index=3).to_json()})
    reader = CassandraEmbeddingReader(session, [SPEC, OTHER], timeout=0.2)

    reads = reader.fetch([(SPEC, "u1"), (OTHER, "u1")])

    assert len(session.calls) == 1
    _, parameters, timeout = session.calls[0]
    assert parameters == (SPEC.entity, "u1", sorted([prefix(SPEC), prefix(OTHER)]))
    assert timeout == 0.2
    assert reads[0].record == record("u1", index=3)
    assert reads[1] == EmbeddingRead()


def test_entities_are_separate_queries_and_results_keep_the_order_of_the_plan():
    session = FakeSession(
        {
            (SPEC.entity, "u1", prefix(SPEC)): record("u1", index=1).to_json(),
            (SPEC.entity, "u2", prefix(SPEC)): record("u2", index=2).to_json(),
        }
    )
    reader = CassandraEmbeddingReader(session, [SPEC])

    reads = reader.fetch([(SPEC, "u2"), (SPEC, "u1"), (SPEC, "u3")])

    assert len(session.calls) == 3
    assert [None if read.record is None else read.record.vector for read in reads] == [
        unit(2),
        unit(1),
        None,
    ]


def test_one_entity_twice_in_a_plan_is_one_query():
    session = FakeSession({(SPEC.entity, "u1", prefix(SPEC)): record("u1").to_json()})
    reader = CassandraEmbeddingReader(session, [SPEC])

    reads = reader.fetch([(SPEC, "u1"), (SPEC, "u1")])

    assert len(session.calls) == 1
    assert reads[0] == reads[1]
    assert reads[0].record is not None


def test_a_payload_that_does_not_decode_fails_only_its_own_read():
    session = FakeSession(
        {
            (SPEC.entity, "u1", prefix(SPEC)): record("u1").to_json(),
            (SPEC.entity, "u2", prefix(SPEC)): "not json",
        }
    )
    reader = CassandraEmbeddingReader(session, [SPEC])

    reads = reader.fetch([(SPEC, "u1"), (SPEC, "u2"), (SPEC, "u3")])

    assert reads[0].record is not None
    assert reads[1].record is None
    assert reads[1].error_type
    assert reads[2] == EmbeddingRead()


def test_a_payload_of_another_entity_is_refused():
    session = FakeSession({(SPEC.entity, "u2", prefix(SPEC)): record("u1").to_json()})
    reader = CassandraEmbeddingReader(session, [SPEC])

    read = reader.fetch([(SPEC, "u2")])[0]

    assert read.record is None
    assert read.error_type == "ValueError"


def test_a_failing_query_fails_the_whole_fetch():
    reader = CassandraEmbeddingReader(FakeSession(error=RuntimeError("node down")), [SPEC])

    with pytest.raises(RuntimeError):
        reader.fetch([(SPEC, "u1")])


def test_ping_reports_whether_the_node_answers():
    assert CassandraEmbeddingReader(FakeSession(), [SPEC]).ping() is True
    assert CassandraEmbeddingReader(FakeSession(ping_row=None), [SPEC]).ping() is False


def test_the_server_serves_a_vector_and_reports_a_failed_backend_per_entry():
    stored = {(SPEC.entity, "u1", prefix(SPEC)): record("u1", index=3).to_json()}
    server = EmbeddingServer(CassandraEmbeddingReader(FakeSession(stored), [SPEC]), [SPEC])
    failing = EmbeddingServer(
        CassandraEmbeddingReader(FakeSession(error=RuntimeError("node down")), [SPEC]), [SPEC]
    )
    ref = EmbeddingRef(SPEC.name)
    reference = T0 + timedelta(minutes=10)

    entry = server.lookup([ref], [{SPEC.entity: "u1"}], reference_time=reference).entries[0]
    failed = failing.lookup([ref], [{SPEC.entity: "u1"}], reference_time=reference).entries[0]

    assert server.supports_async is False
    assert (entry.status, entry.vector) == ("ok", unit(3))
    assert failed.status == "backend_error"
