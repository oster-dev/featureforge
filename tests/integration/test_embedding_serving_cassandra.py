"""Embedding serving on a real Cassandra (ADR-033)."""

import os
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
import yaml
from cassandra import InvalidRequest
from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
from cassandra.policies import DCAwareRoundRobinPolicy
from cassandra.query import tuple_factory

from featureforge.cassandra_embedding_reader import CassandraEmbeddingReader
from featureforge.embedding_serving import EmbeddingRef, EmbeddingServer
from featureforge.spec.embedding_model import EmbeddingSpec
from featureforge.streaming.cassandra_connection import open_session
from featureforge.streaming.cassandra_schema import TABLE, ensure_schema
from featureforge.streaming.contracts.embedding_record import EmbeddingRecord
from featureforge.streaming.embedding_cassandra_store import CassandraEmbeddingStore

pytestmark = pytest.mark.integration

SPEC_PATH = (
    Path(__file__).resolve().parents[2] / "feature_repo" / "embeddings" / "user_embedding.yaml"
)
RAW = yaml.safe_load(SPEC_PATH.read_text(encoding="utf-8"))
SPEC = EmbeddingSpec.model_validate({**RAW, "online": {"store": "cassandra", "ttl": "48h"}})
PREFIX = f"v{SPEC.version}:{SPEC.name}"
T0 = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
REF = EmbeddingRef(SPEC.name)


def unit(index, dim=8):
    return tuple(1.0 if position == index else 0.0 for position in range(dim))


def record(entity, *, minutes=0, index=0):
    return EmbeddingRecord(
        feature_name=SPEC.name,
        entity_key=SPEC.entity,
        entity_value=entity,
        model_version="2026-12",
        observation_time=T0 + timedelta(minutes=minutes),
        vector=unit(index),
    )


def host() -> str:
    return os.environ.get("FEATUREFORGE_CASSANDRA_HOST", "127.0.0.1")


@pytest.fixture(scope="module")
def session() -> Iterator:
    profile = ExecutionProfile(
        load_balancing_policy=DCAwareRoundRobinPolicy(local_dc="datacenter1")
    )
    cluster = Cluster(
        [host()],
        port=9042,
        connect_timeout=10,
        execution_profiles={EXEC_PROFILE_DEFAULT: profile},
    )
    try:
        yield cluster.connect()
    finally:
        cluster.shutdown()


@pytest.fixture(scope="module")
def tuple_session() -> Iterator:
    with open_session(host(), row_factory=tuple_factory) as opened:
        yield opened


@pytest.fixture
def keyspace(session) -> Iterator[str]:
    name = f"ff_test_{uuid4().hex[:12]}"
    ensure_schema(session, name)
    yield name
    session.execute(f"DROP KEYSPACE IF EXISTS {name}")


@pytest.fixture
def store(session, keyspace) -> CassandraEmbeddingStore:
    return CassandraEmbeddingStore(session, SPEC, keyspace=keyspace)


@pytest.fixture
def server(tuple_session, keyspace) -> EmbeddingServer:
    reader = CassandraEmbeddingReader(tuple_session, [SPEC], keyspace=keyspace, timeout=2.0)
    return EmbeddingServer(reader, [SPEC])


def lookup(server, entities, *, minutes=10):
    return server.lookup(
        [REF],
        [{SPEC.entity: entity} for entity in entities],
        reference_time=T0 + timedelta(minutes=minutes),
    )


def insert_raw(session, keyspace, entity, payload):
    session.execute(
        f"INSERT INTO {keyspace}.{TABLE} (entity_key, entity_value, feature, payload) "
        "VALUES (%s, %s, %s, %s)",
        (SPEC.entity, entity, PREFIX, payload),
    )


def test_a_written_vector_is_served_as_ok(store, server):
    store.write(record("u1", index=3))
    entry = lookup(server, ["u1"]).entries[0]

    assert entry.status == "ok"
    assert entry.vector == unit(3)
    assert entry.model_version == "2026-12"
    assert entry.age_seconds == 600.0


def test_an_unknown_entity_is_missing(server):
    assert lookup(server, ["nobody"]).entries[0].status == "missing"


def test_a_vector_older_than_the_slo_is_stale(store, server):
    store.write(record("u1"))
    entry = lookup(server, ["u1"], minutes=25 * 60).entries[0]

    assert (entry.status, entry.freshness) == ("stale", "stale")
    assert entry.vector == unit(0)


def test_several_entities_keep_the_order_of_the_request(store, server):
    store.write(record("u1", index=1))
    store.write(record("u2", index=2))
    result = lookup(server, ["u2", "nobody", "u1"])

    assert [entry.status for entry in result.entries] == ["ok", "missing", "ok"]
    assert result.entries[0].vector == unit(2)
    assert result.entries[2].vector == unit(1)


def test_a_corrupt_payload_fails_only_its_own_entry(store, server, session, keyspace):
    store.write(record("u1"))
    insert_raw(session, keyspace, "u2", "not json")
    result = lookup(server, ["u1", "u2", "u3"])

    assert [entry.status for entry in result.entries] == ["ok", "backend_error", "missing"]
    assert result.entries[1].error_type


def test_a_payload_of_another_entity_is_refused(server, session, keyspace):
    insert_raw(session, keyspace, "u2", record("u1").to_json())
    result = lookup(server, ["u2"])

    assert result.entries[0].status == "backend_error"


def test_a_missing_keyspace_fails_when_the_reader_is_built(tuple_session):
    with pytest.raises(InvalidRequest):
        CassandraEmbeddingReader(tuple_session, [SPEC], keyspace=f"ff_missing_{uuid4().hex[:12]}")
