"""Cassandra checks of the embedding store (ADR-026)."""

import os
import random
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
import yaml
from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
from cassandra.policies import DCAwareRoundRobinPolicy

from featureforge.spec.embedding_model import EmbeddingSpec
from featureforge.streaming.cassandra_schema import TABLE, ensure_schema
from featureforge.streaming.contracts.embedding_record import EmbeddingRecord
from featureforge.streaming.contracts.embedding_update import EmbeddingConflictError
from featureforge.streaming.embedding_cassandra_store import CassandraEmbeddingStore

pytestmark = pytest.mark.integration

SPEC_PATH = (
    Path(__file__).resolve().parents[2] / "feature_repo" / "embeddings" / "user_embedding.yaml"
)
RAW = yaml.safe_load(SPEC_PATH.read_text(encoding="utf-8"))
REDIS_SPEC = EmbeddingSpec.model_validate(RAW)
SPEC = EmbeddingSpec.model_validate({**RAW, "online": {"store": "cassandra", "ttl": "48h"}})
T0 = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
ENTITY = "user_000001"


def unit(index, dim=8):
    return tuple(1.0 if position == index else 0.0 for position in range(dim))


def record(entity=ENTITY, *, minutes=0, index=0, version="2026-12", vector=None):
    return EmbeddingRecord(
        feature_name=SPEC.name,
        entity_key=SPEC.entity,
        entity_value=entity,
        model_version=version,
        observation_time=T0 + timedelta(minutes=minutes),
        vector=unit(index) if vector is None else vector,
    )


@pytest.fixture(scope="module")
def session() -> Iterator:
    host = os.environ.get("FEATUREFORGE_CASSANDRA_HOST", "127.0.0.1")
    profile = ExecutionProfile(
        load_balancing_policy=DCAwareRoundRobinPolicy(local_dc="datacenter1")
    )
    cluster = Cluster(
        [host],
        port=9042,
        connect_timeout=10,
        execution_profiles={EXEC_PROFILE_DEFAULT: profile},
    )
    try:
        yield cluster.connect()
    finally:
        cluster.shutdown()


@pytest.fixture
def keyspace(session) -> Iterator[str]:
    name = f"ff_test_{uuid4().hex[:12]}"
    ensure_schema(session, name)
    yield name
    session.execute(f"DROP KEYSPACE IF EXISTS {name}")


@pytest.fixture
def store(session, keyspace) -> CassandraEmbeddingStore:
    return CassandraEmbeddingStore(session, SPEC, keyspace=keyspace)


def ttl_of(session, keyspace, entity=ENTITY):
    row = session.execute(
        f"SELECT TTL(payload) AS ttl FROM {keyspace}.{TABLE} "
        "WHERE entity_key = %s AND entity_value = %s AND feature = %s",
        (SPEC.entity, entity, f"v{SPEC.version}:{SPEC.name}"),
    ).one()
    return None if row is None else row.ttl


def test_a_record_makes_a_round_trip(store):
    stored = record(index=3)

    assert store.read(ENTITY) is None
    assert store.write(stored) == "written"
    assert store.read(ENTITY) == stored


def test_a_newer_record_replaces_an_older_one_and_an_older_one_is_stale(store):
    assert store.write(record(minutes=5, index=1)) == "written"
    assert store.write(record(minutes=9, index=2)) == "written"
    assert store.write(record(minutes=7, index=3)) == "stale"
    assert store.read(ENTITY) == record(minutes=9, index=2)


def test_a_redelivery_is_unchanged(store):
    assert store.write(record(index=4)) == "written"
    assert store.write(record(index=4)) == "unchanged"


def test_two_vectors_at_one_time_are_a_conflict_and_the_stored_one_stays(store):
    store.write(record(index=1))

    with pytest.raises(EmbeddingConflictError):
        store.write(record(index=2))
    assert store.read(ENTITY) == record(index=1)


@pytest.mark.parametrize(
    "bad",
    [
        record(vector=unit(0, dim=3)),
        record(version="2027-01"),
        record(vector=(2.0,) + (0.0,) * 7),
        record(vector=(float("nan"),) + (0.0,) * 7),
    ],
    ids=["wrong-dimension", "other-model-version", "not-unit-length", "not-finite"],
)
def test_an_invalid_record_is_rejected_before_cassandra_is_touched(store, bad):
    with pytest.raises(ValueError):
        store.write(bad)
    assert store.read(ENTITY) is None


def test_the_store_refuses_a_spec_for_another_backend():
    with pytest.raises(ValueError, match="redis"):
        CassandraEmbeddingStore(None, REDIS_SPEC)


def test_ttl_is_set_and_only_written_updates_refresh_it(session, keyspace, store):
    ttl = int(SPEC.online.ttl.total_seconds())

    assert store.write(record(minutes=5, index=1)) == "written"
    assert ttl - 2 <= ttl_of(session, keyspace) <= ttl

    time.sleep(3)
    assert store.write(record(minutes=5, index=1)) == "unchanged"
    assert store.write(record(minutes=1, index=2)) == "stale"
    assert ttl_of(session, keyspace) <= ttl - 2

    assert store.write(record(minutes=9, index=3)) == "written"
    assert ttl_of(session, keyspace) >= ttl - 1


def test_concurrent_writers_leave_the_newest_record(store):
    records = [record(minutes=minute, index=minute % 8) for minute in range(24)]
    random.Random(7).shuffle(records)

    with ThreadPoolExecutor(max_workers=4) as pool:
        outcomes = list(pool.map(store.write, records))

    assert set(outcomes) <= {"written", "stale"}
    assert store.read(ENTITY) == record(minutes=23, index=23 % 8)
