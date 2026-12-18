"""Embedding serving on a real Redis (ADR-027)."""

import os
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
import yaml
from redis import Redis

from featureforge.embedding_serving import EmbeddingRef, EmbeddingServer
from featureforge.spec.embedding_model import EmbeddingSpec
from featureforge.streaming.contracts.embedding_record import EmbeddingRecord
from featureforge.streaming.embedding_store import RedisEmbeddingStore

pytestmark = pytest.mark.integration

SPEC_PATH = (
    Path(__file__).resolve().parents[2] / "feature_repo" / "embeddings" / "user_embedding.yaml"
)
SPEC = EmbeddingSpec.model_validate(yaml.safe_load(SPEC_PATH.read_text(encoding="utf-8")))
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


@pytest.fixture
def redis_client() -> Iterator[Redis]:
    url = os.environ.get("FEATUREFORGE_REDIS_URL", "redis://127.0.0.1:6379/0")
    with Redis.from_url(
        url,
        decode_responses=True,
        socket_connect_timeout=3,
        socket_timeout=3,
    ) as client:
        assert client.ping() is True
        yield client


@pytest.fixture
def namespace(redis_client: Redis) -> Iterator[str]:
    name = f"featureforge-stream:integration:{uuid4().hex}"
    yield name
    keys = list(redis_client.scan_iter(match=f"{name}:*"))
    if keys:
        redis_client.delete(*keys)


@pytest.fixture
def store(redis_client, namespace) -> RedisEmbeddingStore:
    prefix = f"{namespace}:v{SPEC.version}:{SPEC.name}"
    return RedisEmbeddingStore(redis_client, SPEC, key_prefix=prefix)


@pytest.fixture
def server(redis_client, namespace) -> EmbeddingServer:
    return EmbeddingServer.for_redis(redis_client, [SPEC], namespace=namespace)


def lookup(server, entities, *, minutes=10):
    return server.lookup(
        [REF],
        [{"user_id": entity} for entity in entities],
        reference_time=T0 + timedelta(minutes=minutes),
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


def test_a_corrupt_payload_fails_only_its_own_entry(store, server, redis_client):
    store.write(record("u1"))
    redis_client.set(store.key_for("u2"), "not json")
    result = lookup(server, ["u1", "u2", "u3"])

    assert [entry.status for entry in result.entries] == ["ok", "backend_error", "missing"]
    assert result.entries[1].error_type


def test_a_payload_of_another_entity_is_refused(store, server, redis_client):
    store.write(record("u1"))
    redis_client.set(store.key_for("u2"), redis_client.get(store.key_for("u1")))
    result = lookup(server, ["u2"])

    assert result.entries[0].status == "backend_error"
    assert result.entries[0].error_type == "ValueError"


def test_an_unreachable_redis_gives_backend_error_for_every_entry():
    dead = Redis(host="127.0.0.1", port=1, socket_connect_timeout=0.5, socket_timeout=0.5)
    result = lookup(EmbeddingServer.for_redis(dead, [SPEC]), ["u1", "u2"])

    assert [entry.status for entry in result.entries] == ["backend_error"] * 2
    assert {entry.error_type for entry in result.entries} == {"ConnectionError"}


def test_ping_reaches_redis(server):
    assert server.ping() is True
