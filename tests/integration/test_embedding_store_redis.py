"""Redis checks of the embedding store (ADR-025)."""

import os
import random
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
import yaml
from redis import Redis

from featureforge.spec.embedding_model import EmbeddingSpec
from featureforge.streaming.contracts.embedding_record import EmbeddingRecord
from featureforge.streaming.contracts.embedding_update import EmbeddingConflictError
from featureforge.streaming.embedding_store import RedisEmbeddingStore

pytestmark = pytest.mark.integration

SPEC_PATH = (
    Path(__file__).resolve().parents[2] / "feature_repo" / "embeddings" / "user_embedding.yaml"
)
RAW = yaml.safe_load(SPEC_PATH.read_text(encoding="utf-8"))
SPEC = EmbeddingSpec.model_validate(RAW)
T0 = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


def unit(index, dim=8):
    return tuple(1.0 if position == index else 0.0 for position in range(dim))


def record(entity="user_000001", *, minutes=0, index=0, version="2026-12", vector=None):
    return EmbeddingRecord(
        feature_name=SPEC.name,
        entity_key=SPEC.entity,
        entity_value=entity,
        model_version=version,
        observation_time=T0 + timedelta(minutes=minutes),
        vector=unit(index) if vector is None else vector,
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
def make_store(redis_client: Redis) -> Iterator[Callable[..., RedisEmbeddingStore]]:
    prefixes: list[str] = []

    def factory(spec=SPEC):
        prefix = f"featureforge-stream:integration:{uuid4().hex}"
        prefixes.append(prefix)
        return RedisEmbeddingStore(redis_client, spec, key_prefix=prefix)

    yield factory

    for prefix in prefixes:
        keys = list(redis_client.scan_iter(match=f"{prefix}:*"))
        if keys:
            redis_client.delete(*keys)


def test_a_record_makes_a_round_trip(make_store):
    store = make_store()
    stored = record(index=3)

    assert store.read("user_000001") is None
    assert store.write(stored) == "written"
    assert store.read("user_000001") == stored


def test_a_newer_record_replaces_an_older_one_and_an_older_one_is_stale(make_store):
    store = make_store()

    assert store.write(record(minutes=5, index=1)) == "written"
    assert store.write(record(minutes=9, index=2)) == "written"
    assert store.write(record(minutes=7, index=3)) == "stale"
    assert store.read("user_000001") == record(minutes=9, index=2)


def test_a_redelivery_is_unchanged(make_store):
    store = make_store()

    assert store.write(record(index=4)) == "written"
    assert store.write(record(index=4)) == "unchanged"


def test_two_vectors_at_one_time_are_a_conflict_and_the_stored_one_stays(make_store):
    store = make_store()
    store.write(record(index=1))

    with pytest.raises(EmbeddingConflictError):
        store.write(record(index=2))
    assert store.read("user_000001") == record(index=1)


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
def test_an_invalid_record_is_rejected_before_redis_is_touched(make_store, redis_client, bad):
    store = make_store()

    with pytest.raises(ValueError):
        store.write(bad)
    assert redis_client.exists(store.key_for("user_000001")) == 0


def test_the_store_refuses_a_spec_for_another_backend():
    cassandra = EmbeddingSpec.model_validate(
        {**RAW, "online": {"store": "cassandra", "ttl": "48h"}}
    )

    with pytest.raises(ValueError, match="cassandra"):
        RedisEmbeddingStore(Redis(), cassandra)


def test_ttl_is_set_and_only_written_updates_refresh_it(make_store, redis_client):
    store = make_store()
    key = store.key_for("user_000001")
    ttl = int(SPEC.online.ttl.total_seconds())

    assert store.write(record(minutes=5, index=1)) == "written"
    assert 0 < redis_client.ttl(key) <= ttl

    redis_client.expire(key, 100)
    assert store.write(record(minutes=5, index=1)) == "unchanged"
    assert redis_client.ttl(key) <= 100
    assert store.write(record(minutes=1, index=2)) == "stale"
    assert redis_client.ttl(key) <= 100

    assert store.write(record(minutes=9, index=3)) == "written"
    assert redis_client.ttl(key) > 100


def test_concurrent_writers_leave_the_newest_record(make_store):
    store = make_store()
    records = [record(minutes=minute, index=minute % 8) for minute in range(24)]
    random.Random(7).shuffle(records)

    with ThreadPoolExecutor(max_workers=4) as pool:
        outcomes = list(pool.map(store.write, records))

    assert set(outcomes) <= {"written", "stale"}
    assert store.read("user_000001") == record(minutes=23, index=23 % 8)
