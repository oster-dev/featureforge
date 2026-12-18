"""The embedding endpoint of the service on a real Redis (ADR-028)."""

import os
import shutil
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
import yaml
from fastapi.testclient import TestClient
from redis import Redis

from featureforge.embedding_service import build_embedding_server
from featureforge.feature_service import FeatureServer
from featureforge.service_api import create_app
from featureforge.service_metrics import ServiceMetrics
from featureforge.spec.embedding_model import EmbeddingSpec
from featureforge.spec.loader import load_spec
from featureforge.streaming.contracts.embedding_record import EmbeddingRecord
from featureforge.streaming.embedding_store import RedisEmbeddingStore

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[2]
SPEC_PATH = ROOT / "feature_repo" / "embeddings" / "user_embedding.yaml"
SPEC = EmbeddingSpec.model_validate(yaml.safe_load(SPEC_PATH.read_text(encoding="utf-8")))
PLAY = load_spec(ROOT / "feature_repo" / "specs" / "user_play_count_1h.yaml")
REDIS_URL = os.environ.get("FEATUREFORGE_REDIS_URL", "redis://127.0.0.1:6379/0")
T0 = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


def unit(index, dim=8):
    return tuple(1.0 if position == index else 0.0 for position in range(dim))


def record(entity, *, index=0):
    return EmbeddingRecord(
        feature_name=SPEC.name,
        entity_key=SPEC.entity,
        entity_value=entity,
        model_version="2026-12",
        observation_time=T0,
        vector=unit(index),
    )


def body(entities, *, minutes=10):
    return {
        "embeddings": [{"name": SPEC.name}],
        "entities": [{"user_id": entity} for entity in entities],
        "reference_time": (T0 + timedelta(minutes=minutes)).isoformat(),
    }


@pytest.fixture
def redis_client() -> Iterator[Redis]:
    with Redis.from_url(
        REDIS_URL,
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
def specs_dir(tmp_path: Path) -> Path:
    shutil.copy(SPEC_PATH, tmp_path / "user_embedding.yaml")
    return tmp_path


@pytest.fixture
def store(redis_client, namespace) -> RedisEmbeddingStore:
    prefix = f"{namespace}:v{SPEC.version}:{SPEC.name}"
    return RedisEmbeddingStore(redis_client, SPEC, key_prefix=prefix)


@pytest.fixture
def client(redis_client, namespace, specs_dir) -> Iterator[TestClient]:
    features = FeatureServer.for_redis(redis_client, [PLAY])
    embeddings = build_embedding_server(specs_dir, REDIS_URL, 500.0, namespace=namespace)
    assert embeddings.supports_async is True
    with TestClient(create_app(features, ServiceMetrics(), embeddings=embeddings)) as test_client:
        yield test_client


def test_the_service_answers_ok_stale_and_missing_over_http(client, store):
    store.write(record("u1", index=3))

    fresh = client.post("/v1/embeddings/lookup", json=body(["u1", "nobody"])).json()
    stale = client.post("/v1/embeddings/lookup", json=body(["u1"], minutes=25 * 60)).json()

    assert [entry["status"] for entry in fresh["entries"]] == ["ok", "missing"]
    assert fresh["entries"][0]["vector"] == list(unit(3))
    assert fresh["entries"][1]["vector"] is None
    assert (stale["entries"][0]["status"], stale["entries"][0]["freshness"]) == ("stale", "stale")
    assert stale["entries"][0]["vector"] == list(unit(3))


def test_a_corrupt_payload_fails_only_its_own_entry(client, store, redis_client):
    store.write(record("u1"))
    redis_client.set(store.key_for("u2"), "not json")

    entries = client.post("/v1/embeddings/lookup", json=body(["u1", "u2"])).json()["entries"]

    assert [entry["status"] for entry in entries] == ["ok", "backend_error"]


def test_the_readiness_check_reaches_redis(client):
    assert client.get("/readyz").status_code == 200


def test_an_unreachable_redis_gives_backend_error_over_http(redis_client, specs_dir):
    features = FeatureServer.for_redis(redis_client, [PLAY])
    dead = build_embedding_server(specs_dir, "redis://127.0.0.1:1/0", 500.0)

    with TestClient(create_app(features, ServiceMetrics(), embeddings=dead)) as client:
        response = client.post("/v1/embeddings/lookup", json=body(["u1", "u2"]))
        ready = client.get("/readyz")

    entries = response.json()["entries"]
    assert response.status_code == 200
    assert [entry["status"] for entry in entries] == ["backend_error"] * 2
    assert {entry["error_type"] for entry in entries} == {"ConnectionError"}
    assert ready.status_code == 503
