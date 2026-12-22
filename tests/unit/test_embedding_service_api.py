from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import yaml
from fastapi.testclient import TestClient

from featureforge.embedding_service import build_embedding_server
from featureforge.embedding_serving import EmbeddingRead, EmbeddingServer
from featureforge.feature_service import FeatureServer
from featureforge.service_api import create_app
from featureforge.service_metrics import ServiceMetrics
from featureforge.spec.embedding_model import EmbeddingSpec
from featureforge.spec.loader import load_spec
from featureforge.streaming.contracts.embedding_record import EmbeddingRecord
from featureforge.streaming.store_common import RecordRead

ROOT = Path(__file__).resolve().parents[2]
RAW = yaml.safe_load(
    (ROOT / "feature_repo" / "embeddings" / "user_embedding.yaml").read_text(encoding="utf-8")
)
USER = EmbeddingSpec.model_validate(RAW)
PLAY = load_spec(ROOT / "feature_repo" / "specs" / "user_play_count_1h.yaml")
REF = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
BODY = {
    "embeddings": [{"name": "user_embedding"}],
    "entities": [{"user_id": "u1"}],
    "reference_time": REF.isoformat(),
}


def unit(index, dim=8):
    return tuple(1.0 if position == index else 0.0 for position in range(dim))


def fresh(entity="u1", index=2):
    return EmbeddingRead(
        record=EmbeddingRecord(
            feature_name=USER.name,
            entity_key=USER.entity,
            entity_value=entity,
            model_version="2026-12",
            observation_time=REF - timedelta(minutes=10),
            vector=unit(index),
        )
    )


class FeatureReader:
    def fetch(self, plan):
        return [RecordRead() for _ in plan]

    def ping(self):
        return True


class EmbeddingFake:
    def __init__(self, reads=None, *, use_async=False, alive=True, error=None):
        self.reads = reads or {}
        self.has_async = use_async
        self.alive = alive
        self.error = error

    def fetch(self, plan):
        if self.error is not None:
            raise self.error
        return [self.reads.get(value, EmbeddingRead()) for _, value in plan]

    async def fetch_async(self, plan):
        return self.fetch(plan)

    def ping(self):
        return self.alive


def make_app(fake, *, with_embeddings=True):
    metrics = ServiceMetrics()
    features = FeatureServer(FeatureReader(), [PLAY])
    embeddings = EmbeddingServer(fake, [USER]) if with_embeddings else None
    return create_app(features, metrics, embeddings=embeddings)


def test_a_vector_is_served_over_http():
    with TestClient(make_app(EmbeddingFake({"u1": fresh()}))) as client:
        response = client.post("/v1/embeddings/lookup", json=BODY)

    entry = response.json()["entries"][0]
    assert response.status_code == 200
    assert entry["status"] == "ok"
    assert entry["vector"] == list(unit(2))
    assert entry["model_version"] == "2026-12"
    assert entry["entity"] == {"user_id": "u1"}


def test_the_read_on_the_event_loop_returns_the_same_entries_as_the_worker_thread():
    bodies = {}
    for use_async in (False, True):
        fake = EmbeddingFake({"u1": fresh()}, use_async=use_async)
        with TestClient(make_app(fake)) as client:
            bodies[use_async] = client.post("/v1/embeddings/lookup", json=BODY).json()["entries"]

    assert bodies[False] == bodies[True]
    assert bodies[True][0]["status"] == "ok"


def test_a_malformed_request_answers_422_and_is_counted():
    body = {**BODY, "embeddings": [{"name": "nope"}]}
    with TestClient(make_app(EmbeddingFake())) as client:
        response = client.post("/v1/embeddings/lookup", json=body)
        metrics = client.get("/metrics").text

    assert response.status_code == 422
    assert "unknown embedding" in response.json()["detail"]
    assert 'featureforge_embedding_requests_total{outcome="request_error"} 1.0' in metrics


def test_a_field_that_the_body_does_not_know_is_refused():
    with TestClient(make_app(EmbeddingFake())) as client:
        response = client.post("/v1/embeddings/lookup", json={**BODY, "surprise": 1})

    assert response.status_code == 422


def test_a_backend_failure_answers_200_with_backend_error_entries():
    fake = EmbeddingFake(error=RuntimeError("secret detail"))
    with TestClient(make_app(fake)) as client:
        response = client.post("/v1/embeddings/lookup", json=BODY)
        metrics = client.get("/metrics").text

    entry = response.json()["entries"][0]
    assert response.status_code == 200
    assert (entry["status"], entry["error_type"]) == ("backend_error", "RuntimeError")
    assert "secret" not in response.text
    assert (
        'featureforge_embedding_entries_total{backend="redis",status="backend_error"} 1.0'
        in metrics
    )


def test_embedding_metrics_are_counted_apart_from_the_feature_metrics():
    with TestClient(make_app(EmbeddingFake({"u1": fresh()}))) as client:
        response = client.post("/v1/embeddings/lookup", json=BODY)
        metrics = client.get("/metrics").text

    assert response.status_code == 200, response.text
    assert response.json()["entries"][0]["status"] == "ok", response.text
    assert 'featureforge_embedding_entries_total{backend="redis",status="ok"} 1.0' in metrics
    assert 'featureforge_embedding_requests_total{outcome="ok"} 1.0' in metrics
    assert 'featureforge_lookup_requests_total{outcome="ok"} 0.0' in metrics


@pytest.mark.parametrize(("alive", "code"), [(True, 200), (False, 503)])
def test_readiness_follows_the_embedding_server(alive, code):
    with TestClient(make_app(EmbeddingFake(alive=alive))) as client:
        assert client.get("/readyz").status_code == code


def test_the_route_does_not_exist_without_an_embedding_server():
    with TestClient(make_app(EmbeddingFake(), with_embeddings=False)) as client:
        assert client.post("/v1/embeddings/lookup", json=BODY).status_code == 404


def test_the_feature_route_is_unchanged_next_to_the_embedding_route():
    body = {"features": [{"name": "user_play_count_1h"}], "entities": [{"user_id": "u1"}]}
    with TestClient(make_app(EmbeddingFake())) as client:
        response = client.post("/v1/features/lookup", json=body)

    assert response.status_code == 200
    assert response.json()["entries"][0]["status"] == "missing"


def test_the_builder_refuses_a_spec_for_another_backend(tmp_path):
    raw = {**RAW, "online": {"store": "cassandra", "ttl": "48h"}}
    (tmp_path / "user_embedding.yaml").write_text(yaml.safe_dump(raw), encoding="utf-8")

    with pytest.raises(ValueError, match="cassandra"):
        build_embedding_server(tmp_path, "redis://127.0.0.1:6379/0", 50.0)


def test_the_pool_size_reaches_the_connection_pool(tmp_path, monkeypatch):
    import featureforge.embedding_service as service

    (tmp_path / "user_embedding.yaml").write_text(yaml.safe_dump(RAW), encoding="utf-8")
    seen = []
    real = service.ObservedPool.from_url

    def spy(url, **kwargs):
        seen.append(kwargs["max_connections"])
        return real(url, **kwargs)

    monkeypatch.setattr(service.ObservedPool, "from_url", spy)
    build_embedding_server(tmp_path, "redis://127.0.0.1:6379/0", 50.0)
    build_embedding_server(tmp_path, "redis://127.0.0.1:6379/0", 50.0, pool_size=200)
    assert seen == [40, 200]


def test_a_pool_size_below_one_is_refused(tmp_path):
    (tmp_path / "user_embedding.yaml").write_text(yaml.safe_dump(RAW), encoding="utf-8")

    with pytest.raises(ValueError, match="pool_size"):
        build_embedding_server(tmp_path, "redis://127.0.0.1:6379/0", 50.0, pool_size=0)
