"""Tests of the similarity search endpoint of the serving service (ADR-032)."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import yaml
from fastapi.testclient import TestClient

from featureforge.embedding_index import MAX_K, EmbeddingIndex
from featureforge.embedding_search import EmbeddingSearch, LoadedIndex
from featureforge.feature_service import FeatureServer
from featureforge.service_api import create_app
from featureforge.service_metrics import ServiceMetrics
from featureforge.spec.embedding_model import EmbeddingSpec
from featureforge.spec.loader import load_spec
from featureforge.streaming.store_common import RecordRead

ROOT = Path(__file__).resolve().parents[2]
SPEC = EmbeddingSpec.model_validate(
    yaml.safe_load(
        (ROOT / "feature_repo" / "embeddings" / "user_embedding.yaml").read_text(encoding="utf-8")
    )
)
PLAY = load_spec(ROOT / "feature_repo" / "specs" / "user_play_count_1h.yaml")
NOW = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
DIM = SPEC.embedding.dim
URL = "/v1/embeddings/search"


def unit(position):
    return tuple(1.0 if index == position else 0.0 for index in range(DIM))


def slanted():
    return (0.6, 0.8, *([0.0] * (DIM - 2)))


class FeatureReader:
    def fetch(self, plan):
        return [RecordRead() for _ in plan]

    def ping(self):
        return True


def loaded():
    index = EmbeddingIndex(["u1", "u2", "u3"], [unit(0), unit(1), slanted()], dimension=DIM)
    return LoadedIndex(
        spec=SPEC,
        index=index,
        built_at=NOW - timedelta(seconds=90),
        skipped=0,
        load_seconds=0.1,
    )


def make_client(*, with_search=True):
    metrics = ServiceMetrics()
    item = loaded()
    search = EmbeddingSearch([item]) if with_search else None
    app = create_app(FeatureServer(FeatureReader(), [PLAY]), metrics, embedding_search=search)
    return TestClient(app), metrics, item


def body(**changes):
    base = {
        "embedding": {"name": SPEC.name},
        "query": {"vector": list(unit(0))},
        "k": 2,
        "reference_time": NOW.isoformat(),
    }
    return base | changes


def test_a_search_by_vector_answers_with_the_best_hits_and_the_index():
    client, _, _ = make_client()

    response = client.post(URL, json=body())

    assert response.status_code == 200
    answer = response.json()
    assert [hit["entity"][SPEC.entity] for hit in answer["hits"]] == ["u1", "u3"]
    assert answer["hits"][0]["score"] == 1.0
    assert (answer["metric"], answer["k"]) == ("cosine", 2)
    assert answer["index"]["size"] == 3
    assert answer["index"]["age_seconds"] == 90.0


def test_a_search_by_entity_leaves_the_entity_out():
    client, _, _ = make_client()

    response = client.post(URL, json=body(query={"entity": {SPEC.entity: "u1"}}, k=5))

    assert [hit["entity"][SPEC.entity] for hit in response.json()["hits"]] == ["u3", "u2"]


def test_the_dot_product_can_be_asked_for():
    client, _, _ = make_client()

    response = client.post(
        URL, json=body(query={"vector": [2.0, *([0.0] * (DIM - 1))]}, metric="dot")
    )

    hits = response.json()["hits"]
    assert hits[0]["score"] == 2.0
    assert hits[1]["score"] == pytest.approx(1.2, rel=1e-6)


@pytest.mark.parametrize(
    "changes",
    [
        {"embedding": {"name": "nope"}},
        {"embedding": {"name": SPEC.name, "version": 99}},
        {"metric": "euclid"},
        {"query": {}},
        {"query": {"vector": [1.0]}},
        {"query": {"vector": list(unit(0)), "entity": {SPEC.entity: "u1"}}},
        {"query": {"entity": {SPEC.entity: "nobody"}}},
    ],
)
def test_a_refused_request_answers_422_and_is_counted(changes):
    client, _, _ = make_client()

    response = client.post(URL, json=body(**changes))

    assert response.status_code == 422
    assert "detail" in response.json()
    text = client.get("/metrics").text
    assert 'featureforge_embedding_search_requests_total{outcome="request_error"} 1.0' in text


def test_a_body_outside_the_schema_is_refused():
    client, _, _ = make_client()

    assert client.post(URL, json=body(k=0)).status_code == 422
    assert client.post(URL, json=body(k=MAX_K + 1)).status_code == 422
    assert client.post(URL, json=body(extra=1)).status_code == 422


def test_the_search_and_the_index_are_exported_as_metrics():
    client, metrics, item = make_client()
    metrics.set_embedding_index(item)

    client.post(URL, json=body())

    text = client.get("/metrics").text
    assert 'featureforge_embedding_search_requests_total{outcome="ok"} 1.0' in text
    assert "featureforge_embedding_search_duration_seconds_count 1.0" in text
    labels = f'embedding="{SPEC.name}",version="{SPEC.version}"'
    assert f"featureforge_embedding_index_vectors{{{labels}}} 3.0" in text
    assert f"featureforge_embedding_index_built_timestamp_seconds{{{labels}}} " in text


def test_without_an_index_the_endpoint_does_not_exist():
    client, _, _ = make_client(with_search=False)

    assert client.post(URL, json=body()).status_code == 404
