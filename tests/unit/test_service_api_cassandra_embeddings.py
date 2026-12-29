"""The service wires the embedding endpoint to Cassandra and refuses the index there (ADR-033)."""

from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from fastapi.testclient import TestClient

from featureforge.service_api import main

ROOT = Path(__file__).resolve().parents[2]
FEATURE_SPEC = ROOT / "feature_repo" / "specs" / "user_play_count_1h.yaml"
EMBEDDING_SPEC = ROOT / "feature_repo" / "embeddings" / "user_embedding.yaml"
BODY = {"embeddings": [{"name": "user_embedding"}], "entities": [{"user_id": "u1"}]}


class FakeFuture:
    def result(self):
        return []


class FakeSession:
    def prepare(self, cql):
        return SimpleNamespace(cql=cql, consistency_level=None)

    def execute_async(self, statement, parameters, timeout=None):
        return FakeFuture()


def cassandra_dirs(tmp_path):
    specs = tmp_path / "specs"
    embeddings = tmp_path / "embeddings"
    specs.mkdir()
    embeddings.mkdir()
    text = FEATURE_SPEC.read_text(encoding="utf-8")
    assert "store: redis" in text
    (specs / "play.yaml").write_text(
        text.replace("store: redis", "store: cassandra"), encoding="utf-8"
    )
    raw = yaml.safe_load(EMBEDDING_SPEC.read_text(encoding="utf-8"))
    raw["online"] = {"store": "cassandra", "ttl": "48h"}
    (embeddings / "user_embedding.yaml").write_text(yaml.safe_dump(raw), encoding="utf-8")
    return specs, embeddings


def test_the_similarity_index_is_refused_with_cassandra(tmp_path, capsys):
    specs, embeddings = cassandra_dirs(tmp_path)

    with pytest.raises(SystemExit) as stopped:
        main(["--specs-dir", str(specs), "--embeddings-dir", str(embeddings), "--embeddings-index"])

    assert stopped.value.code == 2
    assert "--embeddings-index loads the vectors from Redis only" in capsys.readouterr().err


def test_cassandra_serves_the_embedding_endpoint_from_the_same_session(tmp_path, monkeypatch):
    specs, embeddings = cassandra_dirs(tmp_path)
    apps = []

    @contextmanager
    def fake_open_session(*args, **kwargs):
        yield FakeSession()

    monkeypatch.setattr(
        "featureforge.streaming.cassandra_connection.open_session", fake_open_session
    )
    monkeypatch.setattr("uvicorn.run", lambda app, **kwargs: apps.append(app))

    main(["--specs-dir", str(specs), "--embeddings-dir", str(embeddings)])

    response = TestClient(apps[0]).post("/v1/embeddings/lookup", json=BODY)
    assert response.status_code == 200
    assert "missing" in response.text
