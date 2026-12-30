"""Limits and failure visibility of the serving service (ADR-016)."""

import asyncio
import json
import logging
import threading
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient

from featureforge import error_log, service_api
from featureforge.embedding_index import EmbeddingIndex
from featureforge.embedding_search import EmbeddingSearch, LoadedIndex
from featureforge.embedding_serving import EmbeddingRead, EmbeddingRef, EmbeddingServer
from featureforge.feature_service import FeatureRef, FeatureServer
from featureforge.service_api import create_app
from featureforge.service_metrics import ServiceMetrics
from featureforge.spec.embedding_model import EmbeddingSpec
from featureforge.spec.loader import load_spec
from featureforge.spec.model import Fallback, FallbackPolicy
from featureforge.streaming.store_common import RecordRead

ROOT = Path(__file__).resolve().parents[2]
EMBEDDING = EmbeddingSpec.model_validate(
    yaml.safe_load(
        (ROOT / "feature_repo" / "embeddings" / "user_embedding.yaml").read_text(encoding="utf-8")
    )
)
PLAY = load_spec(ROOT / "feature_repo" / "specs" / "user_play_count_1h.yaml")
NOW = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
DIM = EMBEDDING.embedding.dim
LOOKUP = "/v1/features/lookup"
SEARCH = "/v1/embeddings/search"


class Reader:
    """Answers nothing, after an optional wait, or raises."""

    def __init__(self, error: Exception | None = None) -> None:
        self.error = error
        self.gate: threading.Event | None = None

    def fetch(self, plan: list[Any]) -> list[RecordRead]:
        if self.gate is not None:
            self.gate.wait(10)
        if self.error is not None:
            raise self.error
        return [RecordRead() for _ in plan]

    def ping(self) -> bool:
        return True


class SlowAsyncReader(Reader):
    async_enabled = True

    async def fetch_async(self, plan: list[Any]) -> list[RecordRead]:
        await asyncio.sleep(5)
        return [RecordRead() for _ in plan]


class SlowAsyncEmbeddingReader(SlowAsyncReader):
    async def fetch_async(self, plan: list[Any]) -> list[EmbeddingRead]:  # type: ignore[override]
        await asyncio.sleep(5)
        return []


def unit(position: int, value: float = 1.0) -> tuple[float, ...]:
    return tuple(value if index == position else 0.0 for index in range(DIM))


def search_index() -> EmbeddingSearch:
    index = EmbeddingIndex(["e1", "e2"], [unit(0), unit(1)], dimension=DIM)
    return EmbeddingSearch(
        [LoadedIndex(spec=EMBEDDING, index=index, built_at=NOW, skipped=0, load_seconds=0.1)]
    )


def make_client(
    reader: Reader | None = None,
    *,
    spec: Any = PLAY,
    **kwargs: Any,
) -> tuple[TestClient, ServiceMetrics]:
    metrics = ServiceMetrics()
    app = create_app(
        FeatureServer(reader or Reader(), [spec]),
        metrics,
        embeddings=EmbeddingServer(Reader(), [EMBEDDING]),  # type: ignore[arg-type]
        embedding_search=search_index(),
        **kwargs,
    )
    return TestClient(app, raise_server_exceptions=False), metrics


def lookup_body(value: str = "user_000001", **changes: Any) -> dict[str, Any]:
    return {"features": [{"name": PLAY.name}], "entities": [{PLAY.keys[0]: value}]} | changes


def search_body(**changes: Any) -> dict[str, Any]:
    body = {"embedding": {"name": EMBEDDING.name}, "query": {"vector": list(unit(0))}, "k": 2}
    return body | changes


def sample(metrics: ServiceMetrics, name: str, **labels: str) -> float:
    return metrics.registry.get_sample_value(name, labels) or 0.0


@pytest.mark.parametrize("chunked", [False, True])
def test_a_body_above_the_limit_is_refused_before_it_is_parsed(chunked: bool) -> None:
    client, _ = make_client(max_body_bytes=1000)
    content: Any = b"x" * 1001
    if chunked:
        content = iter([b"x" * 600, b"x" * 600])

    response = client.post(LOOKUP, content=content, headers={"content-type": "application/json"})

    assert response.status_code == 413


def test_a_body_below_the_limit_is_read() -> None:
    client, _ = make_client(max_body_bytes=1000)

    assert client.post(LOOKUP, json=lookup_body()).status_code == 200


def test_a_validation_error_does_not_send_the_input_back() -> None:
    client, _ = make_client()

    response = client.post(LOOKUP, json=lookup_body(unknown="y" * 100_000))

    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"] == ["body", "unknown"]
    assert len(response.content) < 1000


# written as JSON text, because a lone surrogate only travels as an escape
@pytest.mark.parametrize("value", ["u" * 257, r"\ud800"], ids=["too_long", "surrogate"])
@pytest.mark.parametrize(
    ("url", "key", "ref"),
    [
        (LOOKUP, PLAY.keys[0], {"features": [{"name": PLAY.name}]}),
        ("/v1/embeddings/lookup", EMBEDDING.entity, {"embeddings": [{"name": EMBEDDING.name}]}),
    ],
)
def test_an_unusable_entity_value_is_a_request_error(
    value: str, url: str, key: str, ref: dict[str, Any]
) -> None:
    client, _ = make_client()
    content = json.dumps(ref | {"entities": [{key: "VALUE"}]}).replace("VALUE", value)

    response = client.post(url, content=content, headers={"content-type": "application/json"})

    assert response.status_code == 422


@pytest.mark.parametrize("moment", ["0001-01-01T00:00:00+01:00", "9999-12-31T23:59:59-01:00"])
@pytest.mark.parametrize(
    ("url", "body"),
    [
        (LOOKUP, lookup_body()),
        (
            "/v1/embeddings/lookup",
            {"embeddings": [{"name": EMBEDDING.name}], "entities": [{EMBEDDING.entity: "e1"}]},
        ),
        (SEARCH, search_body()),
    ],
)
def test_a_reference_time_outside_the_range_is_a_request_error(
    moment: str, url: str, body: dict[str, Any]
) -> None:
    client, _ = make_client()

    response = client.post(url, json=body | {"reference_time": moment})

    assert response.status_code == 422
    assert "reference_time" in response.json()["detail"]


def test_an_unhandled_error_is_counted(monkeypatch: pytest.MonkeyPatch) -> None:
    client, metrics = make_client()
    monkeypatch.setattr(metrics, "record_lookup", lambda *_: 1 / 0)

    assert client.post(LOOKUP, json=lookup_body()).status_code == 500

    assert sample(metrics, "featureforge_internal_errors_total") == 1.0


def busy_app(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[Any, ServiceMetrics, threading.Event]:
    """An app whose only lookup thread and only search thread block until the gate opens."""
    monkeypatch.setattr(service_api, "LOOKUP_THREADS", 1)
    monkeypatch.setattr(service_api, "SEARCH_THREADS", 1)
    monkeypatch.setattr(service_api, "SEARCH_QUEUE", 1)
    gate = threading.Event()
    reader = Reader()
    reader.gate = gate
    searcher = search_index()
    search = searcher.search

    def blocked_search(*args: Any, **kwargs: Any) -> Any:
        gate.wait(10)
        return search(*args, **kwargs)

    monkeypatch.setattr(searcher, "search", blocked_search)
    metrics = ServiceMetrics()
    app = create_app(FeatureServer(reader, [PLAY]), metrics, embedding_search=searcher)
    return app, metrics, gate


@pytest.fixture
def opened() -> Iterator[list[threading.Event]]:
    gates: list[threading.Event] = []
    yield gates
    for gate in gates:
        gate.set()


def test_probes_and_metrics_answer_while_every_lookup_thread_is_busy(
    monkeypatch: pytest.MonkeyPatch, opened: list[threading.Event]
) -> None:
    app, _, gate = busy_app(monkeypatch)
    opened.append(gate)

    with TestClient(app) as client:
        lookups = [
            threading.Thread(target=client.post, args=(LOOKUP,), kwargs={"json": lookup_body()})
            for _ in range(45)
        ]
        for thread in lookups:
            thread.start()
        time.sleep(0.3)
        started = time.perf_counter()
        codes = [client.get(path).status_code for path in ("/healthz", "/readyz", "/metrics")]
        elapsed = time.perf_counter() - started
        gate.set()
        for thread in lookups:
            thread.join()

    assert codes == [200, 200, 200]
    assert elapsed < 2


def test_a_search_beyond_the_queue_is_refused(
    monkeypatch: pytest.MonkeyPatch, opened: list[threading.Event]
) -> None:
    app, metrics, gate = busy_app(monkeypatch)
    opened.append(gate)

    with TestClient(app) as client:
        waiting = [
            threading.Thread(target=client.post, args=(SEARCH,), kwargs={"json": search_body()})
            for _ in range(2)
        ]
        for thread in waiting:
            thread.start()
            time.sleep(0.3)
        response = client.post(SEARCH, json=search_body())
        gate.set()
        for thread in waiting:
            thread.join()

    assert response.status_code == 503
    name = "featureforge_embedding_search_requests_total"
    assert sample(metrics, name, outcome="overload") == 1.0


def test_a_request_of_the_fail_policy_still_counts_its_entries_and_errors() -> None:
    online = PLAY.online.model_copy(update={"fallback": Fallback(policy=FallbackPolicy.FAIL)})
    strict = PLAY.model_copy(update={"online": online})
    client, metrics = make_client(Reader(error=ConnectionError("down")), spec=strict)

    assert client.post(LOOKUP, json=lookup_body()).status_code == 503

    assert sample(metrics, "featureforge_lookup_requests_total", outcome="fail_policy") == 1.0
    assert (
        sample(
            metrics, "featureforge_lookup_entries_total", backend="redis", status="backend_error"
        )
        == 1.0
    )
    assert sample(metrics, "featureforge_lookup_duration_seconds_count", backend="redis") == 1.0
    assert (
        sample(
            metrics,
            "featureforge_backend_errors_total",
            endpoint="features",
            error_type="ConnectionError",
        )
        == 1.0
    )


def test_an_async_read_ends_at_the_deadline_with_an_error_per_entry() -> None:
    server = FeatureServer(SlowAsyncReader(), [PLAY], deadline_seconds=0.05)

    started = time.perf_counter()
    result = asyncio.run(
        server.lookup_async([FeatureRef(PLAY.name)], [{PLAY.keys[0]: "a"}, {PLAY.keys[0]: "b"}])
    )

    assert time.perf_counter() - started < 2
    assert [(entry.status, entry.error_type) for entry in result.entries] == [
        ("backend_error", "TimeoutError")
    ] * 2


def test_an_async_embedding_read_ends_at_the_deadline() -> None:
    server = EmbeddingServer(
        SlowAsyncEmbeddingReader(),  # type: ignore[arg-type]
        [EMBEDDING],
        deadline_seconds=0.05,
    )

    started = time.perf_counter()
    result = asyncio.run(
        server.lookup_async([EmbeddingRef(EMBEDDING.name)], [{EMBEDDING.entity: "a"}])
    )

    assert time.perf_counter() - started < 2
    assert result.entries[0].error_type == "TimeoutError"


def test_a_read_that_would_start_after_the_deadline_is_not_made() -> None:
    server = FeatureServer(Reader(), [PLAY])

    result = server.lookup(
        [FeatureRef(PLAY.name)],
        [{PLAY.keys[0]: "a"}],
        start_before=time.perf_counter() - 1,
    )

    assert result.entries[0].error_type == "TimeoutError"


def test_a_backend_error_is_logged_once_per_interval(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(error_log, "_seen", {})
    server = FeatureServer(Reader(error=ConnectionError("store is down")), [PLAY])

    with caplog.at_level(logging.ERROR):
        for _ in range(5):
            server.lookup([FeatureRef(PLAY.name)], [{PLAY.keys[0]: "a"}])
        monkeypatch.setattr(error_log, "INTERVAL_SECONDS", 0.0)
        server.lookup([FeatureRef(PLAY.name)], [{PLAY.keys[0]: "a"}])

    records = [r for r in caplog.records if r.name == "featureforge.feature_service"]
    assert [r.getMessage() for r in records] == [
        "feature read failed with ConnectionError (0 more since the last line)",
        "feature read failed with ConnectionError (4 more since the last line)",
    ]
    assert records[0].exc_info is not None


def test_the_default_deadline_of_the_redis_server_is_its_budget() -> None:
    specs = ROOT / "feature_repo" / "specs"

    default = service_api.build_server(specs, "redis://localhost:1/0", 50.0)
    chosen = service_api.build_server(specs, "redis://localhost:1/0", 50.0, deadline_ms=200.0)

    assert default.deadline_seconds == 0.05
    assert chosen.deadline_seconds == 0.2
