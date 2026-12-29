"""Tests for the Cassandra backend of the embedding serving benchmark (ADR-033)."""

import importlib.util
import json
import sys
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
_spec = importlib.util.spec_from_file_location(
    "benchmark_embedding_serving_cassandra", ROOT / "scripts" / "benchmark_embedding_serving.py"
)
assert _spec is not None and _spec.loader is not None
script = importlib.util.module_from_spec(_spec)
sys.modules["benchmark_embedding_serving_cassandra"] = script
_spec.loader.exec_module(script)


class FakeSession:
    def __init__(self) -> None:
        self.executed: list[tuple[str, tuple[Any, ...]]] = []

    def prepare(self, query: str) -> str:
        return query

    def execute(self, query: str, parameters: tuple[Any, ...] = ()) -> None:
        self.executed.append((query, parameters))


def facts() -> Any:
    return script.read_facts(script.SPEC_PATH.read_text(encoding="utf-8"))


def test_the_spec_changes_only_its_online_store() -> None:
    text = script.SPEC_PATH.read_text(encoding="utf-8")
    changed = script.spec_with_store(text, "cassandra")
    assert "online: {store: cassandra, ttl: 48h}" in changed
    assert changed.replace("cassandra", "redis", 1) == text


def test_a_spec_without_an_online_store_is_refused() -> None:
    with pytest.raises(ValueError, match="online store"):
        script.spec_with_store("name: user_embedding\n", "cassandra")


def test_the_rows_hold_one_vector_per_user_under_the_prefix_of_the_store() -> None:
    rows = list(script.cassandra_rows(facts(), 8, 3))
    assert [row[1] for row in rows] == ["u1", "u2", "u3"]
    assert {row[0] for row in rows} == {"user_id"}
    assert {row[2] for row in rows} == {"v1:user_embedding"}
    assert {row[4] for row in rows} == {48 * 3600}
    assert all(script.bench.TOKEN not in row[3] and f'"{row[1]}"' in row[3] for row in rows)


def test_the_seed_writes_every_user_and_a_marker_with_the_dimension(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    written: list[tuple[str, str, str, str, int]] = []

    def fake_concurrent(
        session: Any, statement: Any, rows: Any, concurrency: int, results_generator: bool
    ) -> Any:
        for row in rows:
            written.append(row)
            yield True, None

    monkeypatch.setattr("cassandra.concurrent.execute_concurrent_with_args", fake_concurrent)
    session = FakeSession()
    script.seed_cassandra(session, "ks", facts(), 8, 3)

    assert len(written) == 3
    marker = session.executed[-1][1][3]
    assert json.loads(marker)["entities"] == 3
    assert script.seed_is_current(marker, 3, 8)
    assert not script.seed_is_current(marker, 3, 128)
    assert not script.seed_is_current(marker, 4, 8)


def test_the_redis_service_keeps_its_arguments() -> None:
    args = SimpleNamespace(backend="redis", redis_pool_size=8)
    with ExitStack() as stack:
        assert script.service_arguments(args, "dir", stack) == [
            "--embeddings-dir",
            "dir",
            "--redis-pool-size",
            "8",
        ]


def test_the_cassandra_service_gets_feature_specs_on_cassandra() -> None:
    args = SimpleNamespace(
        backend="cassandra",
        redis_pool_size=None,
        cassandra_host="127.0.0.1",
        cassandra_keyspace="ks",
    )
    with ExitStack() as stack:
        arguments = script.service_arguments(args, "dir", stack)
        specs = Path(arguments[arguments.index("--specs-dir") + 1])
        texts = [path.read_text() for path in specs.glob("*.yaml")]
        assert texts
        assert all("store: cassandra" in text for text in texts)
    assert arguments[arguments.index("--embeddings-dir") + 1] == "dir"
    assert arguments[arguments.index("--cassandra-keyspace") + 1] == "ks"
