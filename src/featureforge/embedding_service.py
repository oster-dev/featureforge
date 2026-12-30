"""Wiring of the embedding endpoint of the serving service (ADR-028)."""

from pathlib import Path
from typing import Any

import yaml
from redis import Redis
from redis.asyncio import Redis as AsyncRedis

from featureforge.embedding_serving import EmbeddingServer
from featureforge.observed_pool import ObservedPool, PoolObserver
from featureforge.redis_embedding_reader import RedisEmbeddingReader
from featureforge.serving_reader import DEFAULT_NAMESPACE
from featureforge.spec.embedding_model import EmbeddingSpec


def load_embedding_spec(path: Path) -> EmbeddingSpec:
    return EmbeddingSpec.model_validate(yaml.safe_load(path.read_text(encoding="utf-8")))


DEFAULT_POOL_SIZE = 40


def build_embedding_server(
    specs_dir: Path,
    redis_url: str,
    budget_ms: float,
    *,
    namespace: str = DEFAULT_NAMESPACE,
    pool_size: int | None = None,
    deadline_ms: float | None = None,
    observer: PoolObserver | None = None,
) -> EmbeddingServer:
    """Build a server that reads the embedding specs of a directory from Redis.

    A lookup waits for one of ``pool_size`` connections (default 40) until its deadline,
    which is ``deadline_ms`` and by default the budget.
    """
    size = DEFAULT_POOL_SIZE if pool_size is None else pool_size
    if size < 1:
        raise ValueError(f"pool_size must be at least 1, got {size}")
    specs = [load_embedding_spec(path) for path in sorted(specs_dir.glob("*.yaml"))]
    for spec in specs:
        if spec.online.store != "redis":
            raise ValueError(f"spec {spec.name} targets {spec.online.store}, not redis")

    timeout = budget_ms / 1000
    client = Redis.from_url(redis_url, socket_timeout=timeout, socket_connect_timeout=timeout)
    pool = ObservedPool.from_url(
        redis_url,
        max_connections=size,
        timeout=None,
        socket_timeout=timeout,
        socket_connect_timeout=timeout,
    )
    pool.observer = observer
    reader = RedisEmbeddingReader(
        client, specs, namespace=namespace, async_client=AsyncRedis(connection_pool=pool)
    )
    deadline = budget_ms if deadline_ms is None else deadline_ms
    return EmbeddingServer(reader, specs, deadline_seconds=deadline / 1000)


def build_cassandra_embedding_server(
    specs_dir: Path,
    session: Any,
    budget_ms: float,
    *,
    keyspace: str | None = None,
) -> EmbeddingServer:
    """Build a server that reads the embedding specs of a directory from Cassandra.

    The caller owns the session, which must open with `tuple_factory`. The budget of a
    lookup is the timeout of each query. A spec that names another store is refused.
    """
    from featureforge.cassandra_embedding_reader import CassandraEmbeddingReader
    from featureforge.streaming.cassandra_schema import DEFAULT_KEYSPACE

    specs = [load_embedding_spec(path) for path in sorted(specs_dir.glob("*.yaml"))]
    reader = CassandraEmbeddingReader(
        session,
        specs,
        keyspace=DEFAULT_KEYSPACE if keyspace is None else keyspace,
        timeout=budget_ms / 1000,
    )
    return EmbeddingServer(reader, specs, deadline_seconds=budget_ms / 1000)
