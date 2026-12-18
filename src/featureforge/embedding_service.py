"""Wiring of the embedding endpoint of the serving service (ADR-028)."""

from pathlib import Path

import yaml
from redis import Redis
from redis.asyncio import BlockingConnectionPool as AsyncPool
from redis.asyncio import Redis as AsyncRedis

from featureforge.embedding_serving import EmbeddingServer
from featureforge.redis_embedding_reader import RedisEmbeddingReader
from featureforge.serving_reader import DEFAULT_NAMESPACE
from featureforge.spec.embedding_model import EmbeddingSpec


def load_embedding_spec(path: Path) -> EmbeddingSpec:
    return EmbeddingSpec.model_validate(yaml.safe_load(path.read_text(encoding="utf-8")))


def build_embedding_server(
    specs_dir: Path,
    redis_url: str,
    budget_ms: float,
    *,
    namespace: str = DEFAULT_NAMESPACE,
) -> EmbeddingServer:
    """Build a server that reads the embedding specs of a directory from Redis."""
    specs = [load_embedding_spec(path) for path in sorted(specs_dir.glob("*.yaml"))]
    for spec in specs:
        if spec.online.store != "redis":
            raise ValueError(f"spec {spec.name} targets {spec.online.store}, not redis")

    timeout = budget_ms / 1000
    client = Redis.from_url(redis_url, socket_timeout=timeout, socket_connect_timeout=timeout)
    pool = AsyncPool.from_url(
        redis_url,
        max_connections=40,
        timeout=None,
        socket_timeout=timeout,
        socket_connect_timeout=timeout,
    )
    reader = RedisEmbeddingReader(
        client, specs, namespace=namespace, async_client=AsyncRedis(connection_pool=pool)
    )
    return EmbeddingServer(reader, specs)
