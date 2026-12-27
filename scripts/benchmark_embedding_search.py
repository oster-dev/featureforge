"""Latency and memory of the exact similarity search over the vectors of one embedding.

One run measures one size in its own process, so that its peak memory belongs to that size.
The search runs in the process, without the service around it. With --redis-url the run seeds
the vectors into Redis, measures the load of the index from there and removes its keys (ADR-032).
"""

from __future__ import annotations

import argparse
import json
import math
import os
import platform
import resource
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import numpy as np

from featureforge.embedding_index import EmbeddingIndex

NAMESPACE = "bench-embedding-search"
ROOT = Path(__file__).resolve().parents[1]
SPEC_PATH = ROOT / "feature_repo" / "embeddings" / "user_embedding.yaml"
MAX_REDIS_NUMBERS = 20_000_000
SEED_BATCH = 1000


def rss_peak_mb() -> float:
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return round(peak / 2**20 if sys.platform == "darwin" else peak / 1024, 1)


def percentile(values: list[float], share: float) -> float:
    ordered = sorted(values)
    rank = max(1, math.ceil(share / 100 * len(ordered)))
    return ordered[rank - 1]


def summarize(latencies_ms: list[float]) -> dict[str, float]:
    return {
        "mean_ms": round(sum(latencies_ms) / len(latencies_ms), 3),
        "p50_ms": round(percentile(latencies_ms, 50), 3),
        "p95_ms": round(percentile(latencies_ms, 95), 3),
        "p99_ms": round(percentile(latencies_ms, 99), 3),
        "max_ms": round(max(latencies_ms), 3),
    }


def unit_vectors(rng: np.random.Generator, count: int, dim: int) -> np.ndarray:
    matrix = rng.standard_normal((count, dim), dtype=np.float32)
    matrix /= np.linalg.norm(matrix, axis=1, keepdims=True)
    return matrix


def time_queries(
    index: EmbeddingIndex, probes: np.ndarray, k: int, metric: Any, warmup: int
) -> tuple[list[float], int]:
    latencies: list[float] = []
    hits = 0
    for position, probe in enumerate(probes):
        started = time.perf_counter()
        found = index.search(probe, k, metric=metric)
        elapsed = (time.perf_counter() - started) * 1000
        if position >= warmup:
            latencies.append(elapsed)
            hits = len(found)
    return latencies, hits


def measure_search(
    vectors: int,
    dim: int,
    k: int,
    metric: str,
    queries: int,
    warmup: int,
    seed: int,
    identical: bool = False,
) -> dict[str, Any]:
    rng = np.random.default_rng(seed)
    started = time.perf_counter()
    matrix = unit_vectors(rng, vectors, dim)
    if identical:
        matrix[:] = matrix[0]
    generation = time.perf_counter() - started
    values = [f"e{position:09d}" for position in range(vectors)]
    started = time.perf_counter()
    index = EmbeddingIndex(values, matrix, dimension=dim)
    build = time.perf_counter() - started
    probes = unit_vectors(rng, queries + warmup, dim)
    if identical:
        probes[:] = matrix[0]
    latencies, hits = time_queries(index, probes, k, metric, warmup)
    return {
        "mode": "memory",
        "identical": identical,
        "vectors": vectors,
        "dim": dim,
        "k": k,
        "metric": metric,
        "queries": queries,
        "hits": hits,
        "generation_seconds": round(generation, 2),
        "build_seconds": round(build, 2),
        "index_mb": round(index.nbytes / 2**20, 3),
        "rss_peak_mb": rss_peak_mb(),
        **summarize(latencies),
    }


def measure_load(
    redis_url: str,
    vectors: int,
    dim: int,
    k: int,
    metric: str,
    queries: int,
    warmup: int,
    seed: int,
) -> dict[str, Any]:
    from redis import Redis

    from featureforge.embedding_search import load_index
    from featureforge.embedding_service import load_embedding_spec
    from featureforge.streaming.contracts.embedding_record import EmbeddingRecord

    if vectors * dim > MAX_REDIS_NUMBERS:
        raise SystemExit(f"--redis-url seeds at most {MAX_REDIS_NUMBERS:,} numbers")
    base = load_embedding_spec(SPEC_PATH)
    spec = base.model_copy(update={"embedding": base.embedding.model_copy(update={"dim": dim})})
    prefix = f"{NAMESPACE}:v{spec.version}:{spec.name}:"
    rng = np.random.default_rng(seed)
    matrix = unit_vectors(rng, vectors, dim)
    stamp = datetime(2026, 12, 1, tzinfo=UTC)
    client = Redis.from_url(redis_url)
    try:
        before = client.info("memory")["used_memory"]
        started = time.perf_counter()
        pipeline = client.pipeline(transaction=False)
        for position in range(vectors):
            entity = f"e{position:09d}"
            record = EmbeddingRecord(
                feature_name=spec.name,
                entity_key=spec.entity,
                entity_value=entity,
                model_version=spec.embedding.model_version,
                observation_time=stamp,
                vector=tuple(matrix[position].tolist()),
            )
            pipeline.set(prefix + entity, record.to_json())
            if (position + 1) % SEED_BATCH == 0:
                pipeline.execute()
        pipeline.execute()
        seed_seconds = time.perf_counter() - started
        redis_mb = (client.info("memory")["used_memory"] - before) / 2**20

        loaded = load_index(client, spec, namespace=NAMESPACE, max_vectors=vectors + 1)
        first = loaded.index.search(matrix[0], 1, metric="cosine")
        probes = unit_vectors(rng, queries + warmup, dim)
        latencies, hits = time_queries(loaded.index, probes, k, metric, warmup)
        return {
            "mode": "redis",
            "vectors": vectors,
            "dim": dim,
            "k": k,
            "metric": metric,
            "queries": queries,
            "hits": hits,
            "seed_seconds": round(seed_seconds, 2),
            "redis_mb": round(redis_mb, 1),
            "load_seconds": round(loaded.load_seconds, 2),
            "loaded_vectors": len(loaded.index),
            "skipped": loaded.skipped,
            "self_hit": bool(first) and first[0].entity_value == "e000000000",
            "index_mb": round(loaded.index.nbytes / 2**20, 3),
            "rss_peak_mb": rss_peak_mb(),
            **summarize(latencies),
        }
    finally:
        batch: list[Any] = []
        for key in client.scan_iter(match=prefix + "*", count=1000):
            batch.append(key)
            if len(batch) >= 1000:
                client.delete(*batch)
                batch = []
        if batch:
            client.delete(*batch)
        client.close()


def git_state() -> dict[str, Any]:
    def run(*args: str) -> str:
        done = subprocess.run(  # noqa: S603
            ["git", *args],  # noqa: S607
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        return done.stdout.strip()

    return {"commit": run("rev-parse", "HEAD"), "dirty": bool(run("status", "--porcelain"))}


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--vectors", type=int, default=100_000)
    parser.add_argument("--dim", type=int, default=128)
    parser.add_argument("--k", type=int, default=10)
    parser.add_argument("--metric", choices=["cosine", "dot"], default="cosine")
    parser.add_argument("--queries", type=int, default=200)
    parser.add_argument("--warmup", type=int, default=20)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument(
        "--identical",
        action="store_true",
        help="Give every vector and every query the same value, so that all vectors tie.",
    )
    parser.add_argument("--redis-url", default=None, help="Measure the load from Redis too.")
    parser.add_argument("--output", default=None, help="Append the result as a JSON line.")
    args = parser.parse_args(argv)
    for name in ("vectors", "dim", "k", "queries"):
        if getattr(args, name) < 1:
            parser.error(f"--{name} must be at least 1")
    if args.warmup < 0:
        parser.error("--warmup must not be negative")

    if args.redis_url:
        result = measure_load(
            args.redis_url,
            args.vectors,
            args.dim,
            args.k,
            args.metric,
            args.queries,
            args.warmup,
            args.seed,
        )
    else:
        result = measure_search(
            args.vectors,
            args.dim,
            args.k,
            args.metric,
            args.queries,
            args.warmup,
            args.seed,
            args.identical,
        )
    result |= {
        **git_state(),
        "numpy": np.__version__,
        "cpus": os.cpu_count(),
        "platform": platform.platform(),
        "measured_at": datetime.now(UTC).isoformat(),
    }
    line = json.dumps(result)
    print(line)
    if args.output:
        with open(args.output, "a", encoding="utf-8") as handle:
            handle.write(line + "\n")


if __name__ == "__main__":
    main()
