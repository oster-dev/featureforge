"""Benchmark: embedding lookups over HTTP at fixed request rates (ADR-028).

The script fills one Redis database with the vector of N users, starts `featureforge-serve`
with the embedding spec as one process and sends requests at a fixed rate with the load
generator of benchmark_feature_serving.py. The load is open: a request is due at a fixed
time and its latency counts from that due time.

    python scripts/benchmark_embedding_serving.py --dim 128 --rates 100,250,500,1000
    python scripts/benchmark_embedding_serving.py --backend cassandra --dim 128 --rates 100,250,500

With `--backend cassandra`, the vectors go to a keyspace of their own and the service
reads them from Cassandra (ADR-033).

Each request asks for the vector of five users. The users follow the same Zipf-like
distribution as the feature benchmark. Every user holds the same unit vector, because the
values do not change the cost of a lookup, but their number does: `--dim` rewrites the
dimension of the spec in a temporary directory and the vectors follow it. Besides the
latency that the client sees, the script reads the duration histogram of the service
before and after each run, which is the series that the alert rule reads.
"""

from __future__ import annotations

import argparse
import contextlib
import importlib.metadata
import json
import math
import os
import re
import sys
import tempfile
import time
import urllib.request
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import benchmark_feature_serving as bench
import numpy as np

from featureforge.streaming.contracts.embedding_record import EmbeddingRecord

ROOT = Path(__file__).resolve().parents[1]
SPEC_PATH = ROOT / "feature_repo" / "embeddings" / "user_embedding.yaml"
SEED_MARKER = "loadtest:embedding-seed"
HISTOGRAM = "featureforge_embedding_lookup_duration_seconds"
BUCKET = re.compile(r"^" + HISTOGRAM + r'_bucket\{[^}]*le="([^"]+)"[^}]*\} (\S+)$', re.MULTILINE)
SUM = re.compile(r"^" + HISTOGRAM + r"_sum\{[^}]*\} (\S+)$", re.MULTILINE)
COUNT = re.compile(r"^" + HISTOGRAM + r"_count\{[^}]*\} (\S+)$", re.MULTILINE)

Histogram = tuple[list[tuple[float, float]], float, float]


@dataclass(frozen=True)
class SpecFacts:
    name: str
    version: int
    entity_key: str
    model_version: str
    ttl_seconds: int


def read_facts(text: str) -> SpecFacts:
    def find(pattern: str, label: str) -> re.Match[str]:
        match = re.search(pattern, text, re.MULTILINE)
        if match is None:
            raise ValueError(f"the embedding spec has no {label}")
        return match

    units = {"h": 3600, "d": 86400}
    ttl = find(r"online:.*\bttl: (\d+)([hd])\b", "online ttl in hours or days")
    return SpecFacts(
        name=find(r"^name: (\S+)", "name").group(1),
        version=int(find(r"^version: (\d+)", "version").group(1)),
        entity_key=find(r"^entity: (\S+)", "entity").group(1),
        model_version=find(r'model_version: "([^"]+)"', "model_version").group(1),
        ttl_seconds=int(ttl.group(1)) * units[ttl.group(2)],
    )


def spec_with_dim(text: str, dim: int) -> str:
    changed, count = re.subn(r"\bdim: \d+", f"dim: {dim}", text, count=1)
    if count != 1:
        raise ValueError("the embedding spec has no dim")
    return changed


def vector(dim: int, seed: int = 1) -> tuple[float, ...]:
    values = np.random.default_rng(seed).standard_normal(dim)
    values = (values / np.linalg.norm(values)).astype(np.float32)
    return tuple(float(value) for value in values)


def record_template(facts: SpecFacts, dim: int) -> tuple[str, str]:
    """The Redis key and the payload of one record, with a token for the entity."""
    record = EmbeddingRecord(
        facts.name,
        facts.entity_key,
        bench.TOKEN,
        facts.model_version,
        bench.OBSERVATION,
        vector(dim),
    )
    payload = record.to_json()
    if payload.count(bench.TOKEN) != 1:
        raise ValueError("the record must hold the entity token exactly once")
    key = f"featureforge-stream:online:v{facts.version}:{facts.name}:{bench.TOKEN}"
    return key, payload


def seed_is_current(marker: str | bytes | None, entities: int, dim: int) -> bool:
    if marker is None:
        return False
    try:
        data = json.loads(marker)
    except ValueError:
        return False
    return bool(data.get("entities") == entities and data.get("dim") == dim)


def seed(client: Any, facts: SpecFacts, dim: int, entities: int, batch: int = 2000) -> None:
    key, payload = record_template(facts, dim)
    started = time.time()
    for start in range(1, entities + 1, batch):
        pipeline = client.pipeline(transaction=False)
        for rank in range(start, min(start + batch, entities + 1)):
            entity = f"u{rank}"
            pipeline.set(
                key.replace(bench.TOKEN, entity),
                payload.replace(bench.TOKEN, entity),
                ex=facts.ttl_seconds,
            )
        pipeline.execute()
    marker = json.dumps({"entities": entities, "dim": dim, "started": started})
    client.set(SEED_MARKER, marker, ex=facts.ttl_seconds - bench.SEED_RESERVE_SECONDS)


def spec_with_store(text: str, store: str) -> str:
    changed, count = re.subn(r"(\bonline: \{store: )\w+", rf"\g<1>{store}", text, count=1)
    if count != 1:
        raise ValueError("the embedding spec has no online store")
    return changed


def cassandra_rows(
    facts: SpecFacts, dim: int, entities: int
) -> Iterator[tuple[str, str, str, str, int]]:
    """Yield (entity key, entity value, feature, payload, ttl) as CassandraEmbeddingStore writes."""
    _, payload = record_template(facts, dim)
    feature = f"v{facts.version}:{facts.name}"
    for rank in range(1, entities + 1):
        entity = f"u{rank}"
        yield (
            facts.entity_key,
            entity,
            feature,
            payload.replace(bench.TOKEN, entity),
            facts.ttl_seconds,
        )


def seed_cassandra(
    session: Any,
    keyspace: str,
    facts: SpecFacts,
    dim: int,
    entities: int,
    concurrency: int = 64,
) -> None:
    from cassandra.concurrent import execute_concurrent_with_args

    from featureforge.streaming.cassandra_schema import TABLE

    started = time.time()
    statement = session.prepare(
        f"INSERT INTO {keyspace}.{TABLE} (entity_key, entity_value, feature, payload) "
        "VALUES (?, ?, ?, ?) USING TTL ?"
    )
    for success, result in execute_concurrent_with_args(
        session,
        statement,
        cassandra_rows(facts, dim, entities),
        concurrency=concurrency,
        results_generator=True,
    ):
        if not success:
            raise result
    marker_ttl = facts.ttl_seconds - bench.SEED_RESERVE_SECONDS
    marker = json.dumps({"entities": entities, "dim": dim, "started": started})
    session.execute(
        f"INSERT INTO {keyspace}.{TABLE} (entity_key, entity_value, feature, payload) "
        f"VALUES (%s, %s, %s, %s) USING TTL {marker_ttl}",
        ("loadtest", "seed", "marker", marker),
    )


def open_cassandra(args: argparse.Namespace, facts: SpecFacts, stack: contextlib.ExitStack) -> Any:
    from run_serving_benchmark import settle_cassandra

    from featureforge.streaming.cassandra_connection import open_session
    from featureforge.streaming.cassandra_schema import TABLE, ensure_schema

    session = stack.enter_context(open_session(args.cassandra_host))
    keyspace = args.cassandra_keyspace
    ensure_schema(session, keyspace)
    marker = bench.cassandra_seed_marker(session, keyspace)
    if args.reseed or not seed_is_current(marker, args.entities, args.dim):
        print(
            f"Seeding {args.entities} vectors of {args.dim} numbers in keyspace {keyspace} ...",
            file=sys.stderr,
        )
        session.execute(f"TRUNCATE {keyspace}.{TABLE}", timeout=300)
        started = time.time()
        seed_cassandra(session, keyspace, facts, args.dim, args.entities)
        print(f"Seeded in {time.time() - started:.0f} s.", file=sys.stderr)
    settle_cassandra(keyspace)
    return session


def service_arguments(
    args: argparse.Namespace, directory: str, stack: contextlib.ExitStack
) -> list[str]:
    if args.backend == "redis":
        return ["--embeddings-dir", directory, *pool_arguments(args.redis_pool_size)]
    specs = stack.enter_context(tempfile.TemporaryDirectory())
    bench.write_cassandra_specs(Path(specs))
    return [
        "--specs-dir",
        specs,
        "--embeddings-dir",
        directory,
        "--cassandra-host",
        args.cassandra_host,
        "--cassandra-keyspace",
        args.cassandra_keyspace,
    ]


def environment_details(client: Any, session: Any) -> dict[str, Any]:
    details: dict[str, Any] = bench.environment(client)
    if session is not None:
        row = session.execute("SELECT release_version FROM system.local").one()
        details["cassandra_server"] = row.release_version
        details["packages"]["cassandra-driver"] = importlib.metadata.version("cassandra-driver")
    return details


def check_probe(reply: dict[str, Any], dim: int, expected: int) -> None:
    entries = reply["entries"]
    if len(entries) != expected:
        raise RuntimeError(f"the probe returned {len(entries)} entries, expected {expected}")
    bad = [e for e in entries if e.get("status") != "ok" or len(e.get("vector") or ()) != dim]
    if bad:
        raise RuntimeError(
            f"{len(bad)} of {len(entries)} probe entries are not ok with a vector of {dim} "
            f"numbers, the first has the status {bad[0].get('status')}"
        )


def probe(args: argparse.Namespace, reference: str) -> int:
    raw = bench.make_embedding_payloads(
        args.entities, args.entities_per_request, 1, args.seed, reference
    )[0]
    request = urllib.request.Request(
        f"http://127.0.0.1:{args.port}{bench.EMBEDDING_PATH}",
        data=raw,
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=10) as reply:
        body: bytes = reply.read()
    check_probe(json.loads(body), args.dim, args.entities_per_request)
    return len(body)


def parse_histogram(text: str) -> Histogram:
    buckets = sorted(
        (math.inf if bound == "+Inf" else float(bound), float(count))
        for bound, count in BUCKET.findall(text)
    )
    total = SUM.search(text)
    count = COUNT.search(text)
    return (
        buckets,
        float(total.group(1)) if total else 0.0,
        float(count.group(1)) if count else 0.0,
    )


def histogram_quantile(q: float, buckets: list[tuple[float, float]]) -> float:
    """The estimate of Prometheus: linear inside the bucket that holds the rank."""
    if not buckets or buckets[-1][1] <= 0:
        return math.nan
    rank = q * buckets[-1][1]
    previous_bound, previous_count = 0.0, 0.0
    for bound, count in buckets:
        if count >= rank:
            if math.isinf(bound):
                return previous_bound
            span = count - previous_count
            if span <= 0:
                return bound
            return previous_bound + (bound - previous_bound) * (rank - previous_count) / span
        previous_bound, previous_count = bound, count
    return previous_bound


def histogram_summary(before: Histogram, after: Histogram) -> dict[str, float]:
    earlier = dict(before[0])
    buckets = [(bound, count - earlier.get(bound, 0.0)) for bound, count in after[0]]
    lookups = after[2] - before[2]
    return {
        "lookups": lookups,
        "mean_ms": 1000 * (after[1] - before[1]) / lookups if lookups else math.nan,
        "p50_ms": 1000 * histogram_quantile(0.5, buckets),
        "p99_ms": 1000 * histogram_quantile(0.99, buckets),
    }


def scrape(port: int) -> Histogram:
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=10) as reply:
        return parse_histogram(reply.read().decode())


def render_histogram_table(rows: list[dict[str, Any]]) -> str:
    lines = [
        "| Target req/s | Run | Lookups | Mean ms | p50 ms | p99 ms |",
        "|---|---|---|---|---|---|",
    ]
    for row in rows:
        h = row["server_histogram"]
        lines.append(
            f"| {row['target_rps']} | {row['repeat']} | {h['lookups']:.0f} "
            f"| {h['mean_ms']:.3f} | {h['p50_ms']:.3f} | {h['p99_ms']:.3f} |"
        )
    return "\n".join(lines)


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dim", type=int, default=8)
    parser.add_argument("--entities", type=int, default=100_000)
    parser.add_argument("--entities-per-request", type=int, default=5)
    parser.add_argument("--rates", default="100,250,500,1000,2000,3000")
    parser.add_argument("--duration", type=float, default=30.0)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--warmup", type=float, default=10.0)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--connections", type=int, default=32)
    parser.add_argument(
        "--redis-pool-size",
        type=int,
        default=None,
        help="connections of the service to Redis (default of the service: 40)",
    )
    parser.add_argument("--redis-url", default="redis://127.0.0.1:6379/1")
    parser.add_argument("--backend", choices=("redis", "cassandra"), default="redis")
    parser.add_argument("--cassandra-host", default="127.0.0.1")
    parser.add_argument("--cassandra-keyspace", default="ff_loadtest_embeddings")
    parser.add_argument("--port", type=int, default=18080)
    parser.add_argument("--budget-ms", type=float, default=50.0)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--reference-offset-s", type=float, default=60.0)
    parser.add_argument("--reseed", action="store_true")
    parser.add_argument("--output", type=Path, default=None)
    return parser.parse_args(argv)


def pool_arguments(pool_size: int | None) -> list[str]:
    return [] if pool_size is None else ["--redis-pool-size", str(pool_size)]


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    with contextlib.ExitStack() as stack:
        return run(args, stack)


def run(args: argparse.Namespace, stack: contextlib.ExitStack) -> int:
    os.environ["FEATUREFORGE_BENCH_TARGET"] = "embeddings"
    from redis import Redis

    if args.backend == "redis" and (urlparse(args.redis_url).path.strip("/") or "0") == "0":
        print("Use a dedicated Redis database such as redis://127.0.0.1:6379/1.", file=sys.stderr)
        return 2
    rates = [int(value) for value in args.rates.split(",")]
    spec_text = SPEC_PATH.read_text(encoding="utf-8")
    facts = read_facts(spec_text)
    if (facts.name, facts.version) != (bench.EMBEDDING_NAME, bench.EMBEDDING_VERSION):
        print("The load generator asks for another embedding than the spec.", file=sys.stderr)
        return 2
    client = Redis.from_url(args.redis_url) if args.backend == "redis" else None
    session = open_cassandra(args, facts, stack) if client is None else None
    if client is not None and (
        args.reseed or not seed_is_current(client.get(SEED_MARKER), args.entities, args.dim)
    ):
        print(
            f"Seeding {args.entities} vectors of {args.dim} numbers in {args.redis_url} ...",
            file=sys.stderr,
        )
        client.flushdb()
        started = time.time()
        seed(client, facts, args.dim, args.entities)
        print(f"Seeded in {time.time() - started:.0f} s.", file=sys.stderr)
    reference = (bench.OBSERVATION + timedelta(seconds=args.reference_offset_s)).isoformat()
    backend_setup: dict[str, Any]
    if client is not None:
        backend_setup = {
            "redis_keys": client.dbsize(),
            "redis_used_memory_bytes": client.info("memory")["used_memory"],
        }
    else:
        backend_setup = {
            "cassandra_keyspace": args.cassandra_keyspace,
            "cassandra_rows_expected": args.entities,
            "read_consistency": "LOCAL_QUORUM",
        }
    suffix = "-cassandra" if client is None else ""
    rows: list[dict[str, Any]] = []
    output = args.output or Path(
        f"output/benchmarks/embedding-serving{suffix}-dim{args.dim}-{datetime.now(UTC):%Y%m%dT%H%M%SZ}.json"
    )
    output.parent.mkdir(parents=True, exist_ok=True)
    partial = output.with_suffix(".partial.json")
    with tempfile.TemporaryDirectory() as directory:
        embedded = spec_with_dim(spec_text, args.dim)
        if client is None:
            embedded = spec_with_store(embedded, "cassandra")
        (Path(directory) / SPEC_PATH.name).write_text(embedded, encoding="utf-8")
        server = bench.start_server(
            args.redis_url,
            args.port,
            args.budget_ms,
            service_arguments(args, directory, stack),
        )
        try:
            response_bytes = probe(args, reference)
            print(f"Probe ok, one response is {response_bytes} bytes.", file=sys.stderr)
            print(f"Warm-up at {rates[0]} req/s for {args.warmup:.0f} s ...", file=sys.stderr)
            bench.run_rate(args, server.pid, reference, rates[0], args.warmup)
            for rate in rates:
                for repeat in range(1, args.repeats + 1):
                    print(
                        f"Measuring {rate} req/s, run {repeat} of {args.repeats}, "
                        f"for {args.duration:.0f} s ...",
                        file=sys.stderr,
                    )
                    before = scrape(args.port)
                    row = bench.run_rate(args, server.pid, reference, rate, args.duration)
                    row["server_histogram"] = histogram_summary(before, scrape(args.port))
                    row["repeat"] = repeat
                    rows.append(row)
                    partial.write_text(json.dumps(rows, indent=2))
        finally:
            server.terminate()
            server.wait(timeout=10)
    report = {
        "generated_at": datetime.now(UTC).isoformat(),
        "setup": {
            "entities": args.entities,
            "backend": args.backend,
            **backend_setup,
            "entities_per_request": args.entities_per_request,
            "embedding": facts.name,
            "dim": args.dim,
            "dtype": "float32",
            "response_bytes": response_bytes,
            "access_pattern": "Zipf-like, exponent about 1",
            "budget_ms": args.budget_ms,
            "warmup_s": args.warmup,
            "repeats": args.repeats,
            "service": "one uvicorn process, access log off",
        },
        "environment": environment_details(client, session),
        "results": rows,
    }
    output.write_text(json.dumps(report, indent=2))
    partial.unlink(missing_ok=True)
    print(bench.render_table(rows))
    print()
    print(render_histogram_table(rows))
    print(f"\nWrote {output}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
