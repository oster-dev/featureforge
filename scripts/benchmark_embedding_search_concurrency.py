"""Benchmark: does a running similarity search slow the embedding lookup? (ADR-032)

The script fills one Redis database with N users whose vectors differ, starts the service with
`--embeddings-index` and sends lookups at a fixed rate with the load generator of
benchmark_feature_serving.py. While they run, a number of clients send searches one after the
other. A scenario is `clients:rate`, for example `4:1000` for four search clients and 1,000
lookups per second.

    python scripts/benchmark_embedding_search_concurrency.py --scenarios 0:1000,4:1000

The lookup latency counts from the due time of each request, as in the other benchmarks. A search
client has no rate: it sends its next search when the last one is answered.
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import sys
import tempfile
import threading
import time
import urllib.request
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import benchmark_embedding_serving as ebs
import benchmark_feature_serving as bench
import numpy as np

from featureforge.streaming.contracts.embedding_record import EmbeddingRecord

SEARCH_PATH = "/v1/embeddings/search"
SEED_MARKER = "loadtest:embedding-search-seed"
QUERY_POOL = 1000
READY_TIMEOUT_S = 300.0


def parse_scenarios(text: str) -> list[tuple[int, int]]:
    scenarios = []
    for item in text.split(","):
        clients, _, rate = item.partition(":")
        if not clients.isdigit() or not rate.isdigit() or int(rate) < 1:
            raise ValueError(f"a scenario is clients:rate, got {item!r}")
        scenarios.append((int(clients), int(rate)))
    return scenarios


def unit_vectors(seed: int, count: int, dim: int) -> np.ndarray:
    rows = np.random.default_rng(seed).standard_normal((count, dim), dtype=np.float32)
    rows /= np.linalg.norm(rows, axis=1, keepdims=True)
    return rows


def seed_users(
    client: Any, facts: ebs.SpecFacts, dim: int, entities: int, batch: int = 2000
) -> None:
    key, _ = ebs.record_template(facts, dim)
    matrix = unit_vectors(1, entities, dim)
    started = time.time()
    for start in range(0, entities, batch):
        pipeline = client.pipeline(transaction=False)
        for position in range(start, min(start + batch, entities)):
            entity = f"u{position + 1}"
            record = EmbeddingRecord(
                facts.name,
                facts.entity_key,
                entity,
                facts.model_version,
                bench.OBSERVATION,
                tuple(matrix[position].tolist()),
            )
            pipeline.set(key.replace(bench.TOKEN, entity), record.to_json(), ex=facts.ttl_seconds)
        pipeline.execute()
    marker = json.dumps({"entities": entities, "dim": dim, "started": started})
    client.set(SEED_MARKER, marker, ex=facts.ttl_seconds - bench.SEED_RESERVE_SECONDS)


def search_bodies(facts: ebs.SpecFacts, dim: int, count: int, k: int, seed: int) -> list[bytes]:
    return [
        json.dumps(
            {
                "embedding": {"name": facts.name, "version": facts.version},
                "query": {"vector": row.tolist()},
                "k": k,
                "metric": "cosine",
            },
            separators=(",", ":"),
        ).encode()
        for row in unit_vectors(seed, count, dim)
    ]


class SearchClient(threading.Thread):
    """Sends one search after the other on one connection until it is told to stop."""

    def __init__(self, port: int, bodies: list[bytes], offset: int, stop: threading.Event) -> None:
        super().__init__(daemon=True)
        self.port = port
        self.bodies = bodies
        self.offset = offset
        self.stop_event = stop
        self.samples: list[tuple[float, float, float]] = []
        self.errors = 0

    def run(self) -> None:
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)
        position = self.offset
        while not self.stop_event.is_set():
            body = self.bodies[position % len(self.bodies)]
            position += 1
            started = time.perf_counter()
            try:
                connection.request("POST", SEARCH_PATH, body, {"Content-Type": "application/json"})
                reply = connection.getresponse()
                raw = reply.read()
            except (OSError, http.client.HTTPException):
                self.errors += 1
                connection.close()
                continue
            finished = time.perf_counter()
            if reply.status != 200:
                self.errors += 1
                continue
            inside = float(json.loads(raw)["elapsed_ms"])
            self.samples.append((finished, (finished - started) * 1000, inside))
        connection.close()


def summarize_search(clients: list[Any], window_start: float, window_end: float) -> dict[str, Any]:
    errors = sum(client.errors for client in clients)
    samples = [
        sample
        for client in clients
        for sample in client.samples
        if window_start <= sample[0] <= window_end
    ]
    if not samples:
        return {"requests": 0, "errors": errors}
    total = np.array([sample[1] for sample in samples])
    inside = np.array([sample[2] for sample in samples])
    span = window_end - window_start
    return {
        "requests": len(samples),
        "per_second": round(len(samples) / span, 1),
        "errors": errors,
        "client_p50_ms": round(float(np.percentile(total, 50)), 2),
        "client_p99_ms": round(float(np.percentile(total, 99)), 2),
        "client_max_ms": round(float(total.max()), 2),
        "server_p50_ms": round(float(np.percentile(inside, 50)), 2),
        "server_p99_ms": round(float(np.percentile(inside, 99)), 2),
    }


def probe_search(args: argparse.Namespace, body: bytes) -> float:
    request = urllib.request.Request(
        f"http://127.0.0.1:{args.port}{SEARCH_PATH}",
        data=body,
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=30) as reply:
        answer = json.load(reply)
    if len(answer["hits"]) != args.k or answer["index"]["size"] != args.entities:
        raise RuntimeError(f"unexpected search answer: {json.dumps(answer)[:300]}")
    return float(answer["elapsed_ms"])


def run_scenario(
    args: argparse.Namespace,
    server_pid: int,
    reference: str,
    bodies: list[bytes],
    clients_count: int,
    rate: int,
    repeat: int,
) -> dict[str, Any]:
    stop = threading.Event()
    clients = [SearchClient(args.port, bodies, index * 137, stop) for index in range(clients_count)]
    for client in clients:
        client.start()
    if clients:
        time.sleep(1.0)
    before = ebs.scrape(args.port)
    began = time.perf_counter()
    row = bench.run_rate(args, server_pid, reference, rate, args.duration)
    ended = time.perf_counter()
    stop.set()
    for client in clients:
        client.join(timeout=35)
    row["server_histogram"] = ebs.histogram_summary(before, ebs.scrape(args.port))
    row["repeat"] = repeat
    row["search_clients"] = clients_count
    row["lookup_rate"] = rate
    row["search"] = summarize_search(clients, max(began, ended - args.duration - 0.5), ended - 0.5)
    return row


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--entities", type=int, default=1_000_000)
    parser.add_argument("--dim", type=int, default=8)
    parser.add_argument("--entities-per-request", type=int, default=5)
    parser.add_argument("--scenarios", default="0:1000,1:1000,4:1000,16:1000,1:10,16:10")
    parser.add_argument("--duration", type=float, default=30.0)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--warmup", type=float, default=10.0)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--connections", type=int, default=32)
    parser.add_argument("--k", type=int, default=10)
    parser.add_argument("--redis-url", default="redis://127.0.0.1:6379/6")
    parser.add_argument("--port", type=int, default=18080)
    parser.add_argument("--budget-ms", type=float, default=50.0)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--reference-offset-s", type=float, default=60.0)
    parser.add_argument("--reseed", action="store_true")
    parser.add_argument("--output", type=Path, default=None)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    os.environ["FEATUREFORGE_BENCH_TARGET"] = "embeddings"
    import psutil
    from redis import Redis

    if (urlparse(args.redis_url).path.strip("/") or "0") == "0":
        print("Use a dedicated Redis database such as redis://127.0.0.1:6379/6.", file=sys.stderr)
        return 2
    scenarios = parse_scenarios(args.scenarios)
    spec_text = ebs.SPEC_PATH.read_text(encoding="utf-8")
    facts = ebs.read_facts(spec_text)
    if (facts.name, facts.version) != (bench.EMBEDDING_NAME, bench.EMBEDDING_VERSION):
        print("The load generator asks for another embedding than the spec.", file=sys.stderr)
        return 2
    client = Redis.from_url(args.redis_url)
    if args.reseed or not ebs.seed_is_current(client.get(SEED_MARKER), args.entities, args.dim):
        print(
            f"Seeding {args.entities} users with different vectors of {args.dim} numbers "
            f"in {args.redis_url} ...",
            file=sys.stderr,
        )
        client.flushdb()
        started = time.time()
        seed_users(client, facts, args.dim, args.entities)
        print(f"Seeded in {time.time() - started:.0f} s.", file=sys.stderr)
    reference = (bench.OBSERVATION + timedelta(seconds=args.reference_offset_s)).isoformat()
    bodies = search_bodies(facts, args.dim, QUERY_POOL, args.k, args.seed)
    keys = client.dbsize()
    memory = client.info("memory")["used_memory"]
    output = args.output or Path(
        f"output/benchmarks/embedding-search-concurrency-{datetime.now(UTC):%Y%m%dT%H%M%SZ}.json"
    )
    output.parent.mkdir(parents=True, exist_ok=True)
    partial = output.with_suffix(".partial.json")
    rows: list[dict[str, Any]] = []
    with tempfile.TemporaryDirectory() as directory:
        (Path(directory) / ebs.SPEC_PATH.name).write_text(
            ebs.spec_with_dim(spec_text, args.dim), encoding="utf-8"
        )
        launched = time.time()
        server = bench.start_server(
            args.redis_url,
            args.port,
            args.budget_ms,
            [
                "--embeddings-dir",
                directory,
                "--embeddings-index",
                "--index-max-vectors",
                str(args.entities + 1),
            ],
            ready_timeout=READY_TIMEOUT_S,
        )
        start_seconds = time.time() - launched
        try:
            server_rss_mb = round(psutil.Process(server.pid).memory_info().rss / 2**20, 1)
            print(
                f"Service ready after {start_seconds:.1f} s, {server_rss_mb} MB resident.",
                file=sys.stderr,
            )
            ebs.probe(args, reference)
            for body in bodies[:50]:
                probe_search(args, body)
            print(f"Warm-up at 250 req/s for {args.warmup:.0f} s ...", file=sys.stderr)
            bench.run_rate(args, server.pid, reference, 250, args.warmup)
            for repeat in range(1, args.repeats + 1):
                for clients_count, rate in scenarios:
                    print(
                        f"\nScenario: {clients_count} search clients, lookups at {rate} req/s, "
                        f"run {repeat} of {args.repeats}",
                        file=sys.stderr,
                    )
                    row = run_scenario(
                        args, server.pid, reference, bodies, clients_count, rate, repeat
                    )
                    rows.append(row)
                    partial.write_text(json.dumps(rows, indent=2, default=str))
                    print(f"=== {clients_count} search clients, {rate} lookups/s, run {repeat}")
                    print(bench.render_table([row]))
                    print("search:", json.dumps(row["search"]))
                    print("lookup histogram of the service:", json.dumps(row["server_histogram"]))
                    if row.get("event_loop_lag"):
                        print("event loop lag:", json.dumps(row["event_loop_lag"]))
        finally:
            server.terminate()
            server.wait(timeout=10)
    report = {
        "generated_at": datetime.now(UTC).isoformat(),
        "setup": {
            "entities": args.entities,
            "dim": args.dim,
            "k": args.k,
            "backend": "redis",
            "redis_keys": keys,
            "redis_used_memory_bytes": memory,
            "entities_per_request": args.entities_per_request,
            "scenarios": scenarios,
            "duration_s": args.duration,
            "repeats": args.repeats,
            "service_start_seconds": round(start_seconds, 1),
            "service_rss_mb_after_start": server_rss_mb,
            "service": "one uvicorn process with --embeddings-index, access log off",
        },
        "environment": bench.environment(client),
        "results": rows,
    }
    output.write_text(json.dumps(report, indent=2, default=str))
    partial.unlink(missing_ok=True)
    print(f"\nWrote {output}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
