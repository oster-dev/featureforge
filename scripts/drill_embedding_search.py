#!/usr/bin/env python
"""Drill: the exact similarity search under an overload, and the alert that reports it (ADR-032).

    python scripts/drill_embedding_search.py --dry-run
    python scripts/drill_embedding_search.py
    python scripts/drill_embedding_search.py --vectors 6000000 --clients 16

The script fills one Redis database with users that have different vectors, starts the service
with --embeddings-index on port 18080 (Prometheus scrapes it as the job
feature-service-benchmark), runs one search client for the baseline, then --clients search clients
for --load seconds, then one client again until the alert is inactive. Prometheus is asked every
5 s for the state of EmbeddingSearchLatencyHigh. The report goes to output/drills/. Run it alone.
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import sys
import tempfile
import threading
import time
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import benchmark_embedding_search_concurrency as conc
import drill_store_outage as base
import numpy as np

ALERT = "EmbeddingSearchLatencyHigh"
BUCKET = re.compile(
    r'^featureforge_embedding_search_duration_seconds_bucket\{le="([^"]+)"\} (\S+)$', re.MULTILINE
)
INF = float("inf")
STEP_S = 5.0
SETTLE_S = 30.0

Buckets = dict[float, float]
Snapshot = tuple[float, str, Buckets, float]


def prometheus(path: str) -> Any:
    with urllib.request.urlopen(f"{base.PROMETHEUS}{path}", timeout=3) as reply:
        return json.load(reply)["data"]


def alert_state(name: str = ALERT) -> str:
    try:
        alerts = prometheus("/api/v1/alerts")["alerts"]
    except OSError:
        return "unknown"
    states = {a["state"] for a in alerts if a["labels"].get("alertname") == name}
    for state in ("firing", "pending"):
        if state in states:
            return state
    return "inactive"


def preflight() -> None:
    try:
        groups = prometheus("/api/v1/rules")["groups"]
    except OSError:
        raise SystemExit(
            "Prometheus does not answer on port 9090. Start it: docker compose up -d redis prometheus"
        ) from None
    known = {r["name"] for g in groups for r in g["rules"] if r.get("type") == "alerting"}
    if ALERT not in known:
        raise SystemExit(
            f"Prometheus does not know {ALERT}. Restart it to load alerts.yml: "
            "docker compose restart prometheus"
        )
    active = alert_state()
    if active != "inactive":
        raise SystemExit(
            f"{ALERT} is {active} from an earlier run. Wait until it resolves or restart "
            "Prometheus: docker compose restart prometheus"
        )


def scrape_buckets(port: int) -> Buckets:
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=3) as reply:
        text = reply.read().decode()
    return {
        (INF if edge == "+Inf" else float(edge)): float(count)
        for edge, count in BUCKET.findall(text)
    }


def quantile(q: float, before: Buckets, after: Buckets) -> float | None:
    """The quantile of the searches between two scrapes, as histogram_quantile computes it."""
    edges = sorted(after)
    counts = [after[edge] - before.get(edge, 0.0) for edge in edges]
    if not counts or counts[-1] <= 0:
        return None
    rank = q * counts[-1]
    lower_edge, lower_count = 0.0, 0.0
    for edge, count in zip(edges, counts, strict=True):
        if count >= rank:
            if edge == INF:
                return lower_edge
            if count == lower_count:
                return edge
            return lower_edge + (edge - lower_edge) * (rank - lower_count) / (count - lower_count)
        lower_edge, lower_count = edge, count
    return None


def alert_times(log: list[tuple[float, str]], load_start: float, load_end: float) -> dict[str, Any]:
    def first(test: Any, after: float) -> float | None:
        for moment, state in log:
            if moment >= after and test(state):
                return round(moment - after, 1)
        return None

    return {
        "active_before_the_load": any(s != "inactive" for t, s in log if t < load_start),
        "pending_after_load_start_s": first(lambda s: s in ("pending", "firing"), load_start),
        "firing_after_load_start_s": first(lambda s: s == "firing", load_start),
        "inactive_after_load_end_s": first(lambda s: s == "inactive", load_end),
    }


def at_or_before(snapshots: list[Snapshot], moment: float) -> Snapshot:
    chosen = snapshots[0]
    for snapshot in snapshots:
        if snapshot[0] > moment:
            break
        chosen = snapshot
    return chosen


def minute_rows(
    snapshots: list[Snapshot],
    samples: list[tuple[float, float, float]],
    t0: float,
    load_start: float,
    load_end: float,
) -> list[dict[str, Any]]:
    rows = []
    for index in range(int(snapshots[-1][0] // 60)):
        start, stop = index * 60.0, (index + 1) * 60.0
        a, b = at_or_before(snapshots, start), at_or_before(snapshots, stop)
        span = b[0] - a[0]
        if span <= 0:
            continue
        window = [s for s in samples if start <= s[0] - t0 < stop]
        inside = quantile(0.99, a[2], b[2])
        if stop <= load_start:
            phase = "baseline"
        elif start >= load_start and stop <= load_end:
            phase = "load"
        elif start >= load_end:
            phase = "recovery"
        else:
            phase = "mixed"
        rows.append(
            {
                "minute": index + 1,
                "phase": phase,
                "searches_per_s": round((b[2].get(INF, 0.0) - a[2].get(INF, 0.0)) / span, 1),
                "client_p50_ms": round(float(np.percentile([s[1] for s in window], 50)), 1)
                if window
                else None,
                "client_p99_ms": round(float(np.percentile([s[1] for s in window], 99)), 1)
                if window
                else None,
                "p99_inside_ms": None if inside is None else round(inside * 1000, 1),
                "service_cores": round((b[3] - a[3]) / span, 2),
                "alert": b[1],
            }
        )
    return rows


def evaluate(times: dict[str, Any], rows: list[dict[str, Any]], load_s: float) -> dict[str, bool]:
    loaded = [r["p99_inside_ms"] for r in rows if r["phase"] == "load" and r["p99_inside_ms"]]
    firing = times["firing_after_load_start_s"]
    return {
        "alert_inactive_before_the_load": not times["active_before_the_load"],
        "p99_inside_above_50_ms_in_a_minute_of_the_load": any(value > 50 for value in loaded),
        "alert_pending_during_the_load": times["pending_after_load_start_s"] is not None,
        "alert_firing_during_the_load": firing is not None and firing <= load_s,
        "alert_inactive_after_the_load": times["inactive_after_load_end_s"] is not None,
    }


def drive(
    args: argparse.Namespace, server_pid: int, bodies: list[bytes]
) -> tuple[list[Snapshot], list[tuple[float, float, float]], float]:
    import psutil

    process = psutil.Process(server_pid)
    keep, extra = threading.Event(), threading.Event()
    resident = [conc.SearchClient(args.port, bodies, 0, keep)]
    more = [
        conc.SearchClient(args.port, bodies, (i + 1) * 137, extra) for i in range(args.clients - 1)
    ]
    load_start, load_end = float(args.baseline), float(args.baseline + args.load)
    snapshots: list[Snapshot] = []
    started = stopped = False
    inactive_since: float | None = None
    t0 = time.perf_counter()
    for client in resident:
        client.start()
    while True:
        now = time.perf_counter() - t0
        if not started and now >= load_start:
            for client in more:
                client.start()
            started = True
        if started and not stopped and now >= load_end:
            extra.set()
            stopped = True
        state = alert_state()
        snapshots.append((now, state, scrape_buckets(args.port), sum(process.cpu_times()[:2])))
        if stopped:
            if state == "inactive":
                inactive_since = now if inactive_since is None else inactive_since
            else:
                inactive_since = None
            settled = inactive_since is not None and now - inactive_since >= SETTLE_S
            if settled or now >= load_end + args.recovery:
                break
        time.sleep(max(0.0, STEP_S - (time.perf_counter() - t0 - now)))
    keep.set()
    extra.set()
    everyone = resident + more
    for client in everyone:
        client.join(timeout=35)
    samples = [sample for client in everyone for sample in client.samples]
    return snapshots, samples, t0


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--vectors", dest="entities", type=int, default=4_000_000)
    parser.add_argument("--dim", type=int, default=8)
    parser.add_argument("--clients", type=int, default=16)
    parser.add_argument("--baseline", type=int, default=90)
    parser.add_argument("--load", type=int, default=720)
    parser.add_argument("--recovery", type=int, default=600)
    parser.add_argument("--k", type=int, default=10)
    parser.add_argument("--redis-url", default="redis://127.0.0.1:6379/6")
    parser.add_argument("--port", type=int, default=18080)
    parser.add_argument("--budget-ms", type=float, default=50.0)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--reseed", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if (urlparse(args.redis_url).path.strip("/") or "0") == "0":
        print("Use a dedicated Redis database such as redis://127.0.0.1:6379/6.", file=sys.stderr)
        return 2
    preflight()
    print(
        f"{args.entities} vectors of {args.dim} numbers, baseline {args.baseline} s with 1 client, "
        f"load {args.load} s with {args.clients} clients, recovery up to {args.recovery} s.",
        file=sys.stderr,
    )
    if args.dry_run:
        print(f"Prometheus knows {ALERT} and it is inactive. Dry run, nothing started.")
        return 0
    import psutil
    from redis import Redis

    ebs = conc.ebs
    spec_text = ebs.SPEC_PATH.read_text(encoding="utf-8")
    facts = ebs.read_facts(spec_text)
    client = Redis.from_url(args.redis_url)
    if args.reseed or not ebs.seed_is_current(
        client.get(conc.SEED_MARKER), args.entities, args.dim
    ):
        print(f"Seeding {args.entities} users in {args.redis_url} ...", file=sys.stderr)
        client.flushdb()
        began = time.time()
        conc.seed_users(client, facts, args.dim, args.entities)
        print(f"Seeded in {time.time() - began:.0f} s.", file=sys.stderr)
    bodies = conc.search_bodies(facts, args.dim, conc.QUERY_POOL, args.k, args.seed)
    stamp = f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    prefix = (
        f"embedding-search-overload-{args.entities // 1000}k-dim{args.dim}-{args.clients}c-{stamp}"
    )
    base.OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as directory:
        (Path(directory) / ebs.SPEC_PATH.name).write_text(
            ebs.spec_with_dim(spec_text, args.dim), encoding="utf-8"
        )
        launched = time.time()
        server = conc.bench.start_server(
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
            ready_timeout=conc.READY_TIMEOUT_S,
        )
        start_seconds = time.time() - launched
        try:
            rss_mb = round(psutil.Process(server.pid).memory_info().rss / 2**20, 1)
            print(
                f"Service ready after {start_seconds:.1f} s, {rss_mb} MB resident.", file=sys.stderr
            )
            args_probe = argparse.Namespace(port=args.port, k=args.k, entities=args.entities)
            for body in bodies[:50]:
                conc.probe_search(args_probe, body)
            snapshots, samples, t0 = drive(args, server.pid, bodies)
        finally:
            server.terminate()
            server.wait(timeout=10)
    load_start, load_end = float(args.baseline), float(args.baseline + args.load)
    log = [(t, state) for t, state, _, _ in snapshots]
    times = alert_times(log, load_start, load_end)
    rows = minute_rows(snapshots, samples, t0, load_start, load_end)
    checks = evaluate(times, rows, float(args.load))
    report = {
        "generated_at": datetime.now(UTC).isoformat(),
        "setup": {
            "vectors": args.entities,
            "dim": args.dim,
            "k": args.k,
            "clients_in_the_load": args.clients,
            "baseline_s": args.baseline,
            "load_s": args.load,
            "service_start_seconds": round(start_seconds, 1),
            "service_rss_mb_after_start": rss_mb,
            "alert": ALERT,
        },
        "environment": conc.bench.environment(client),
        "alerts": times,
        "checks": checks,
        "minutes": rows,
        "alert_log": log,
    }
    (base.OUTPUT_DIR / f"{prefix}.json").write_text(json.dumps(report, indent=2, default=str))
    with (base.OUTPUT_DIR / f"{prefix}.csv").open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    for row in rows:
        print(json.dumps(row))
    print(json.dumps({"alerts": times, "checks": checks}, indent=2))
    print(f"Report: {base.OUTPUT_DIR / prefix}.json", file=sys.stderr)
    return 0 if all(checks.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
