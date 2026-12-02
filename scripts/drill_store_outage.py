#!/usr/bin/env python
"""Drill: a stopped online store under constant load on the feature service (ADR-016).

    python scripts/drill_store_outage.py --dry-run
    python scripts/drill_store_outage.py
    python scripts/drill_store_outage.py --backend cassandra --recovery 420

The script starts scripts/benchmark_feature_serving.py (its own service on port 18080), keeps a
constant rate on it, stops the container of the store and starts it again. It reads the metrics of
the service once per second and asks Prometheus for the state of the alert
FeatureServiceBackendErrors. The report goes to output/drills/. Run it alone: it stops the shared
store and with it the feature service in Compose. With Cassandra it uses its own keyspace, so the
data of the record runs stays.
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import subprocess
import sys
import time
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
BENCHMARK = ROOT / "scripts" / "benchmark_feature_serving.py"
OUTPUT_DIR = ROOT / "output" / "drills"
SERVICE = "http://127.0.0.1:18080"
PROMETHEUS = "http://127.0.0.1:9090"
ALERT = "FeatureServiceBackendErrors"
WARMUP = 10
GRACE = 5
STOP_ALLOWANCE = 30
PROFILE_ARGUMENTS = {"redis": [], "cassandra": ["--profile", "cassandra"]}
RECOVERY_LIMIT = {"redis": 60, "cassandra": 180}

SAMPLE = re.compile(
    r"^(?P<name>[A-Za-z_:][A-Za-z0-9_:]*)(?:\{(?P<labels>[^}]*)\})?\s+(?P<value>\S+)"
)
LABEL = re.compile(r'(\w+)="((?:[^"\\]|\\.)*)"')

Sample = dict[str, Any]
Timeline = list[tuple[float, Sample]]


def scrape() -> Sample:
    with urllib.request.urlopen(f"{SERVICE}/metrics", timeout=2) as reply:
        text = reply.read().decode()
    statuses: dict[str, float] = {}
    buckets: dict[float, float] = {}
    for line in text.splitlines():
        match = SAMPLE.match(line)
        if match is None:
            continue
        labels = dict(LABEL.findall(match["labels"] or ""))
        value = float(match["value"])
        if match["name"] == "featureforge_lookup_entries_total":
            status = labels.get("status", "")
            statuses[status] = statuses.get(status, 0.0) + value
        elif match["name"] == "featureforge_lookup_duration_seconds_bucket":
            edge = float("inf") if labels["le"] == "+Inf" else float(labels["le"])
            buckets[edge] = buckets.get(edge, 0.0) + value
    return {"statuses": statuses, "buckets": buckets}


def alert_state() -> str:
    try:
        with urllib.request.urlopen(f"{PROMETHEUS}/api/v1/alerts", timeout=2) as reply:
            alerts = json.load(reply)["data"]["alerts"]
    except (OSError, ValueError, KeyError):
        return "unknown"
    states = {a["state"] for a in alerts if a["labels"].get("alertname") == ALERT}
    return "firing" if "firing" in states else "pending" if "pending" in states else "inactive"


def compose(backend: str, *arguments: str, check: bool = True) -> None:
    subprocess.run(
        ["docker", "compose", *PROFILE_ARGUMENTS[backend], *arguments],
        cwd=ROOT,
        check=check,
        capture_output=True,
        text=True,
    )


def delta(first: Sample, last: Sample) -> dict[str, float]:
    keys = set(first["statuses"]) | set(last["statuses"])
    return {k: last["statuses"].get(k, 0.0) - first["statuses"].get(k, 0.0) for k in keys}


def quantile(q: float, before: dict[float, float], after: dict[float, float]) -> float | None:
    steps = [(edge, after[edge] - before.get(edge, 0.0)) for edge in sorted(after)]
    if not steps or steps[-1][1] <= 0:
        return None
    target = q * steps[-1][1]
    previous_edge, previous_count = 0.0, 0.0
    for edge, count in steps:
        if count >= target:
            if edge == float("inf"):
                return previous_edge
            span = count - previous_count
            fraction = (target - previous_count) / span if span else 0.0
            return previous_edge + (edge - previous_edge) * fraction
        previous_edge, previous_count = edge, count
    return None


def summarize(first: Sample, last: Sample) -> dict[str, Any]:
    counts = delta(first, last)
    total = sum(counts.values())
    return {
        "entries": total,
        "by_status": counts,
        "share_backend_error": counts.get("backend_error", 0.0) / total if total else None,
        "p99_seconds": quantile(0.99, first["buckets"], last["buckets"]),
    }


def window(timeline: Timeline, begin: float, end: float) -> dict[str, Any] | None:
    inside = [sample for moment, sample in timeline if begin <= moment <= end]
    return summarize(inside[0], inside[-1]) if len(inside) >= 2 else None


def first_error_after(timeline: Timeline, moment: float) -> float | None:
    previous: Sample | None = None
    for t, sample in timeline:
        if previous is not None and t > moment:
            if delta(previous, sample).get("backend_error", 0.0) > 0:
                return t - moment
        previous = sample
    return None


def recovery_time(timeline: Timeline, started: float) -> float | None:
    streak, begin = 0, 0.0
    previous: tuple[float, Sample] | None = None
    for t, sample in timeline:
        if previous is not None and t > started:
            counts = delta(previous[1], sample)
            total = sum(counts.values())
            if total > 0 and counts.get("ok", 0.0) / total >= 0.99:
                if streak == 0:
                    begin = previous[0]
                streak += 1
                if streak >= 3:
                    return max(begin - started, 0.0)
            else:
                streak = 0
        previous = (t, sample)
    return None


def first_state(alerts: list[tuple[float, str]], state: str, after: float) -> float | None:
    return next((t for t, s in alerts if s == state and t >= after), None)


def wait_for_load(process: subprocess.Popen[bytes], timeout: float = 240.0) -> float:
    deadline = time.monotonic() + timeout
    previous: float | None = None
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError("the benchmark exited before the load started")
        try:
            current: float | None = sum(scrape()["statuses"].values())
        except OSError:
            current = None
        if current is not None:
            if previous is not None and current > previous:
                return time.monotonic()
            previous = current
        time.sleep(1)
    raise RuntimeError("the load did not start")


def preflight(backend: str) -> None:
    running = subprocess.run(
        [
            "docker",
            "compose",
            *PROFILE_ARGUMENTS[backend],
            "ps",
            "--services",
            "--status",
            "running",
        ],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.split()
    missing = {"prometheus", backend} - set(running)
    if missing:
        raise SystemExit(f"Start these Compose services first: {', '.join(sorted(missing))}")
    try:
        scrape()
    except OSError:
        return
    raise SystemExit("Port 18080 answers already. Stop the other benchmark first.")


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--backend", choices=("redis", "cassandra"), default="redis")
    parser.add_argument("--keyspace", default="ff_drill", help="Cassandra only")
    parser.add_argument("--rate", type=int, default=1000)
    parser.add_argument("--entities", type=int, default=20_000)
    parser.add_argument("--baseline", type=int, default=60)
    parser.add_argument("--outage", type=int, default=180)
    parser.add_argument("--recovery", type=int, default=180)
    parser.add_argument(
        "--recovery-limit",
        type=int,
        default=None,
        help="seconds until the entries are ok again, default 60 for Redis and 180 for Cassandra",
    )
    parser.add_argument("--budget-ms", type=float, default=50.0)
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    store = args.backend
    limit = args.recovery_limit if args.recovery_limit is not None else RECOVERY_LIMIT[store]
    total = args.baseline + args.outage + args.recovery
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    prefix = f"{store}-outage-{stamp}"
    benchmark_report = OUTPUT_DIR / f"{prefix}-benchmark.json"
    command = [
        sys.executable,
        str(BENCHMARK),
        "--backend",
        store,
        "--entities",
        str(args.entities),
        "--rates",
        str(args.rate),
        "--duration",
        str(total - WARMUP + STOP_ALLOWANCE),
        "--repeats",
        "1",
        "--warmup",
        str(WARMUP),
        "--budget-ms",
        str(args.budget_ms),
        "--output",
        str(benchmark_report),
    ]
    if store == "cassandra":
        command += ["--cassandra-keyspace", args.keyspace]
    print(
        f"Plan: {args.baseline} s load, {store} stopped for {args.outage} s, "
        f"{args.recovery} s after, back to ok within {limit} s."
    )
    print("Benchmark:", " ".join(command))
    if args.dry_run:
        return 0
    preflight(store)

    timeline: Timeline = []
    alerts: list[tuple[float, str]] = []
    events: dict[str, float] = {}
    process = subprocess.Popen(command, stdout=subprocess.DEVNULL)
    try:
        t0 = wait_for_load(process)
        last_alert = -10.0
        while process.poll() is None:
            now = time.monotonic() - t0
            if "store_stopped" not in events and now >= args.baseline:
                events["store_stopped"] = now
                compose(store, "stop", "-t", "60", store)
                events["store_stop_returned"] = time.monotonic() - t0
            elif (
                "store_stop_returned" in events
                and "store_started" not in events
                and now >= events["store_stop_returned"] + args.outage
            ):
                events["store_started"] = now
                compose(store, "start", store)
            now = time.monotonic() - t0
            try:
                timeline.append((now, scrape()))
            except OSError:
                pass
            if now - last_alert >= 5:
                alerts.append((now, alert_state()))
                last_alert = now
            time.sleep(1)
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=30)
        compose(store, "start", store, check=False)
    if "store_stopped" not in events or "store_started" not in events or len(timeline) < 10:
        print("The drill did not run through. See the benchmark output.", file=sys.stderr)
        return 1

    stopped = events["store_stopped"]
    returned = events["store_stop_returned"]
    started = events["store_started"]
    end = timeline[-1][0]
    recovered = recovery_time(timeline, started)
    baseline = window(timeline, WARMUP + GRACE, stopped - 1)
    outage = window(timeline, returned + GRACE, started - 1)
    after_begin = started + max(30.0, (recovered or 0.0) + 5.0)
    after = window(timeline, after_begin, end)
    first_error = first_error_after(timeline, stopped)
    pending = first_state(alerts, "pending", stopped)
    firing = first_state(alerts, "firing", stopped)
    resolved = first_state(alerts, "inactive", firing) if firing is not None else None

    share = outage["share_backend_error"] if outage else None
    p99 = outage["p99_seconds"] if outage else None
    by_status = outage["by_status"] if outage else {}
    checks = {
        "no_ok_or_missing_during_outage": bool(outage)
        and by_status.get("ok", 0.0) == 0
        and by_status.get("missing", 0.0) == 0,
        "backend_error_share_at_least_99_percent": share is not None and share >= 0.99,
        "p99_within_budget": p99 is not None and p99 <= args.budget_ms / 1000,
        "alert_firing_within_60s_after_the_outage": firing is not None and firing <= started + 60,
        f"back_to_ok_within_{limit}s": recovered is not None and recovered <= limit,
    }
    report = {
        "generated_at": datetime.now(UTC).isoformat(),
        "setup": {
            "backend": store,
            "keyspace": args.keyspace if store == "cassandra" else None,
            "rate": args.rate,
            "entities": args.entities,
            "budget_ms": args.budget_ms,
            "baseline_s": args.baseline,
            "outage_s": args.outage,
            "recovery_s": args.recovery,
            "recovery_limit_s": limit,
        },
        "events_s": events,
        "stop_command_took_s": returned - stopped,
        "first_backend_error_after_stop_s": first_error,
        "back_to_ok_after_start_s": recovered,
        "alert": {"pending_s": pending, "firing_s": firing, "resolved_s": resolved},
        "phases": {"baseline": baseline, "outage": outage, "after_recovery": after},
        "benchmark_exit_code": process.returncode,
        "checks": checks,
    }
    (OUTPUT_DIR / f"{prefix}.json").write_text(json.dumps(report, indent=2))
    with (OUTPUT_DIR / f"{prefix}.csv").open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["t_s", "ok", "missing", "stale", "backend_error"])
        for (_, left), (t, right) in zip(timeline, timeline[1:], strict=False):
            counts = delta(left, right)
            row = [counts.get(k, 0.0) for k in ("ok", "missing", "stale", "backend_error")]
            writer.writerow([round(t, 1), *row])
    print(json.dumps(report, indent=2))
    return 0 if all(checks.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
