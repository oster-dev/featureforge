#!/usr/bin/env python
"""Drill: the embedding endpoint under constant load, with a stopped Redis or an overload (ADR-028).

    python scripts/drill_embedding_endpoint.py --dry-run
    python scripts/drill_embedding_endpoint.py --scenario outage
    python scripts/drill_embedding_endpoint.py --scenario overload --dim 768 --rate 500
    python scripts/drill_embedding_endpoint.py --scenario overload --dim 8 --rate 6000

The script starts scripts/benchmark_embedding_serving.py (its own service on port 18080), keeps a
constant rate on it and reads the metrics of the service once per second. The scenario `outage`
stops the Redis container and starts it again. The scenario `overload` changes nothing and holds a
rate above the limit of one process. Prometheus is asked for the state of three alerts every 5 s.
The report goes to output/drills/. Run it alone: the outage stops the shared Redis.
"""

from __future__ import annotations

import argparse
import csv
import json
import subprocess
import sys
import time
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import drill_store_outage as base

BENCHMARK = base.ROOT / "scripts" / "benchmark_embedding_serving.py"
ALERTS = (
    "EmbeddingServiceBackendErrors",
    "EmbeddingServiceLatencyHigh",
    "FeatureServiceEventLoopLate",
)
ENTRIES = "featureforge_embedding_entries_total"
BUCKET = "featureforge_embedding_lookup_duration_seconds_bucket"
LAG = "featureforge_event_loop_lag_seconds"
LAG_LIMIT = 0.05

AlertLog = list[tuple[float, dict[str, str]]]


def parse_metrics(text: str) -> base.Sample:
    statuses: dict[str, float] = {}
    buckets: dict[float, float] = {}
    for line in text.splitlines():
        match = base.SAMPLE.match(line)
        if match is None:
            continue
        labels = dict(base.LABEL.findall(match["labels"] or ""))
        value = float(match["value"])
        if match["name"] == ENTRIES:
            status = labels.get("status", "")
            statuses[status] = statuses.get(status, 0.0) + value
        elif match["name"] == BUCKET:
            edge = float("inf") if labels["le"] == "+Inf" else float(labels["le"])
            buckets[edge] = buckets.get(edge, 0.0) + value
    return {"statuses": statuses, "buckets": buckets}


def parse_lag(text: str) -> dict[str, Any]:
    buckets: dict[float, float] = {}
    total = count = 0.0
    for line in text.splitlines():
        match = base.SAMPLE.match(line)
        if match is None:
            continue
        value = float(match["value"])
        if match["name"] == f"{LAG}_bucket":
            labels = dict(base.LABEL.findall(match["labels"] or ""))
            edge = float("inf") if labels["le"] == "+Inf" else float(labels["le"])
            buckets[edge] = buckets.get(edge, 0.0) + value
        elif match["name"] == f"{LAG}_sum":
            total += value
        elif match["name"] == f"{LAG}_count":
            count += value
    return {"buckets": buckets, "sum": total, "count": count}


def lag_quantile(buckets: dict[float, float], quantile: float) -> float | None:
    edges = sorted(buckets)
    if not edges or buckets[edges[-1]] <= 0:
        return None
    rank = quantile * buckets[edges[-1]]
    lower_edge = lower_count = 0.0
    for edge in edges:
        count = buckets[edge]
        if count >= rank:
            if edge == float("inf"):
                return lower_edge
            span = count - lower_count
            if span <= 0:
                return edge
            return lower_edge + (edge - lower_edge) * (rank - lower_count) / span
        lower_edge, lower_count = edge, count
    return None


def lag_window(timeline: base.Timeline, begin: float, end: float) -> dict[str, float | None] | None:
    inside = [(t, s["lag"]) for t, s in timeline if begin <= t <= end and "lag" in s]
    if len(inside) < 2:
        return None
    (t_first, first), (t_last, last) = inside[0], inside[-1]
    count = last["count"] - first["count"]
    if count <= 0 or t_last <= t_first:
        return None
    buckets = {
        edge: value - first["buckets"].get(edge, 0.0) for edge, value in last["buckets"].items()
    }
    late = max(0.0, count - buckets[LAG_LIMIT]) if LAG_LIMIT in buckets else None
    p99 = lag_quantile(buckets, 0.99)
    return {
        "wakeups_per_s": count / (t_last - t_first),
        "mean_ms": (last["sum"] - first["sum"]) / count * 1000,
        "p99_ms": None if p99 is None else p99 * 1000,
        "share_over_50ms": None if late is None else late / count,
    }


def describe_lag(lag: dict[str, float | None]) -> str:
    p99, share = lag["p99_ms"], lag["share_over_50ms"]
    p99_text = "n/a" if p99 is None else f"{p99:.1f} ms"
    share_text = "n/a" if share is None else f"{share:.2%}"
    return (
        f"Event loop lag: mean {lag['mean_ms']:.1f} ms, p99 {p99_text}, {share_text} of the "
        f"wake-ups later than 50 ms, {lag['wakeups_per_s']:.1f} wake-ups per s"
    )


def scrape() -> base.Sample:
    with urllib.request.urlopen(f"{base.SERVICE}/metrics", timeout=2) as reply:
        text = reply.read().decode()
    sample = parse_metrics(text)
    sample["lag"] = parse_lag(text)
    return sample


def pick_states(alerts: list[dict[str, Any]], names: tuple[str, ...] = ALERTS) -> dict[str, str]:
    states = {}
    for name in names:
        found = {a["state"] for a in alerts if a["labels"].get("alertname") == name}
        states[name] = (
            "firing" if "firing" in found else "pending" if "pending" in found else "inactive"
        )
    return states


def alert_states(names: tuple[str, ...] = ALERTS) -> dict[str, str]:
    try:
        with urllib.request.urlopen(f"{base.PROMETHEUS}/api/v1/alerts", timeout=2) as reply:
            alerts = json.load(reply)["data"]["alerts"]
    except (OSError, ValueError, KeyError):
        return {name: "unknown" for name in names}
    return pick_states(alerts, names)


def known_alerts() -> set[str]:
    with urllib.request.urlopen(f"{base.PROMETHEUS}/api/v1/rules", timeout=5) as reply:
        groups = json.load(reply)["data"]["groups"]
    return {r["name"] for g in groups for r in g["rules"] if r.get("type") == "alerting"}


def preflight() -> None:
    running = subprocess.run(
        ["docker", "compose", "ps", "--services", "--status", "running"],
        cwd=base.ROOT,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.split()
    missing = {"prometheus", "redis"} - set(running)
    if missing:
        raise SystemExit(f"Start these Compose services first: {', '.join(sorted(missing))}")
    try:
        unknown = set(ALERTS) - known_alerts()
    except (OSError, ValueError, KeyError):
        raise SystemExit("Prometheus does not answer on port 9090.") from None
    if unknown:
        raise SystemExit(
            f"Prometheus does not know {', '.join(sorted(unknown))}. "
            "Restart it to load alerts.yml: docker compose restart prometheus"
        )
    active = active_alerts(alert_states())
    if active:
        raise SystemExit(
            f"These alerts are active from an earlier run: {active}. "
            "Wait until they resolve or restart Prometheus: docker compose restart prometheus"
        )
    try:
        scrape()
    except OSError:
        return
    raise SystemExit("Port 18080 answers already. Stop the other benchmark first.")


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


def active_alerts(states: dict[str, str]) -> dict[str, str]:
    return {name: state for name, state in states.items() if state != "inactive"}


def shift(
    times: dict[str, dict[str, float | None]], origin: float
) -> dict[str, dict[str, float | None]]:
    return {
        name: {key: None if value is None else value - origin for key, value in values.items()}
        for name, values in times.items()
    }


def seconds(value: float | None) -> str:
    return "never" if value is None else f"{value:.1f} s"


def total_seconds(args: argparse.Namespace) -> int:
    if args.scenario == "outage":
        return int(args.baseline + args.outage + args.recovery)
    return int(args.load)


def benchmark_command(args: argparse.Namespace, report: Path, total: int) -> list[str]:
    command = [
        sys.executable,
        str(BENCHMARK),
        "--dim",
        str(args.dim),
        "--entities",
        str(args.entities),
        "--rates",
        str(args.rate),
        "--duration",
        str(total - base.WARMUP + base.STOP_ALLOWANCE),
        "--repeats",
        "1",
        "--warmup",
        str(base.WARMUP),
        "--budget-ms",
        str(args.budget_ms),
        "--output",
        str(report),
    ]
    if args.connections is not None:
        command += ["--connections", str(args.connections)]
    if args.redis_pool_size is not None:
        command += ["--redis-pool-size", str(args.redis_pool_size)]
    return command


def alert_times(alert_log: AlertLog, after: float) -> dict[str, dict[str, float | None]]:
    result: dict[str, dict[str, float | None]] = {}
    for name in ALERTS:
        series = [(t, states[name]) for t, states in alert_log]
        pending = base.first_state(series, "pending", after)
        firing = base.first_state(series, "firing", after)
        resolved = base.first_state(series, "inactive", firing) if firing is not None else None
        result[name] = {"pending": pending, "firing": firing, "resolved": resolved}
    return result


def per_minute(timeline: base.Timeline, step: float = 60.0) -> list[dict[str, Any]]:
    if not timeline:
        return []
    end = timeline[-1][0]
    rows: list[dict[str, Any]] = []
    begin = 0.0
    while begin + step <= end:
        summary = base.window(timeline, begin, begin + step)
        if summary:
            p99 = summary["p99_seconds"]
            row: dict[str, Any] = {
                "from_s": begin,
                "entries": summary["entries"],
                "share_backend_error": summary["share_backend_error"],
                "p99_ms": None if p99 is None else p99 * 1000,
            }
            lag = lag_window(timeline, begin, begin + step)
            if lag is not None:
                row["lag"] = lag
            rows.append(row)
        begin += step
    return rows


def evaluate_outage(
    timeline: base.Timeline,
    alert_log: AlertLog,
    events: dict[str, float],
    *,
    budget_ms: float,
    recovery_limit: int,
) -> dict[str, Any]:
    stopped = events["store_stopped"]
    returned = events["store_stop_returned"]
    started = events["store_started"]
    end = timeline[-1][0]
    recovered = base.recovery_time(timeline, started)
    baseline = base.window(timeline, base.WARMUP + base.GRACE, stopped - 1)
    outage = base.window(timeline, returned + base.GRACE, started - 1)
    after_begin = started + max(30.0, (recovered or 0.0) + 5.0)
    after = base.window(timeline, after_begin, end)
    times = alert_times(alert_log, stopped)
    firing = times["EmbeddingServiceBackendErrors"]["firing"]
    share = outage["share_backend_error"] if outage else None
    p99 = outage["p99_seconds"] if outage else None
    by_status = outage["by_status"] if outage else {}
    checks = {
        "no_ok_or_missing_during_outage": bool(outage)
        and by_status.get("ok", 0.0) == 0
        and by_status.get("missing", 0.0) == 0,
        "backend_error_share_at_least_99_percent": share is not None and share >= 0.99,
        "p99_within_budget": p99 is not None and p99 <= budget_ms / 1000,
        "alert_firing_within_60s_after_the_store_start": firing is not None
        and firing <= started + 60,
        f"back_to_ok_within_{recovery_limit}s": recovered is not None
        and recovered <= recovery_limit,
    }
    result: dict[str, Any] = {
        "events": events,
        "first_backend_error_s": base.first_error_after(timeline, stopped),
        "recovered_s": recovered,
        "baseline": baseline,
        "outage": outage,
        "after": after,
        "alerts": times,
        "alerts_after_stop": shift(times, stopped),
        "alerts_after_start": shift(times, started),
        "checks": checks,
    }
    lag = lag_window(timeline, base.WARMUP + base.GRACE, stopped - 1)
    if lag is not None:
        result["baseline_lag"] = lag
    return result


def evaluate_overload(timeline: base.Timeline, alert_log: AlertLog) -> dict[str, Any]:
    end = timeline[-1][0]
    result: dict[str, Any] = {
        "load_seconds": end,
        "steady": base.window(timeline, base.WARMUP + base.GRACE, end),
        "alerts": alert_times(alert_log, 0.0),
    }
    lag = lag_window(timeline, base.WARMUP + base.GRACE, end)
    if lag is not None:
        result["steady_lag"] = lag
    return result


def write_csv(path: Path, timeline: base.Timeline, alert_log: AlertLog) -> None:
    names = sorted({name for _, sample in timeline for name in sample["statuses"]})
    with path.open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["t_s", *names, *ALERTS])
        index = 0
        current = {name: "unknown" for name in ALERTS}
        for t, sample in timeline:
            while index < len(alert_log) and alert_log[index][0] <= t:
                current = alert_log[index][1]
                index += 1
            counts = [sample["statuses"].get(name, 0.0) for name in names]
            writer.writerow([f"{t:.1f}", *counts, *[current[a] for a in ALERTS]])


def drive(
    args: argparse.Namespace, command: list[str]
) -> tuple[base.Timeline, AlertLog, dict[str, float]]:
    timeline: base.Timeline = []
    alert_log: AlertLog = []
    events: dict[str, float] = {}
    process = subprocess.Popen(command, stdout=subprocess.DEVNULL)
    try:
        t0 = wait_for_load(process)
        last_alert = -10.0
        while process.poll() is None:
            now = time.monotonic() - t0
            if args.scenario == "outage":
                if "store_stopped" not in events and now >= args.baseline:
                    events["store_stopped"] = now
                    base.compose("redis", "stop", "-t", "60", "redis")
                    events["store_stop_returned"] = time.monotonic() - t0
                elif (
                    "store_stop_returned" in events
                    and "store_started" not in events
                    and now >= events["store_stop_returned"] + args.outage
                ):
                    events["store_started"] = now
                    base.compose("redis", "start", "redis")
            now = time.monotonic() - t0
            try:
                timeline.append((now, scrape()))
            except OSError:
                pass
            if now - last_alert >= 5:
                alert_log.append((now, alert_states()))
                last_alert = now
            time.sleep(1)
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=30)
        base.compose("redis", "start", "redis", check=False)
    return timeline, alert_log, events


def print_summary(result: dict[str, Any]) -> None:
    if "alerts_after_stop" in result:
        for name in result["alerts"]:
            stop = result["alerts_after_stop"][name]
            start = result["alerts_after_start"][name]
            print(
                f"{name}: pending {seconds(stop['pending'])} and firing {seconds(stop['firing'])} "
                f"after the stop, resolved {seconds(start['resolved'])} after the start"
            )
    else:
        for name, times in result["alerts"].items():
            print(
                f"{name}: pending {seconds(times['pending'])}, firing {seconds(times['firing'])}, "
                f"resolved {seconds(times['resolved'])}, counted from the start of the load"
            )
    lag = result.get("steady_lag") or result.get("baseline_lag")
    if lag:
        print(describe_lag(lag))
    for name, passed in result.get("checks", {}).items():
        print(f"{'PASS' if passed else 'FAIL'}  {name}")


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--scenario", choices=("outage", "overload"), default="outage")
    parser.add_argument("--dim", type=int, default=128)
    parser.add_argument("--rate", type=int, default=1000)
    parser.add_argument("--entities", type=int, default=20_000)
    parser.add_argument("--baseline", type=int, default=60, help="outage: seconds before the stop")
    parser.add_argument("--outage", type=int, default=180)
    parser.add_argument("--recovery", type=int, default=180)
    parser.add_argument("--load", type=int, default=720, help="overload: seconds of load")
    parser.add_argument("--recovery-limit", type=int, default=60)
    parser.add_argument(
        "--connections",
        type=int,
        default=None,
        help="connections per load worker, at most rate per worker / 10 (default of the benchmark)",
    )
    parser.add_argument(
        "--redis-pool-size",
        type=int,
        default=None,
        help="connections of the service to Redis (default of the service: 40)",
    )
    parser.add_argument("--budget-ms", type=float, default=50.0)
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    total = total_seconds(args)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    suffix = "" if args.connections is None else f"-c{args.connections}"
    if args.redis_pool_size is not None:
        suffix += f"-p{args.redis_pool_size}"
    prefix = f"embedding-{args.scenario}-dim{args.dim}-{args.rate}rps{suffix}-{stamp}"
    benchmark_report = base.OUTPUT_DIR / f"{prefix}-benchmark.json"
    command = benchmark_command(args, benchmark_report, total)
    if args.scenario == "outage":
        print(
            f"Plan: {args.baseline} s load, Redis stopped for {args.outage} s, "
            f"{args.recovery} s after, back to ok within {args.recovery_limit} s."
        )
    else:
        print(f"Plan: {total} s of load at {args.rate} req/s with {args.dim} numbers per vector.")
    print("Benchmark:", " ".join(command))
    if args.dry_run:
        return 0
    base.OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    preflight()

    timeline, alert_log, events = drive(args, command)
    if len(timeline) < 10 or (args.scenario == "outage" and "store_started" not in events):
        print("The drill did not run through. See the benchmark output.", file=sys.stderr)
        return 1
    if args.scenario == "outage":
        result = evaluate_outage(
            timeline,
            alert_log,
            events,
            budget_ms=args.budget_ms,
            recovery_limit=args.recovery_limit,
        )
    else:
        result = evaluate_overload(timeline, alert_log)
    report = {
        "generated_at": datetime.now(UTC).isoformat(),
        "args": vars(args),
        "result": result,
        "per_minute": per_minute(timeline),
        "alert_log": alert_log,
    }
    (base.OUTPUT_DIR / f"{prefix}.json").write_text(json.dumps(report, indent=2))
    write_csv(base.OUTPUT_DIR / f"{prefix}.csv", timeline, alert_log)
    print_summary(result)
    print(f"Wrote {base.OUTPUT_DIR / prefix}.json", file=sys.stderr)
    return 0 if all(result.get("checks", {}).values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
