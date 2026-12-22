"""Measure the CPU cost of the event loop lag watcher on an otherwise idle loop.

The real watch_event_loop_lag runs with a real Prometheus histogram and the real buckets. Each round
measures the CPU time of this process over the same time without and with the watcher, in
alternating order. The cost under load is not measured: a busy loop is awake anyway.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import platform
import statistics
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import benchmark_feature_serving as bench
from prometheus_client import CollectorRegistry, Histogram

from featureforge.service_metrics import LAG_BUCKETS, LAG_INTERVAL, watch_event_loop_lag


class Sink:
    def __init__(self) -> None:
        self.histogram = Histogram(
            "lag_seconds", "Lag.", buckets=LAG_BUCKETS, registry=CollectorRegistry()
        )
        self.count = 0

    def record_loop_lag(self, seconds: float) -> None:
        self.count += 1
        self.histogram.observe(seconds)


async def idle(seconds: float, watch: bool) -> tuple[float, int]:
    sink = Sink()
    task = asyncio.create_task(watch_event_loop_lag(sink)) if watch else None  # type: ignore[arg-type]
    await asyncio.sleep(0)
    start = time.process_time()
    await asyncio.sleep(seconds)
    cpu = time.process_time() - start
    if task is not None:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    return cpu, sink.count


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=float, default=20.0)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--output", type=Path, default=Path("output/benchmarks/watcher-cost.json"))
    args = parser.parse_args(argv)
    asyncio.run(idle(1.0, True))
    asyncio.run(idle(1.0, False))
    rounds: list[dict[str, float | int | str]] = []
    for number in range(1, args.rounds + 1):
        order = (False, True) if number % 2 else (True, False)
        results = {watch: asyncio.run(idle(args.seconds, watch)) for watch in order}
        cpu_without = results[False][0]
        cpu_with, wakeups = results[True]
        extra = cpu_with - cpu_without
        row: dict[str, float | int | str] = {
            "round": number,
            "order": "without, with" if order[0] is False else "with, without",
            "cpu_without_s": cpu_without,
            "cpu_with_s": cpu_with,
            "wakeups": wakeups,
            "extra_cpu_ms_per_s": 1000 * extra / args.seconds,
            "us_per_wakeup": 1e6 * extra / wakeups,
        }
        rounds.append(row)
        print(
            f"round {number} ({row['order']}): {wakeups} wake-ups, "
            f"{row['extra_cpu_ms_per_s']:.3f} ms CPU per s, {row['us_per_wakeup']:.1f} us per wake-up"
        )
    median_ms = statistics.median(float(r["extra_cpu_ms_per_s"]) for r in rounds)
    median_us = statistics.median(float(r["us_per_wakeup"]) for r in rounds)
    report = {
        "generated_at": datetime.now(UTC).isoformat(),
        "git": bench.git_state(),
        "python": sys.version.split()[0],
        "platform": platform.platform(),
        "interval_s": LAG_INTERVAL,
        "seconds_per_round": args.seconds,
        "rounds": rounds,
        "median_us_per_wakeup": median_us,
        "median_extra_cpu_ms_per_s": median_ms,
        "median_share_of_one_core_percent": median_ms / 10,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2))
    print(
        f"median: {median_us:.1f} us per wake-up, {median_ms:.3f} ms CPU per s, "
        f"{median_ms / 10:.3f} percent of one core"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
