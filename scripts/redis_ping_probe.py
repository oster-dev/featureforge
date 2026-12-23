"""Ping Redis from a process outside of the service and record every slow answer (ADR-016).

The service reports a burst of timeouts that no collection of the garbage collector and no late
wake-up of its event loop explains. This probe asks Redis from another process, so a slow answer
at the same second as a burst points to Redis, the network of Docker or the host. A wake-up of the
probe that is late is its own row, so a stall of the probe does not count as a slow Redis.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import gc
import time
from pathlib import Path

from redis.asyncio import Redis
from redis.exceptions import RedisError


async def probe(
    url: str, interval_s: float, threshold_s: float, duration_s: float, output: Path
) -> dict[str, float]:
    client = Redis.from_url(url, socket_timeout=1.0, socket_connect_timeout=1.0)
    pings = slow = late_wakeups = 0
    worst = 0.0
    try:
        await client.ping()
        gc.collect()
        gc.freeze()
        gc.disable()
        start = time.perf_counter()
        expected = start
        window_end = int(time.time()) + 1
        window_max = 0.0
        with output.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle)
            writer.writerow(["epoch_s", "kind", "milliseconds"])
            while True:
                expected += interval_s
                await asyncio.sleep(max(0.0, expected - time.perf_counter()))
                started = time.perf_counter()
                wall = time.time()
                if started - start >= duration_s:
                    break
                late = started - expected
                if late >= threshold_s:
                    late_wakeups += 1
                    writer.writerow([f"{wall:.3f}", "probe_late", f"{late * 1000:.1f}"])
                if late > interval_s:
                    expected = started
                failed = ""
                try:
                    await client.ping()
                except (RedisError, OSError) as error:
                    failed = type(error).__name__
                rtt = time.perf_counter() - started
                pings += 1
                window_max = max(window_max, rtt)
                worst = max(worst, rtt)
                if failed or rtt >= threshold_s:
                    slow += 1
                    kind = f"error:{failed}" if failed else "rtt"
                    writer.writerow([f"{wall:.3f}", kind, f"{rtt * 1000:.1f}"])
                if wall >= window_end:
                    writer.writerow([window_end - 1, "max_rtt", f"{window_max * 1000:.1f}"])
                    handle.flush()
                    window_max = 0.0
                    window_end = int(wall) + 1
    finally:
        gc.enable()
        await client.connection_pool.disconnect()
    return {
        "pings": pings,
        "slow_answers": slow,
        "late_wakeups": late_wakeups,
        "worst_ms": worst * 1000,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--redis-url", default="redis://localhost:6379/0")
    parser.add_argument("--interval-ms", type=float, default=5.0)
    parser.add_argument("--threshold-ms", type=float, default=10.0)
    parser.add_argument("--duration", type=float, default=3600.0, help="seconds")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = asyncio.run(
        probe(
            args.redis_url,
            args.interval_ms / 1000,
            args.threshold_ms / 1000,
            args.duration,
            args.output,
        )
    )
    print(
        f"{result['pings']:.0f} pings, {result['slow_answers']:.0f} slow answers, "
        f"{result['late_wakeups']:.0f} late wake-ups of the probe, "
        f"worst answer {result['worst_ms']:.1f} ms"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
