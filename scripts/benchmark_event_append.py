"""Benchmark: append events to the event fact table (ADR-015, ADR-020).

The script fills a table in a temporary SQLite catalog with a growing number of events,
one append per UTC day, and measures EventLog.append for a batch of new events and for a
batch of events the table already holds. The second run is almost only the lookup by
event_id, the first adds the write. It also reports how many data files the lookup reads.

    python scripts/benchmark_event_append.py --sizes 10000,100000,1000000 --repeats 3

With --compact the script writes --appends-per-day appends for every day and measures. It then
runs the compaction of ADR-020 (python -m featureforge.streaming.table_maintenance, which needs
Spark and Java) on the settled days and measures again on the same table. The compaction time
includes the start of Spark.

    python scripts/benchmark_event_append.py --sizes 100000 --days 30 --appends-per-day 10 --compact

The event ids are random, so the file statistics cannot prune them. The numbers describe
one process on a local disk. Compare the growth with the table size, not the absolute time.
"""

from __future__ import annotations

import argparse
import platform
import statistics
import subprocess
import sys
import tempfile
import time
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyiceberg
from pyiceberg.expressions import In

from featureforge.streaming.contracts.events import InteractionEventV1
from featureforge.streaming.event_log import EventLog, event_arrow_schema, event_row
from featureforge.streaming.history import open_local_catalog

BASE = datetime(2026, 1, 1, tzinfo=UTC)


def sample_event() -> InteractionEventV1:
    return InteractionEventV1(
        event_id=uuid.UUID(int=1),
        event_time=BASE,
        ingested_at=BASE,
        user_id="user_1",
        content_id="content_1",
        event_type="play",
        play_seconds=30,
        source="web",
        schema_version="v1",
    )


def make_events(
    rng: np.random.Generator, template: InteractionEventV1, count: int, day_start: datetime
) -> list[InteractionEventV1]:
    offsets = rng.integers(0, 86_400, count)
    return [
        template.model_copy(
            update={
                "event_id": uuid.UUID(bytes=rng.bytes(16)),
                "event_time": day_start + timedelta(seconds=int(offset)),
            }
        )
        for offset in offsets
    ]


def fill(
    log: EventLog,
    rng: np.random.Generator,
    template: InteractionEventV1,
    rows: int,
    days: int,
    batch: int,
    appends_per_day: int = 1,
) -> tuple[int, list[InteractionEventV1]]:
    per_day = rows // days
    chunk = per_day // appends_per_day
    if chunk < 1:
        raise ValueError("too few rows for the number of appends per day")
    sample: list[InteractionEventV1] = []
    for day in range(days):
        events = make_events(rng, template, per_day, BASE + timedelta(days=day))
        if day == 0:
            sample = events[:batch]
        for index in range(appends_per_day):
            part = events[index * chunk : (index + 1) * chunk]
            table = pa.Table.from_pylist(
                [event_row(event) for event in part], schema=event_arrow_schema()
            )
            log.table.append(table)
    return chunk * appends_per_day * days, sample


def files(table, ids: list[str] | None = None) -> int:
    scan = table.scan() if ids is None else table.scan(row_filter=In("event_id", ids))
    return len(list(scan.plan_files()))


def phase(
    log: EventLog,
    rng: np.random.Generator,
    template: InteractionEventV1,
    sample: list[InteractionEventV1],
    ids: list[str],
    batch: int,
    repeats: int,
    day: int,
) -> dict[str, Any]:
    log.table.refresh()
    files_total = files(log.table)
    files_read = files(log.table, ids)

    assert log.append(sample) == 0
    new_times: list[float] = []
    duplicate_times: list[float] = []
    for _ in range(repeats):
        fresh = make_events(rng, template, batch, BASE + timedelta(days=day))
        start = time.perf_counter()
        added = log.append(fresh)
        new_times.append(time.perf_counter() - start)
        assert added == batch

        start = time.perf_counter()
        added = log.append(sample)
        duplicate_times.append(time.perf_counter() - start)
        assert added == 0

    return {
        "files_total": files_total,
        "files_read": files_read,
        "new_median": statistics.median(new_times),
        "new_min": min(new_times),
        "new_max": max(new_times),
        "duplicate_median": statistics.median(duplicate_times),
        "duplicate_min": min(duplicate_times),
        "duplicate_max": max(duplicate_times),
    }


def compact_events(root: Path, now: datetime) -> float:
    start = time.perf_counter()
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "featureforge.streaming.table_maintenance",
            "--events-root",
            str(root),
            "--now",
            now.isoformat(),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(result.stderr[-2000:])
    return time.perf_counter() - start


def measure(
    rows: int,
    days: int,
    batch: int,
    repeats: int,
    appends_per_day: int = 1,
    compact: bool = False,
) -> dict[str, Any]:
    rng = np.random.default_rng(0)
    template = sample_event()
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        log = EventLog(open_local_catalog(root))
        print(f"filling {rows:,} events", file=sys.stderr)
        stored, sample = fill(log, rng, template, rows, days, batch, appends_per_day)
        ids = [str(event.event_id) for event in sample]
        result = phase(log, rng, template, sample, ids, batch, repeats, days)
        result["rows"] = stored
        if compact:
            print("compacting", file=sys.stderr)
            result["compaction_seconds"] = compact_events(root, BASE + timedelta(days=days + 1))
            result["compacted"] = phase(log, rng, template, sample, ids, batch, repeats, days + 1)
    return result


def timing(result: dict[str, Any], name: str) -> str:
    return f"{result[name + '_median']:.2f} ({result[name + '_min']:.2f} to {result[name + '_max']:.2f})"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else "")
    parser.add_argument("--sizes", default="10000,100000,1000000")
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--batch", type=int, default=1000)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--appends-per-day", type=int, default=1)
    parser.add_argument("--compact", action="store_true")
    args = parser.parse_args()

    results = [
        measure(int(size), args.days, args.batch, args.repeats, args.appends_per_day, args.compact)
        for size in args.sizes.split(",")
    ]
    if args.appends_per_day == 1:
        layout = f"{args.days} daily appends"
    else:
        layout = f"{args.days} days with {args.appends_per_day} appends each"
    print(
        f"Python {platform.python_version()}, pyiceberg {pyiceberg.__version__}, "
        f"{platform.platform()}, {layout}, batch of {args.batch:,}, "
        f"{args.repeats} repeats"
    )
    print()
    new_header = f"New {args.batch:,} events: median s (min to max)"
    duplicate_header = f"Duplicate {args.batch:,} events: median s (min to max)"
    if not args.compact:
        print(
            f"| Rows in table | Data files | Files read by the lookup "
            f"| {new_header} | {duplicate_header} |"
        )
        print("|---:|---:|---:|---:|---:|")
        for r in results:
            print(
                f"| {r['rows']:,} | {r['files_total']} | {r['files_read']} "
                f"| {timing(r, 'new')} | {timing(r, 'duplicate')} |"
            )
        return
    print(
        f"| Rows in table | Phase | Data files | Files read by the lookup "
        f"| {new_header} | {duplicate_header} |"
    )
    print("|---:|---|---:|---:|---:|---:|")
    for r in results:
        for label, part in (("before compaction", r), ("after compaction", r["compacted"])):
            print(
                f"| {r['rows']:,} | {label} | {part['files_total']} | {part['files_read']} "
                f"| {timing(part, 'new')} | {timing(part, 'duplicate')} |"
            )
    print()
    times = ", ".join(f"{r['compaction_seconds']:.1f} s" for r in results)
    print(f"Compaction wall time, including the start of Spark: {times}")


if __name__ == "__main__":
    main()
