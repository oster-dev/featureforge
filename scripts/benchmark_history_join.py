"""Benchmark: the Spark backfill and the published-as-of join at scale (ADR-014).

Each run generates synthetic data with Spark, writes it as Parquet into a work directory and
measures one scenario in its own process:

    python scripts/benchmark_history_join.py --scenario join --rows 50000000 --output r.jsonl
    python scripts/benchmark_history_join.py --scenario backfill --rows 50000000 --output r.jsonl
    python scripts/benchmark_history_join.py --table r.jsonl

join:     published_as_of_frame over a history of --rows versions (--per-entity versions of
          each entity) and --observations observations. The history is a Parquet frame, so
          the Iceberg scan is not part of the time. The join is the function of the CLI.
backfill: backfill_spec over --rows events (--per-entity events of each user in --days days)
          and --observations observations. The events are a Spark frame, so the Python
          ingestion of the CLI (one object per event) is not part of the time.

The time covers the read of the Parquet input, the computation and the write of the result.
The peak memory is the resident memory of this process and the JVM below it, sampled twice a
second. The generation of the data runs in the same JVM before the measurement.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import shutil
import tempfile
import threading
import time
from datetime import UTC, datetime
from pathlib import Path

import psutil
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from featureforge.spec.loader import load_spec
from featureforge.spec.model import FeatureSpec, UpdatePolicy
from featureforge.spec.spark_backfill import backfill_spec, events_to_frame
from featureforge.streaming.contracts.feature_record import record_fields, sequence_names
from featureforge.streaming.published_spark import published_as_of_frame

DEFAULT_SPEC = "feature_repo/specs/user_skip_rate_24h.yaml"
BASE_US = int(datetime(2026, 1, 1, tzinfo=UTC).timestamp()) * 1_000_000
DAY_US = 86_400_000_000
USER = "user%09d"


class PeakMemory:
    """Sample the resident memory of this process and its children."""

    def __init__(self, interval: float = 0.5) -> None:
        self._process = psutil.Process()
        self._interval = interval
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._peak = 0

    def _sample(self) -> None:
        total = 0
        for process in [self._process, *self._process.children(recursive=True)]:
            try:
                total += process.memory_info().rss
            except psutil.Error:
                continue
        self._peak = max(self._peak, total)

    def _run(self) -> None:
        while not self._stop.is_set():
            self._sample()
            self._stop.wait(self._interval)

    def __enter__(self) -> PeakMemory:
        self._thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self._stop.set()
        self._thread.join()
        self._sample()

    @property
    def peak_gb(self) -> float:
        return self._peak / 1024**3


def create_session(driver_memory: str, shuffle_partitions: int, local_dir: Path) -> SparkSession:
    return (
        SparkSession.builder.master("local[*]")
        .appName("featureforge-benchmark-history-join")
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.local.dir", str(local_dir))
        .getOrCreate()
    )


def write_events(spark: SparkSession, path: Path, rows: int, per_user: int, days: int) -> int:
    users = max(rows // per_user, 1)
    step = days * DAY_US // per_user
    frame = (
        spark.range(rows)
        .select(
            F.expr("format_string('00000000-0000-4000-8000-%012x', id)").alias("event_id"),
            F.expr(f"{BASE_US} + (id div {users}) * {step} + (id % 997) * 1000000").alias(
                "event_time_us"
            ),
            F.expr(f"format_string('{USER}', id % {users})").alias("user_id"),
            F.expr("format_string('content%06d', (id * 31) % 5000)").alias("content_id"),
            F.expr("case when id % 4 = 0 then 'skip' else 'play' end").alias("event_type"),
            F.expr("id % 300").alias("play_seconds"),
            F.lit("web").alias("source"),
            F.lit("v1").alias("schema_version"),
        )
        .withColumn("ingested_at_us", F.col("event_time_us") + 1_000_000)
    )
    frame.write.mode("overwrite").parquet(str(path))
    return users


def write_observations(
    spark: SparkSession,
    path: Path,
    key: str,
    count: int,
    entities: int,
    start_us: int,
    span_us: int,
) -> None:
    spark.range(count).select(
        F.expr(f"format_string('{USER}', (id * 7919) % {entities})").alias(key),
        F.expr(
            f"timestamp_micros({start_us} + (id * 104729) % 1000003 * {span_us} div 1000003)"
        ).alias("observation_time"),
    ).write.mode("overwrite").parquet(str(path))


def write_history(
    spark: SparkSession, path: Path, spec: FeatureSpec, rows: int, per_entity: int, days: int
) -> int:
    key, counters, derived = record_fields(spec)
    entities = max(rows // per_entity, 1)
    step = days * DAY_US // per_entity
    columns = [
        F.expr(f"format_string('{USER}', id % {entities})").alias(key),
        F.expr(f"{BASE_US} + (id div {entities}) * {step} + (id % 997) * 1000000").alias("_pub_us"),
        F.expr("format_string('u%012x', id)").alias("update_id"),
        *(
            F.expr(f"(id div {entities}) * {index + 1} + 1").cast("long").alias(name)
            for index, name in enumerate(counters)
        ),
        *(F.expr("cast(id % 100 as double) / 100").alias(name) for name in derived),
    ]
    frame = (
        spark.range(rows)
        .select(*columns)
        .withColumn("published_at", F.timestamp_micros("_pub_us"))
        .withColumn("observation_time", F.timestamp_micros(F.col("_pub_us") - 60_000_000))
        .drop("_pub_us")
    )
    frame.write.mode("overwrite").parquet(str(path))
    return entities


def to_event_frame(spark: SparkSession, raw: DataFrame) -> DataFrame:
    """Give the generated events the columns that events_to_frame gives validated events."""
    target = events_to_frame(spark, []).schema
    frame = raw
    for field in target.fields:
        if field.name not in frame.columns:
            source = f"{field.name}_us"
            if source not in frame.columns:
                raise ValueError(f"cannot derive the events column {field.name}")
            frame = frame.withColumn(field.name, F.timestamp_micros(source))
    return frame.select(*target.names)


def make_hot(
    frame: DataFrame, key: str, share: int, hot_key: str, hash_columns: list[str]
) -> DataFrame:
    """Move `share` percent of the rows, picked by a hash, to the entity `hot_key`."""
    bucket = F.abs(F.hash(*(F.col(name) for name in hash_columns))) % 100
    return frame.withColumn(key, F.when(bucket < share, F.lit(hot_key)).otherwise(F.col(key)))


def build_join(spark: SparkSession, spec: FeatureSpec, work: Path, args) -> tuple[DataFrame, dict]:
    key = record_fields(spec)[0]
    entities = write_history(spark, work / "history", spec, args.rows, args.per_entity, args.days)
    span = args.days * DAY_US
    write_observations(
        spark, work / "observations", key, args.observations, entities, BASE_US, span
    )
    history = spark.read.parquet(str(work / "history"))
    observations = spark.read.parquet(str(work / "observations"))
    if args.hot_share:
        hot_key = history.select(key).first()[0]
        history = make_hot(history, key, args.hot_share, hot_key, ["update_id"])
        observations = make_hot(
            observations, key, args.hot_share, hot_key, [key, "observation_time"]
        )
    result = published_as_of_frame(spec, history, observations)
    return result, {"entities": entities, "hot_share": args.hot_share}


def build_backfill(
    spark: SparkSession, spec: FeatureSpec, work: Path, args
) -> tuple[DataFrame, dict]:
    key = spec.keys[0]
    users = write_events(spark, work / "events", args.rows, args.per_entity, args.days)
    span = (args.days - 1) * DAY_US
    write_observations(
        spark, work / "observations", key, args.observations, users, BASE_US + DAY_US, span
    )
    events = to_event_frame(spark, spark.read.parquet(str(work / "events")))
    observations = spark.read.parquet(str(work / "observations"))
    return backfill_spec(spec, events, observations), {"entities": users}


def print_table(path: str) -> None:
    results = [json.loads(line) for line in Path(path).read_text().splitlines() if line.strip()]
    print(
        "| Scenario | Input rows | Observations | Result rows | Seconds | Input rows/s | Peak GB |"
    )
    print("|---|---:|---:|---:|---:|---:|---:|")
    for r in sorted(results, key=lambda r: (r["scenario"], r["rows"])):
        print(
            f"| {r['scenario']} | {r['rows']:,} | {r['observations']:,} | {r['result_rows']:,} "
            f"| {r['seconds']:.1f} | {r['rows'] / r['seconds']:,.0f} | {r['peak_gb']:.1f} |"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--scenario", choices=["join", "backfill"])
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--observations", type=int, default=1_000_000)
    parser.add_argument("--per-entity", type=int, default=None)
    parser.add_argument(
        "--hot-share",
        type=int,
        default=0,
        metavar="PERCENT",
        help="join only: move this percent of the versions and of the observations to one entity",
    )
    parser.add_argument("--days", type=int, default=7)
    parser.add_argument("--spec", default=DEFAULT_SPEC)
    parser.add_argument("--driver-memory", default="12g")
    parser.add_argument("--shuffle-partitions", type=int, default=200)
    parser.add_argument("--workdir", default=None)
    parser.add_argument("--keep", action="store_true")
    parser.add_argument("--output", default=None)
    parser.add_argument("--table", default=None)
    parser.add_argument(
        "--explain", action="store_true", help="print the physical plan of the run and exit"
    )
    parser.add_argument(
        "--conf",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="set a Spark SQL setting before the run, repeatable",
    )
    args = parser.parse_args()
    if args.table:
        print_table(args.table)
        return
    if args.scenario is None:
        parser.error("--scenario or --table is required")
    if args.per_entity is None:
        args.per_entity = 20 if args.scenario == "join" else 140
    if not 0 <= args.hot_share <= 100:
        parser.error("--hot-share must be between 0 and 100")
    if args.hot_share and args.scenario != "join":
        parser.error("--hot-share applies to the join scenario only")

    spec = load_spec(args.spec)
    if len(spec.keys) != 1 or sequence_names(spec):
        raise SystemExit("the benchmark supports one entity key and no sequence aggregation")
    if args.scenario == "join" and spec.online.update_policy is UpdatePolicy.WINDOW_REPLACE:
        raise SystemExit("the benchmark does not generate the events-seen column")

    work = Path(tempfile.mkdtemp(prefix="ff-bench-", dir=args.workdir))
    spark = create_session(args.driver_memory, args.shuffle_partitions, work)
    try:
        for item in args.conf:
            conf_key, _, conf_value = item.partition("=")
            spark.conf.set(conf_key, conf_value)
        build = build_join if args.scenario == "join" else build_backfill
        started = time.perf_counter()
        result, extra = build(spark, spec, work, args)
        generation = time.perf_counter() - started
        if args.explain:
            result.explain(mode="formatted")
            return
        spark.range(1).count()
        output = work / "result"
        with PeakMemory() as memory:
            started = time.perf_counter()
            result.write.mode("overwrite").parquet(str(output))
            seconds = time.perf_counter() - started
        record = {
            "scenario": args.scenario,
            "rows": args.rows,
            "observations": args.observations,
            "per_entity": args.per_entity,
            "days": args.days,
            "result_rows": spark.read.parquet(str(output)).count(),
            "seconds": round(seconds, 2),
            "generation_seconds": round(generation, 2),
            "peak_gb": round(memory.peak_gb, 2),
            "driver_memory": args.driver_memory,
            "shuffle_partitions": args.shuffle_partitions,
            "conf": args.conf,
            "spark": spark.version,
            "cpus": os.cpu_count(),
            "ram_gb": round(psutil.virtual_memory().total / 1024**3),
            "platform": platform.platform(),
            **extra,
        }
    finally:
        spark.stop()
        if not args.keep:
            shutil.rmtree(work, ignore_errors=True)
    print(json.dumps(record))
    if args.output:
        with open(args.output, "a") as handle:
            handle.write(json.dumps(record) + "\n")


if __name__ == "__main__":
    main()
