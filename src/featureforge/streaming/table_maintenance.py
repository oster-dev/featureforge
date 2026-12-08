"""Compact the settled days of the Iceberg event table with Spark (ADR-020).

The writer appends one file per flush. The compaction rewrites the small files of every day
before today (UTC) into larger ones. The current day is left alone, because the writer appends to
it. The compaction removes no snapshot, so a dataset pinned at a snapshot stays readable.
"""

from __future__ import annotations

import argparse
import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession

from featureforge.streaming.event_log import EVENT_TABLE, PARTITION_NAME, PARTITION_SOURCE
from featureforge.streaming.history import CATALOG_NAME, SPARK_PACKAGES, spark_catalog_config
from featureforge.streaming.history import PARTITION_NAME as HISTORY_PARTITION_NAME

ICEBERG_EXTENSIONS = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
DEFAULT_MIN_INPUT_FILES = 2
DEFAULT_EXPIRE_AFTER_DAYS = 2
DEFAULT_RETAIN_LAST = 10
DEFAULT_ORPHAN_HOURS = 72
MIN_ORPHAN_HOURS = 24
HISTORY_PARTITION_SOURCE = "published_at"
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*")


def start_of_day(now: datetime) -> datetime:
    """Return the start of the UTC day of now. Days before it are settled."""
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    return now.astimezone(UTC).replace(hour=0, minute=0, second=0, microsecond=0)


def _identifier(value: str) -> str:
    if not _IDENTIFIER.fullmatch(value):
        raise ValueError(f"not a table or catalog identifier: {value!r}")
    return value


def _min_input_files(value: int) -> int:
    if value < 2:
        raise ValueError("min_input_files must be at least 2")
    return value


def compaction_statement(
    now: datetime,
    table: str = EVENT_TABLE,
    catalog: str = CATALOG_NAME,
    min_input_files: int = DEFAULT_MIN_INPUT_FILES,
    history: bool = False,
) -> str:
    """Return the rewrite_data_files call for every day before today."""
    cutoff = start_of_day(now).strftime("%Y-%m-%d %H:%M:%S")
    source = HISTORY_PARTITION_SOURCE if history else PARTITION_SOURCE
    where = f'{source} < "{cutoff}"'
    return (
        f"CALL {_identifier(catalog)}.system.rewrite_data_files("
        f"table => '{_identifier(table)}', "
        f"where => '{where}', "
        f"options => map('min-input-files', '{_min_input_files(min_input_files)}'))"
    )


def candidates_statement(
    now: datetime,
    table: str = EVENT_TABLE,
    catalog: str = CATALOG_NAME,
    min_input_files: int = DEFAULT_MIN_INPUT_FILES,
    history: bool = False,
) -> str:
    """Return the query for the settled days that hold enough data files to be rewritten."""
    day = start_of_day(now).strftime("%Y-%m-%d")
    name = HISTORY_PARTITION_NAME if history else PARTITION_NAME
    column = f"partition.{name}"
    return (
        f"SELECT {column} AS day, count(*) AS files "
        f"FROM {_identifier(catalog)}.{_identifier(table)}.files "
        f"WHERE content = 0 AND {column} < DATE '{day}' "
        f"GROUP BY {column} HAVING count(*) >= {_min_input_files(min_input_files)} "
        f"ORDER BY day"
    )


def _expire_after_days(value: int) -> int:
    if value < 1:
        raise ValueError("expire_after_days must be at least 1")
    return value


def _retain_last(value: int) -> int:
    if value < 1:
        raise ValueError("retain_last must be at least 1")
    return value


def expiry_cutoff(now: datetime, expire_after_days: int = DEFAULT_EXPIRE_AFTER_DAYS) -> str:
    """Return the UTC moment before which an unreferenced snapshot may expire."""
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    moment = now.astimezone(UTC) - timedelta(days=_expire_after_days(expire_after_days))
    return moment.strftime("%Y-%m-%d %H:%M:%S")


def expiry_statement(
    now: datetime,
    table: str = EVENT_TABLE,
    catalog: str = CATALOG_NAME,
    expire_after_days: int = DEFAULT_EXPIRE_AFTER_DAYS,
    retain_last: int = DEFAULT_RETAIN_LAST,
) -> str:
    """Return the expire_snapshots call. Iceberg keeps every snapshot that a tag points to."""
    return (
        f"CALL {_identifier(catalog)}.system.expire_snapshots("
        f"table => '{_identifier(table)}', "
        f"older_than => TIMESTAMP '{expiry_cutoff(now, expire_after_days)}', "
        f"retain_last => {_retain_last(retain_last)})"
    )


def expiry_candidates_statement(
    now: datetime,
    table: str = EVENT_TABLE,
    catalog: str = CATALOG_NAME,
    expire_after_days: int = DEFAULT_EXPIRE_AFTER_DAYS,
    retain_last: int = DEFAULT_RETAIN_LAST,
) -> str:
    """Return the query for the snapshots that the expiry would remove."""
    base = f"{_identifier(catalog)}.{_identifier(table)}"
    return (
        f"WITH ranked AS (SELECT snapshot_id, committed_at, "
        f"row_number() OVER (ORDER BY committed_at DESC) AS age_rank FROM {base}.snapshots) "
        f"SELECT snapshot_id, committed_at FROM ranked "
        f"WHERE committed_at < TIMESTAMP '{expiry_cutoff(now, expire_after_days)}' "
        f"AND age_rank > {_retain_last(retain_last)} "
        f"AND snapshot_id NOT IN (SELECT snapshot_id FROM {base}.refs) "
        f"ORDER BY committed_at"
    )


def _orphan_hours(value: int) -> int:
    if value < MIN_ORPHAN_HOURS:
        raise ValueError(f"orphan_older_than_hours must be at least {MIN_ORPHAN_HOURS} hours")
    return value


def orphan_cutoff(now: datetime, older_than_hours: int = DEFAULT_ORPHAN_HOURS) -> str:
    """Return the UTC moment before which an unreferenced file counts as an orphan."""
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    moment = now.astimezone(UTC) - timedelta(hours=_orphan_hours(older_than_hours))
    return moment.strftime("%Y-%m-%d %H:%M:%S")


def orphan_statement(
    now: datetime,
    table: str = EVENT_TABLE,
    catalog: str = CATALOG_NAME,
    older_than_hours: int = DEFAULT_ORPHAN_HOURS,
    dry_run: bool = True,
) -> str:
    """Return the remove_orphan_files call. It lists the files only, unless dry_run is False."""
    flag = "true" if dry_run else "false"
    return (
        f"CALL {_identifier(catalog)}.system.remove_orphan_files("
        f"table => '{_identifier(table)}', "
        f"older_than => TIMESTAMP '{orphan_cutoff(now, older_than_hours)}', "
        f"dry_run => {flag})"
    )


def measure_statement(table: str = EVENT_TABLE, catalog: str = CATALOG_NAME) -> str:
    """Return the query that counts the files and snapshots of the table."""
    name = f"{_identifier(catalog)}.{_identifier(table)}"
    return (
        "SELECT "
        f"(SELECT count(*) FROM {name}.files WHERE content = 0) AS data_files, "
        f"(SELECT coalesce(sum(file_size_in_bytes), 0) FROM {name}.files WHERE content = 0) "
        "AS data_bytes, "
        f"(SELECT count(DISTINCT file_path) FROM {name}.all_data_files) AS retained_data_files, "
        f"(SELECT count(*) FROM {name}.snapshots) AS snapshots"
    )


def create_maintenance_session(root: Path, catalog_url: str | None = None) -> SparkSession:
    """Create a local Spark session in UTC with the Iceberg catalog and its SQL extension."""
    builder = (
        SparkSession.builder.master("local[*]")
        .appName("featureforge-table-maintenance")
        .config("spark.ui.enabled", "false")
        .config("spark.jars.packages", SPARK_PACKAGES)
        .config("spark.sql.extensions", ICEBERG_EXTENSIONS)
    )
    for key, value in spark_catalog_config(root, catalog_url).items():
        builder = builder.config(key, value)
    spark = builder.config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark


def compact(
    spark: SparkSession,
    now: datetime,
    table: str = EVENT_TABLE,
    catalog: str = CATALOG_NAME,
    min_input_files: int = DEFAULT_MIN_INPUT_FILES,
    dry_run: bool = False,
    history: bool = False,
) -> list[dict[str, Any]]:
    """Rewrite the small files of the settled days, or only list the days that would be."""
    build = candidates_statement if dry_run else compaction_statement
    statement = build(now, table, catalog, min_input_files, history)
    return [row.asDict() for row in spark.sql(statement).collect()]


def expire(
    spark: SparkSession,
    now: datetime,
    table: str = EVENT_TABLE,
    catalog: str = CATALOG_NAME,
    expire_after_days: int = DEFAULT_EXPIRE_AFTER_DAYS,
    retain_last: int = DEFAULT_RETAIN_LAST,
    dry_run: bool = False,
) -> list[dict[str, Any]]:
    """Expire the old snapshots that no reference keeps, or only list them."""
    build = expiry_candidates_statement if dry_run else expiry_statement
    statement = build(now, table, catalog, expire_after_days, retain_last)
    return [row.asDict() for row in spark.sql(statement).collect()]


def remove_orphans(
    spark: SparkSession,
    now: datetime,
    table: str = EVENT_TABLE,
    catalog: str = CATALOG_NAME,
    older_than_hours: int = DEFAULT_ORPHAN_HOURS,
    dry_run: bool = True,
) -> list[dict[str, Any]]:
    """List the orphan files, or delete them when dry_run is False."""
    statement = orphan_statement(now, table, catalog, older_than_hours, dry_run)
    return [row.asDict() for row in spark.sql(statement).collect()]


def measure(
    spark: SparkSession, table: str = EVENT_TABLE, catalog: str = CATALOG_NAME
) -> dict[str, int]:
    """Count the data files of the current snapshot, those that any snapshot holds, and the snapshots."""
    row = spark.sql(measure_statement(table, catalog)).collect()[0]
    return {key: int(value) for key, value in row.asDict().items()}


def _moment(value: str) -> datetime:
    moment = datetime.fromisoformat(value)
    if moment.tzinfo is None:
        raise argparse.ArgumentTypeError("needs a time zone, for example 2026-01-03T12:00:00+00:00")
    return moment


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Compact the settled days of the Iceberg event table (ADR-020)."
    )
    parser.add_argument(
        "--events-root",
        type=Path,
        required=True,
        help="Directory of the local Iceberg catalog that holds the event table.",
    )
    parser.add_argument(
        "--events-catalog-url",
        default=None,
        help="SQL catalog URL, for example the PostgreSQL profile. "
        "Omit to use the SQLite file under --events-root.",
    )
    parser.add_argument("--min-input-files", type=int, default=DEFAULT_MIN_INPUT_FILES)
    parser.add_argument(
        "--expire",
        action="store_true",
        help="After the compaction, expire the snapshots older than --expire-after-days, "
        "except the newest --retain-last and every snapshot that a tag points to. "
        "A dataset built before the tags exist has no tag and loses its snapshot.",
    )
    parser.add_argument("--expire-after-days", type=int, default=DEFAULT_EXPIRE_AFTER_DAYS)
    parser.add_argument("--retain-last", type=int, default=DEFAULT_RETAIN_LAST)
    parser.add_argument(
        "--orphans",
        choices=["list", "delete"],
        default=None,
        help="After the compaction and the expiry, list the files that no snapshot references "
        "and that are older than --orphan-older-than-hours, or delete them. --dry-run lists only.",
    )
    parser.add_argument("--orphan-older-than-hours", type=int, default=DEFAULT_ORPHAN_HOURS)
    parser.add_argument(
        "--measure",
        action="store_true",
        help="Count the data files and the snapshots before the first step and after the last, "
        "and print both. The count only reads, so --dry-run does not change it.",
    )
    parser.add_argument(
        "--pushgateway",
        default=None,
        help="Push the duration, the time of the last success and, with --measure, the counts "
        "to the Pushgateway at HOST:PORT when the run ends. A failed push prints a warning "
        "and does not fail the run. --dry-run pushes nothing.",
    )
    parser.add_argument(
        "--history-table",
        default=None,
        help="Maintain this history table, for example the one of a spec, instead of the event "
        "table. The compaction then works on published_at.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="List the settled days that hold enough files and change nothing.",
    )
    parser.add_argument(
        "--now",
        type=_moment,
        default=None,
        help="The moment that defines today, default the current time. Days before its "
        "UTC day are settled.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    arguments = parse_arguments(argv)
    started = datetime.now(UTC)
    now = arguments.now or datetime.now(UTC)
    table = arguments.history_table or EVENT_TABLE
    history = arguments.history_table is not None
    spark = create_maintenance_session(arguments.events_root, arguments.events_catalog_url)
    expiry_rows = None
    orphan_rows = None
    before: dict[str, int] | None = None
    after: dict[str, int] | None = None
    orphan_dry_run = arguments.dry_run or arguments.orphans != "delete"
    try:
        if arguments.measure:
            before = measure(spark, table)
        rows = compact(
            spark,
            now,
            table=table,
            min_input_files=arguments.min_input_files,
            dry_run=arguments.dry_run,
            history=history,
        )
        if arguments.expire:
            expiry_rows = expire(
                spark,
                now,
                table=table,
                expire_after_days=arguments.expire_after_days,
                retain_last=arguments.retain_last,
                dry_run=arguments.dry_run,
            )
        if arguments.orphans:
            orphan_rows = remove_orphans(
                spark,
                now,
                table=table,
                older_than_hours=arguments.orphan_older_than_hours,
                dry_run=orphan_dry_run,
            )
        if arguments.measure:
            after = measure(spark, table)
    finally:
        spark.stop()
    output: dict[str, Any] = {
        "compaction": {"dry_run": arguments.dry_run, "now": now.isoformat(), "rows": rows}
    }
    if expiry_rows is not None:
        output["expiry"] = {
            "dry_run": arguments.dry_run,
            "now": now.isoformat(),
            "expire_after_days": arguments.expire_after_days,
            "retain_last": arguments.retain_last,
            "rows": expiry_rows,
        }
    if orphan_rows is not None:
        output["orphans"] = {
            "dry_run": orphan_dry_run,
            "now": now.isoformat(),
            "older_than_hours": arguments.orphan_older_than_hours,
            "rows": orphan_rows,
        }
    if before is not None and after is not None:
        output["measurement"] = {"before": before, "after": after}
    output["table"] = table
    if arguments.pushgateway and not arguments.dry_run:
        from featureforge.streaming.maintenance_metrics import push

        duration = (datetime.now(UTC) - started).total_seconds()
        output["pushgateway"] = push(arguments.pushgateway, table, before, after, duration)
    print(json.dumps(output, default=str))


if __name__ == "__main__":
    main()
