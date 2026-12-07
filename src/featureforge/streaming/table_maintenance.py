"""Compact the settled days of the Iceberg event table with Spark (ADR-020).

The writer appends one file per flush. The compaction rewrites the small files of every day
before today (UTC) into larger ones. The current day is left alone, because the writer appends to
it. The compaction removes no snapshot, so a dataset pinned at a snapshot stays readable.
"""

from __future__ import annotations

import argparse
import json
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession

from featureforge.streaming.event_log import EVENT_TABLE, PARTITION_NAME, PARTITION_SOURCE
from featureforge.streaming.history import CATALOG_NAME, SPARK_PACKAGES, spark_catalog_config

ICEBERG_EXTENSIONS = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
DEFAULT_MIN_INPUT_FILES = 2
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
) -> str:
    """Return the rewrite_data_files call for every day before today."""
    cutoff = start_of_day(now).strftime("%Y-%m-%d %H:%M:%S")
    where = f'{PARTITION_SOURCE} < "{cutoff}"'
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
) -> str:
    """Return the query for the settled days that hold enough data files to be rewritten."""
    day = start_of_day(now).strftime("%Y-%m-%d")
    column = f"partition.{PARTITION_NAME}"
    return (
        f"SELECT {column} AS day, count(*) AS files "
        f"FROM {_identifier(catalog)}.{_identifier(table)}.files "
        f"WHERE content = 0 AND {column} < DATE '{day}' "
        f"GROUP BY {column} HAVING count(*) >= {_min_input_files(min_input_files)} "
        f"ORDER BY day"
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
) -> list[dict[str, Any]]:
    """Rewrite the small files of the settled days, or only list the days that would be."""
    build = candidates_statement if dry_run else compaction_statement
    statement = build(now, table, catalog, min_input_files)
    return [row.asDict() for row in spark.sql(statement).collect()]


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
    now = arguments.now or datetime.now(UTC)
    spark = create_maintenance_session(arguments.events_root, arguments.events_catalog_url)
    try:
        rows = compact(
            spark,
            now,
            min_input_files=arguments.min_input_files,
            dry_run=arguments.dry_run,
        )
    finally:
        spark.stop()
    report = {"dry_run": arguments.dry_run, "now": now.isoformat(), "rows": rows}
    print(json.dumps({"compaction": report}, default=str))


if __name__ == "__main__":
    main()
