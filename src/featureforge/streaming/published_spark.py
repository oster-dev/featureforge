"""Spark join of the history: what serving held at each observation time (ADR-014).

One scan of the pinned history snapshot serves all observations. The rule is the one
of published_as_of (ADR-010), which stays the oracle: the version with the highest
rank among those with published_at at or before t, and a value past
published_at + online.ttl is expired. Counts and derived values of a feature that is
not present are null, never zero.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from featureforge.spec.model import EVENTS_SEEN, FeatureSpec, UpdatePolicy
from featureforge.streaming.contracts.feature_record import (
    component_directions,
    record_fields,
    sequence_names,
)
from featureforge.streaming.history import CATALOG_NAME, HistoryTable

STATUS_COLUMN = "status"
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def pinned_snapshot_id(history: HistoryTable) -> int:
    """Return the current snapshot id of the history table, the one a dataset reads."""
    history.table.refresh()
    snapshot = history.table.current_snapshot()
    if snapshot is None:
        raise ValueError(f"history table of {history.spec.name} has no snapshot")
    return int(snapshot.snapshot_id)


def read_history(spark: SparkSession, spec: FeatureSpec, snapshot_id: int) -> DataFrame:
    """Read the rows of one spec version from its history table at one pinned snapshot.

    All versions of a spec write to the same table (ADR-011).
    """
    return (
        spark.read.format("iceberg")
        .option("snapshot-id", str(snapshot_id))
        .load(f"{CATALOG_NAME}.{spec.offline.table}")
        .where(F.col("spec_version") == spec.version)
    )


def history_start(history_frame: DataFrame) -> datetime:
    """Return the earliest published_at of the history, the start of its evidence."""
    first = history_frame.agg(F.min(F.unix_micros("published_at"))).collect()[0][0]
    if first is None:
        raise ValueError("the history holds no evidence")
    return EPOCH + timedelta(microseconds=int(first))


def published_as_of_frame(
    spec: FeatureSpec, history_frame: DataFrame, observations: DataFrame
) -> DataFrame:
    """Return, for every distinct observation, the feature values serving held at t.

    The result has the entity key, observation_time, the counts, the derived values
    and status (present, not_published or expired).
    """
    entity_key, counters, derived = record_fields(spec)
    sequences = sequence_names(spec)
    tracks_seen = spec.online.update_policy is UpdatePolicy.WINDOW_REPLACE
    ttl_us = int(spec.online.ttl / timedelta(microseconds=1))
    values = [*counters, *derived]

    asked = observations.select(F.col(entity_key), F.col("observation_time").alias("_t")).distinct()
    carried = [
        "_window",
        "update_id",
        "published_at",
        *([EVENTS_SEEN] if tracks_seen else []),
        *values,
    ]
    versions = history_frame.select(
        F.col(entity_key),
        F.col("published_at").alias("_time"),
        F.lit(0).alias("_kind"),
        F.col("observation_time").alias("_window"),
        "update_id",
        "published_at",
        *([EVENTS_SEEN] if tracks_seen else []),
        *values,
    )
    types = {field.name: field.dataType for field in versions.schema.fields}
    asks = asked.select(
        F.col(entity_key),
        F.col("_t").alias("_time"),
        F.lit(1).alias("_kind"),
        *(F.lit(None).cast(types[name]).alias(name) for name in carried),
    )
    directions = component_directions(spec)
    # One sort per entity instead of every pair of an observation and an earlier version. The
    # order is the rank of published_as_of reversed: the best version comes last, so the last
    # version before an observation is the one serving held. A version at the observation time
    # sorts before it.
    order = [
        F.col("_time").asc(),
        F.col("_kind").asc(),
        F.col("_window").asc(),
        *([F.col(EVENTS_SEEN).asc()] if tracks_seen else []),
        *(
            F.col(name).asc_nulls_first()
            if directions[name] == "up"
            else F.col(name).desc_nulls_first()
            for name in counters
            if name not in sequences
        ),
        F.col("update_id").asc(),
    ]
    running = (
        Window.partitionBy(entity_key)
        .orderBy(*order)
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    packed = F.when(F.col("_kind") == 0, F.struct(*(F.col(name) for name in carried)))
    ranked = versions.unionByName(asks).withColumn(
        "_latest", F.last(packed, ignorenulls=True).over(running)
    )
    latest = ranked.where(F.col("_kind") == 1).select(
        F.col(entity_key),
        F.col("_time").alias("_t"),
        *(F.col("_latest")[name].alias(name) for name in carried),
    )

    expired = F.unix_micros("_t") >= F.unix_micros("published_at") + F.lit(ttl_us)
    status = (
        F.when(F.col("published_at").isNull(), "not_published")
        .when(expired, "expired")
        .otherwise("present")
    )
    marked = latest.withColumn(STATUS_COLUMN, status)
    return marked.select(
        entity_key,
        F.col("_t").alias("observation_time"),
        *(F.when(F.col(STATUS_COLUMN) == "present", F.col(name)).alias(name) for name in values),
        STATUS_COLUMN,
    )


def create_history_session(
    root: Path, catalog_url: str | None = None, app_name: str = "featureforge-training-dataset"
) -> SparkSession:
    """Create a local Spark session in UTC that reads the history through the Iceberg catalog."""
    from featureforge.streaming.history import SPARK_PACKAGES, spark_catalog_config

    builder = (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.jars.packages", SPARK_PACKAGES)
    )
    for key, value in spark_catalog_config(root, catalog_url).items():
        builder = builder.config(key, value)
    spark = builder.config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark
