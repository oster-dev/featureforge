"""Metrics of one table maintenance run, pushed to a Pushgateway when the run ends (ADR-020).

The command is a short batch job, so Prometheus cannot scrape it. The table is the grouping key
of the push, so a push replaces the last run of the same table and nothing else.
"""

from __future__ import annotations

import sys
import time
from collections.abc import Callable, Mapping
from typing import Any

JOB = "table_maintenance"

_MEASURES = (
    (
        "data_files",
        "featureforge_table_data_files",
        "Data files of the current snapshot.",
    ),
    (
        "data_bytes",
        "featureforge_table_data_bytes",
        "Size of the data files of the current snapshot in bytes.",
    ),
    (
        "retained_data_files",
        "featureforge_table_retained_data_files",
        "Data files that any snapshot holds. The expiry and the orphan removal release the "
        "difference to the current files.",
    ),
    (
        "snapshots",
        "featureforge_table_snapshots",
        "Snapshots of the table.",
    ),
)


def build_registry(
    before: Mapping[str, int] | None,
    after: Mapping[str, int] | None,
    duration_seconds: float,
    finished_at: float,
) -> Any:
    """Return a registry with the counts of both phases, if measured, and the run itself."""
    from prometheus_client import CollectorRegistry, Gauge

    registry = CollectorRegistry()
    if before is not None and after is not None:
        for key, name, help_text in _MEASURES:
            gauge = Gauge(name, help_text, ("phase",), registry=registry)
            gauge.labels("before").set(before[key])
            gauge.labels("after").set(after[key])
    Gauge(
        "featureforge_table_maintenance_duration_seconds",
        "Duration of the last successful run.",
        registry=registry,
    ).set(duration_seconds)
    Gauge(
        "featureforge_table_maintenance_last_success_timestamp_seconds",
        "Unix time at which the last run ended without an error.",
        registry=registry,
    ).set(finished_at)
    return registry


def push(
    gateway: str,
    table: str,
    before: Mapping[str, int] | None,
    after: Mapping[str, int] | None,
    duration_seconds: float,
    *,
    pusher: Callable[..., None] | None = None,
    clock: Callable[[], float] = time.time,
) -> bool:
    """Push the metrics of a finished run. A failed push prints a warning and returns False."""
    registry = build_registry(before, after, duration_seconds, clock())
    if pusher is None:
        from prometheus_client import push_to_gateway

        pusher = push_to_gateway
    try:
        pusher(gateway, job=JOB, registry=registry, grouping_key={"table": table}, timeout=10)
    except (OSError, ValueError) as error:
        print(f"warning: the push to {gateway} failed: {error}", file=sys.stderr)
        return False
    return True
