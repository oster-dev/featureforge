"""Compaction of the event table with Spark on the SQLite profile (ADR-020)."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pytest

from featureforge.streaming.contracts.events import InteractionEventV1
from featureforge.streaming.event_log import (
    EventLog,
    event_arrow_schema,
    event_row,
    pinned_events_snapshot_id,
)
from featureforge.streaming.history import open_local_catalog

pytestmark = pytest.mark.integration

NOW = "2026-01-03T12:00:00+00:00"
LATER = "2099-01-01T00:00:00+00:00"
TAG = "dataset-0123456789ab"


def make_event(number: int, day: int) -> InteractionEventV1:
    return InteractionEventV1.model_validate(
        {
            "event_id": f"00000000-0000-4000-8000-{number:012d}",
            "event_time": f"2026-01-{day:02d}T10:00:00Z",
            "ingested_at": f"2026-01-{day:02d}T10:01:00Z",
            "user_id": "user_000001",
            "content_id": "content_000001",
            "event_type": "play",
            "play_seconds": 30,
            "source": "web",
            "schema_version": "v1",
        }
    )


def fill(log: EventLog) -> None:
    """Write 5 files on day 1, 3 on day 2 and 3 on day 3, which is the day of NOW."""
    number = 0
    for day, files in ((1, 5), (2, 3), (3, 3)):
        for _ in range(files):
            log.append([make_event(number + 1, day), make_event(number + 2, day)])
            number += 2


def rows_of(scan) -> list[dict]:
    return sorted(scan.to_arrow().to_pylist(), key=lambda row: row["event_id"])


def stored(log: EventLog) -> list[dict]:
    log.table.refresh()
    return rows_of(log.table.scan())


def data_files(log: EventLog) -> int:
    log.table.refresh()
    return len(list(log.table.scan().plan_files()))


def run_all(root: Path, *options: str, now: str = NOW) -> dict:
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "featureforge.streaming.table_maintenance",
            "--events-root",
            str(root),
            "--now",
            now,
            *options,
        ],
        capture_output=True,
        text=True,
        timeout=600,
    )
    assert result.returncode == 0, result.stderr[-2000:]
    return json.loads(result.stdout.strip().splitlines()[-1])


def run(root: Path, *options: str) -> dict:
    return run_all(root, *options)["compaction"]


def test_the_compaction_merges_settled_days_and_keeps_the_rows(tmp_path):
    log = EventLog(open_local_catalog(tmp_path))
    fill(log)
    before = stored(log)
    snapshot = pinned_events_snapshot_id(log.table)
    assert data_files(log) == 11

    report = run(tmp_path)

    assert report["dry_run"] is False
    assert data_files(log) == 5
    assert stored(log) == before
    assert rows_of(log.table.scan(snapshot_id=snapshot)) == before


def test_the_dry_run_lists_the_settled_days_and_changes_nothing(tmp_path):
    log = EventLog(open_local_catalog(tmp_path))
    fill(log)
    snapshot = pinned_events_snapshot_id(log.table)

    report = run(tmp_path, "--dry-run")

    assert [(row["day"], row["files"]) for row in report["rows"]] == [
        ("2026-01-01", 5),
        ("2026-01-02", 3),
    ]
    assert data_files(log) == 11
    assert pinned_events_snapshot_id(log.table) == snapshot


def test_a_writer_that_loaded_the_table_before_the_compaction_loses_nothing(tmp_path):
    log = EventLog(open_local_catalog(tmp_path))
    fill(log)
    writer = EventLog(open_local_catalog(tmp_path))
    before = stored(log)

    run(tmp_path)
    log.table.refresh()
    assert writer.table.current_snapshot().snapshot_id != log.table.current_snapshot().snapshot_id
    late = [event_row(make_event(1001, 2)), event_row(make_event(1002, 2))]
    writer.table.append(pa.Table.from_pylist(late, schema=event_arrow_schema()))

    expected = sorted([row["event_id"] for row in before] + [row["event_id"] for row in late])
    assert [row["event_id"] for row in stored(log)] == expected


def snapshot_ids(log: EventLog) -> list[int]:
    log.table.refresh()
    return [snapshot.snapshot_id for snapshot in log.table.snapshots()]


def build_pinned(root: Path, tagged: bool):
    """One pinned snapshot first, then the 11 appends, then one compaction without expiry."""
    log = EventLog(open_local_catalog(root))
    log.append([make_event(2001, 1), make_event(2002, 1)])
    pinned = pinned_events_snapshot_id(log.table)
    rows = stored(log)
    if tagged:
        log.table.manage_snapshots().create_tag(pinned, TAG).commit()
    fill(log)
    run_all(root, now=LATER)
    ids = snapshot_ids(log)
    assert ids[0] == pinned
    assert len(ids) > 11
    return log, pinned, rows, ids


def test_the_expiry_keeps_a_tagged_snapshot_and_its_rows(tmp_path):
    log, pinned, rows, ids = build_pinned(tmp_path, tagged=True)

    report = run_all(tmp_path, "--expire", now=LATER)

    assert report["expiry"]["dry_run"] is False
    assert set(snapshot_ids(log)) == {pinned, *ids[-10:]}
    assert rows_of(log.table.scan(snapshot_id=pinned)) == rows


def test_the_expiry_removes_the_same_snapshot_without_a_tag(tmp_path):
    log, pinned, _rows, ids = build_pinned(tmp_path, tagged=False)

    run_all(tmp_path, "--expire", now=LATER)

    assert set(snapshot_ids(log)) == set(ids[-10:])
    with pytest.raises(ValueError):
        rows_of(log.table.scan(snapshot_id=pinned))


def test_the_expiry_keeps_the_newest_snapshots_it_is_told_to_keep(tmp_path):
    log, pinned, _rows, ids = build_pinned(tmp_path, tagged=True)

    run_all(tmp_path, "--expire", "--retain-last", "3", now=LATER)

    assert set(snapshot_ids(log)) == {pinned, *ids[-3:]}


def test_the_expiry_dry_run_lists_the_candidates_and_changes_nothing(tmp_path):
    log, _pinned, _rows, ids = build_pinned(tmp_path, tagged=True)

    report = run_all(tmp_path, "--dry-run", "--expire", now=LATER)

    assert report["expiry"]["dry_run"] is True
    assert [row["snapshot_id"] for row in report["expiry"]["rows"]] == ids[1:-10]
    assert snapshot_ids(log) == ids


def test_the_command_expires_nothing_without_the_flag(tmp_path):
    log, _pinned, _rows, ids = build_pinned(tmp_path, tagged=False)

    report = run_all(tmp_path, now=LATER)

    assert "expiry" not in report
    assert snapshot_ids(log) == ids
