"""Maintenance of the event table and of a history table with Spark on the SQLite profile (ADR-020)."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import threading
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlparse

import pyarrow as pa
import pytest

from featureforge.spec.loader import load_spec
from featureforge.streaming.contracts.events import InteractionEventV1
from featureforge.streaming.contracts.feature_record import parse_feature_record
from featureforge.streaming.event_log import (
    EVENT_TABLE,
    EventLog,
    event_arrow_schema,
    event_row,
    pinned_events_snapshot_id,
)
from featureforge.streaming.history import Evidence, HistoryTable, open_local_catalog
from featureforge.streaming.snapshot_tags import TAG_PATTERN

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


def tags_command(root: Path, *options: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "featureforge.streaming.snapshot_tags",
            *options,
            "--root",
            str(root),
        ],
        capture_output=True,
        text=True,
        timeout=120,
    )


def old_manifest(root: Path, snapshot_id: int) -> Path:
    """A manifest as it was written before the tags: the pinned events and no pin_tag."""
    catalog = open_local_catalog(root)
    names = [".".join(i) for ns in catalog.list_namespaces() for i in catalog.list_tables(ns)]
    assert len(names) == 1
    manifest = {
        "manifest_version": 1,
        "mode": "event_time",
        "events": {"table": names[0], "snapshot_id": snapshot_id},
    }
    path = root / "manifest.json"
    path.write_text(json.dumps(manifest), encoding="utf-8")
    return path


def test_an_adopted_dataset_survives_the_expiry(tmp_path):
    log = EventLog(open_local_catalog(tmp_path))
    log.append([make_event(2001, 1), make_event(2002, 1)])
    pinned = pinned_events_snapshot_id(log.table)
    rows = stored(log)
    fill(log)
    manifest = old_manifest(tmp_path, pinned)

    result = tags_command(tmp_path, "adopt", "--manifest", str(manifest))

    assert result.returncode == 0, result.stderr[-2000:]
    assert TAG_PATTERN.fullmatch(result.stdout.split()[-1])
    assert result.stdout.split()[-1] in tags_command(tmp_path, "list").stdout
    run_all(tmp_path, "--expire", now=LATER)
    assert pinned in snapshot_ids(log)
    assert rows_of(log.table.scan(snapshot_id=pinned)) == rows


def test_the_adopt_dry_run_names_the_pin_and_sets_no_tag(tmp_path):
    log = EventLog(open_local_catalog(tmp_path))
    log.append([make_event(2001, 1), make_event(2002, 1)])
    manifest = old_manifest(tmp_path, pinned_events_snapshot_id(log.table))

    result = tags_command(tmp_path, "adopt", "--manifest", str(manifest), "--dry-run")

    assert result.returncode == 0, result.stderr[-2000:]
    assert result.stdout.startswith("would tag ")
    assert tags_command(tmp_path, "list").stdout == ""


def test_adopt_refuses_a_snapshot_that_does_not_exist_and_tags_nothing(tmp_path):
    log = EventLog(open_local_catalog(tmp_path))
    log.append([make_event(2001, 1), make_event(2002, 1)])
    manifest = old_manifest(tmp_path, 123)

    result = tags_command(tmp_path, "adopt", "--manifest", str(manifest))

    assert result.returncode == 1
    assert "does not exist" in result.stderr
    assert tags_command(tmp_path, "list").stdout == ""


def table_root(log: EventLog) -> Path:
    return Path(urlparse(log.table.location()).path).resolve()


def table_files(log: EventLog) -> set[Path]:
    return {path.resolve() for path in table_root(log).rglob("*") if path.is_file()}


def stray_file(log: EventLog, old: bool) -> Path:
    """A file in the table location that no snapshot references."""
    path = table_root(log) / "data" / "stray-orphan.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"stray")
    if old:
        stamp = datetime(2025, 12, 1, tzinfo=UTC).timestamp()
        os.utime(path, (stamp, stamp))
    return path.resolve()


def orphan_paths(report: dict) -> list[Path]:
    return sorted(
        Path(urlparse(row["orphan_file_location"]).path).resolve()
        for row in report["orphans"]["rows"]
    )


NO_COMPACTION = ("--min-input-files", "1000")


def test_the_orphan_list_names_the_stray_file_and_deletes_nothing(tmp_path):
    log = EventLog(open_local_catalog(tmp_path))
    fill(log)
    stray = stray_file(log, old=True)
    files, rows = table_files(log), stored(log)

    report = run_all(tmp_path, "--orphans", "list", *NO_COMPACTION)

    assert report["orphans"]["dry_run"] is True
    assert orphan_paths(report) == [stray]
    assert table_files(log) == files
    assert stored(log) == rows


def test_the_orphan_delete_removes_the_stray_file_and_keeps_every_table_file(tmp_path):
    log = EventLog(open_local_catalog(tmp_path))
    fill(log)
    snapshot = pinned_events_snapshot_id(log.table)
    stray = stray_file(log, old=True)
    files, rows = table_files(log), stored(log)

    report = run_all(tmp_path, "--orphans", "delete", *NO_COMPACTION)

    assert report["orphans"]["dry_run"] is False
    assert orphan_paths(report) == [stray]
    assert not stray.exists()
    assert table_files(log) == files - {stray}
    assert stored(log) == rows
    assert rows_of(log.table.scan(snapshot_id=snapshot)) == rows


def test_a_file_younger_than_the_orphan_window_is_left_alone(tmp_path):
    log = EventLog(open_local_catalog(tmp_path))
    fill(log)
    stray = stray_file(log, old=False)

    report = run_all(tmp_path, "--orphans", "delete", *NO_COMPACTION)

    assert orphan_paths(report) == []
    assert stray.exists()


def test_the_dry_run_lists_the_orphans_even_when_told_to_delete(tmp_path):
    log = EventLog(open_local_catalog(tmp_path))
    fill(log)
    stray = stray_file(log, old=True)

    report = run_all(tmp_path, "--dry-run", "--orphans", "delete")

    assert report["orphans"]["dry_run"] is True
    assert orphan_paths(report) == [stray]
    assert stray.exists()


def test_the_command_looks_for_no_orphans_without_the_option(tmp_path):
    log = EventLog(open_local_catalog(tmp_path))
    fill(log)
    stray = stray_file(log, old=True)

    report = run_all(tmp_path, *NO_COMPACTION)

    assert "orphans" not in report
    assert stray.exists()


def test_the_measurement_shows_what_the_compaction_changes(tmp_path):
    log = EventLog(open_local_catalog(tmp_path))
    fill(log)
    rows = stored(log)

    report = run_all(tmp_path, "--measure")

    before, after = report["measurement"]["before"], report["measurement"]["after"]
    assert before["data_bytes"] > 0
    assert before["data_files"] == before["retained_data_files"]
    assert after["data_files"] < before["data_files"]
    assert after["snapshots"] > before["snapshots"]
    assert after["retained_data_files"] > before["retained_data_files"]
    assert stored(log) == rows


def test_the_measurement_of_a_dry_run_is_the_same_before_and_after(tmp_path):
    log = EventLog(open_local_catalog(tmp_path))
    fill(log)

    report = run_all(tmp_path, "--dry-run", "--measure")

    assert report["measurement"]["before"] == report["measurement"]["after"]


def test_the_command_reports_no_measurement_without_the_option(tmp_path):
    log = EventLog(open_local_catalog(tmp_path))
    fill(log)

    assert "measurement" not in run_all(tmp_path, *NO_COMPACTION)


HISTORY_SPEC = """\
name: play_seconds_maintenance_test
version: 1
owner: test
description: History for the maintenance test.
entity: user_id
source: interaction-events.validated.v1
aggregations:
  - {name: play_count, op: count, filter: "event_type == 'play'"}
  - {name: last_play_seconds, op: last_k, column: play_seconds, k: 2, filter: "event_type == 'play'"}
window: {size: 1h, slide: 1m, boundary: right_closed}
lateness: {watermark_delay: 10m, allowed: 30m}
dedupe: {key: event_id, ttl: 24h}
online: {store: redis, ttl: 2h, update_policy: window_replace}
offline: {store: iceberg, table: features.play_seconds_maintenance_test}
freshness_slo: 15m
"""
TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


def history_table(catalog, tmp_path: Path):
    """Write 4 files on day 1, 3 on day 2 and 3 on day 3, which is the day of NOW."""
    path = tmp_path / "history-spec.yaml"
    path.write_text(HISTORY_SPEC, encoding="utf-8")
    spec = load_spec(path)
    table = HistoryTable(catalog, spec)
    number = 0
    for day, files in ((1, 4), (2, 3), (3, 3)):
        for _ in range(files):
            number += 1
            observed = datetime(2026, 1, day, 11, number, tzinfo=UTC)
            record = parse_feature_record(
                json.dumps(
                    {
                        "feature_schema_version": "v1",
                        "feature_name": spec.name,
                        "user_id": "user000001",
                        "observation_time": observed.strftime(TIME_FORMAT),
                        "window_start_exclusive": (observed - timedelta(hours=1)).strftime(
                            TIME_FORMAT
                        ),
                        "play_count": 3,
                        "last_play_seconds": [60, 90],
                        "events_seen": 4,
                    }
                ),
                spec,
            )
            table.append([Evidence(record=record, published_at=observed + timedelta(seconds=5))])
    return table.table, spec.offline.table


def data_file_count(table) -> int:
    table.refresh()
    return len(list(table.scan().plan_files()))


def history_rows(table, snapshot_id: int | None = None) -> list[dict]:
    table.refresh()
    scan = table.scan() if snapshot_id is None else table.scan(snapshot_id=snapshot_id)
    return sorted(scan.to_arrow().to_pylist(), key=lambda row: row["update_id"])


def test_the_compaction_of_a_history_table_rewrites_the_settled_days(tmp_path):
    table, name = history_table(open_local_catalog(tmp_path), tmp_path)
    rows = history_rows(table)
    snapshot = table.current_snapshot().snapshot_id
    assert data_file_count(table) == 10

    report = run_all(tmp_path, "--history-table", name, "--measure")

    assert report["table"] == name
    assert report["measurement"]["before"]["data_files"] == 10
    assert report["measurement"]["after"]["data_files"] == 5
    assert data_file_count(table) == 5
    assert history_rows(table) == rows
    assert history_rows(table, snapshot) == rows


def test_the_dry_run_of_a_history_table_lists_the_days_and_changes_nothing(tmp_path):
    table, name = history_table(open_local_catalog(tmp_path), tmp_path)

    report = run_all(tmp_path, "--history-table", name, "--dry-run")

    assert sorted(row["files"] for row in report["compaction"]["rows"]) == [3, 4]
    assert data_file_count(table) == 10


def test_a_run_without_the_option_leaves_the_history_table_alone(tmp_path):
    catalog = open_local_catalog(tmp_path)
    fill(EventLog(catalog))
    table, _ = history_table(catalog, tmp_path)

    report = run_all(tmp_path)

    assert report["table"] == EVENT_TABLE
    assert data_file_count(table) == 10


def test_the_expiry_of_a_history_table_keeps_a_tagged_snapshot(tmp_path):
    table, name = history_table(open_local_catalog(tmp_path), tmp_path)
    oldest = table.snapshots()[0].snapshot_id
    table.manage_snapshots().create_tag(oldest, TAG).commit()

    report = run_all(
        tmp_path,
        "--history-table",
        name,
        "--measure",
        "--dry-run",
        "--expire",
        "--now",
        LATER,
        "--retain-last",
        "2",
    )

    expired = [row["snapshot_id"] for row in report["expiry"]["rows"]]
    assert oldest not in expired
    assert len(expired) == report["measurement"]["before"]["snapshots"] - 3


def test_the_orphan_removal_of_a_history_table_deletes_only_its_stray_file(tmp_path):
    table, name = history_table(open_local_catalog(tmp_path), tmp_path)
    held = SimpleNamespace(table=table)
    stray = stray_file(held, old=True)
    files, rows = table_files(held), history_rows(table)

    listed = run_all(tmp_path, "--history-table", name, "--orphans", "list", *NO_COMPACTION)

    assert listed["orphans"]["dry_run"] is True
    assert orphan_paths(listed) == [stray]
    assert stray.exists()

    report = run_all(tmp_path, "--history-table", name, "--orphans", "delete", *NO_COMPACTION)

    assert report["orphans"]["dry_run"] is False
    assert orphan_paths(report) == [stray]
    assert not stray.exists()
    assert table_files(held) == files - {stray}
    assert history_rows(table) == rows


@contextmanager
def pushgateway():
    """A Pushgateway that keeps the method, the path and the body of every push."""
    received: list[tuple[str, str, str]] = []

    class Handler(BaseHTTPRequestHandler):
        def do_PUT(self):
            size = int(self.headers.get("Content-Length", 0))
            received.append((self.command, self.path, self.rfile.read(size).decode()))
            self.send_response(200)
            self.end_headers()

        def log_message(self, *arguments):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"127.0.0.1:{server.server_port}", received
    finally:
        server.shutdown()
        server.server_close()


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def test_the_run_pushes_the_measurement_of_its_table_to_the_pushgateway(tmp_path):
    fill(EventLog(open_local_catalog(tmp_path)))

    with pushgateway() as (address, received):
        report = run_all(tmp_path, "--measure", "--pushgateway", address)

    before = report["measurement"]["before"]["data_files"]
    after = report["measurement"]["after"]["data_files"]
    assert report["pushgateway"] is True
    [(method, path, body)] = received
    assert method == "PUT"
    assert path == f"/metrics/job/table_maintenance/table/{EVENT_TABLE}"
    assert f'featureforge_table_data_files{{phase="before"}} {float(before)}' in body
    assert f'featureforge_table_data_files{{phase="after"}} {float(after)}' in body
    assert "featureforge_table_maintenance_last_success_timestamp_seconds" in body


def test_a_dry_run_pushes_nothing(tmp_path):
    fill(EventLog(open_local_catalog(tmp_path)))

    with pushgateway() as (address, received):
        report = run_all(tmp_path, "--dry-run", "--measure", "--pushgateway", address)

    assert received == []
    assert "pushgateway" not in report


def test_a_pushgateway_that_is_down_does_not_fail_the_run(tmp_path):
    fill(EventLog(open_local_catalog(tmp_path)))

    report = run_all(tmp_path, "--pushgateway", f"127.0.0.1:{free_port()}")

    assert report["pushgateway"] is False


def test_a_run_without_the_option_pushes_nothing(tmp_path):
    fill(EventLog(open_local_catalog(tmp_path)))

    with pushgateway() as (_, received):
        report = run_all(tmp_path, "--measure")

    assert received == []
    assert "pushgateway" not in report


FLOW = Path(__file__).resolve().parents[2] / "flows" / "table_maintenance.py"


def run_flow(work: Path, root: Path, *options: str) -> subprocess.CompletedProcess:
    environment = {
        **os.environ,
        "METAFLOW_DEFAULT_DATASTORE": "local",
        "METAFLOW_DEFAULT_METADATA": "local",
        "METAFLOW_DATASTORE_SYSROOT_LOCAL": str(work / "metaflow"),
        "METAFLOW_USER": "featureforge-test",
    }
    command = [sys.executable, str(FLOW), "run", "--events-root", str(root), "--now", NOW]
    return subprocess.run(
        [*command, *options],
        cwd=work,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
        timeout=900,
    )


def test_the_flow_compacts_the_event_table_and_a_history_table_and_pushes_both(tmp_path):
    pytest.importorskip("metaflow")
    catalog = open_local_catalog(tmp_path)
    log = EventLog(catalog)
    fill(log)
    table, name = history_table(catalog, tmp_path)
    events_before, history_before = data_files(log), data_file_count(table)

    with pushgateway() as (address, received):
        completed = run_flow(tmp_path, tmp_path, "--history-tables", name, "--pushgateway", address)

    assert completed.returncode == 0, completed.stderr[-2000:]
    assert data_files(log) < events_before
    assert data_file_count(table) < history_before
    assert len(received) == 2


def test_the_flow_maintains_the_other_tables_when_one_fails_and_then_fails(tmp_path):
    pytest.importorskip("metaflow")
    log = EventLog(open_local_catalog(tmp_path))
    fill(log)
    before = data_files(log)

    completed = run_flow(tmp_path, tmp_path, "--history-tables", "features.does_not_exist")

    assert completed.returncode != 0
    assert "features.does_not_exist" in completed.stdout + completed.stderr
    assert data_files(log) < before
