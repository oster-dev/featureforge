"""Tests for the evaluation of the Redis outage drill."""

import importlib.util
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "drill_store_outage.py"
_spec = importlib.util.spec_from_file_location("drill_store_outage", SCRIPT)
assert _spec is not None and _spec.loader is not None
drill = importlib.util.module_from_spec(_spec)
sys.modules["drill_store_outage"] = drill
_spec.loader.exec_module(drill)

INF = float("inf")


def sample(ok=0, bad=0, buckets=None):
    statuses = {"ok": float(ok), "backend_error": float(bad)}
    return {"statuses": statuses, "buckets": buckets or {}}


def timeline(rows):
    return [(float(t), sample(ok, bad)) for t, ok, bad in rows]


def test_quantile_interpolates_inside_a_bucket():
    after = {0.01: 50.0, 0.1: 100.0, INF: 100.0}
    assert drill.quantile(0.5, {}, after) == pytest.approx(0.01)
    assert drill.quantile(0.75, {}, after) == pytest.approx(0.055)
    assert drill.quantile(0.99, {}, after) == pytest.approx(0.0982)


def test_quantile_uses_only_the_difference_to_the_start():
    before = {0.01: 40.0, INF: 40.0}
    after = {0.01: 90.0, INF: 140.0}
    assert drill.quantile(0.5, before, after) == pytest.approx(0.01)


def test_quantile_in_the_open_bucket_gives_its_lower_edge():
    assert drill.quantile(0.99, {}, {0.01: 10.0, INF: 20.0}) == pytest.approx(0.01)


def test_quantile_without_new_observations_is_none():
    assert drill.quantile(0.5, {}, {}) is None
    assert drill.quantile(0.5, {0.01: 5.0, INF: 5.0}, {0.01: 5.0, INF: 5.0}) is None


def test_summarize_gives_counts_and_share():
    summary = drill.summarize(sample(ok=100), sample(ok=100, bad=300))
    assert summary["entries"] == 300
    assert summary["by_status"]["ok"] == 0
    assert summary["share_backend_error"] == 1.0
    assert drill.summarize(sample(ok=1), sample(ok=1))["share_backend_error"] is None


def test_window_needs_two_samples():
    rows = timeline([(0, 0, 0), (1, 10, 0), (2, 20, 0)])
    assert drill.window(rows, 1, 2)["entries"] == 10
    assert drill.window(rows, 1, 1) is None


def test_first_error_after_ignores_errors_before_the_moment():
    rows = timeline([(0, 0, 0), (1, 100, 0), (2, 100, 0), (3, 100, 5)])
    assert drill.first_error_after(rows, 1.5) == pytest.approx(1.5)
    early = timeline([(0, 0, 0), (1, 0, 5), (2, 0, 5), (3, 0, 5)])
    assert drill.first_error_after(early, 1.5) is None


def test_recovery_needs_three_clean_seconds_in_a_row():
    rows = timeline(
        [(9, 0, 0), (10, 0, 100), (11, 0, 200), (12, 100, 200), (13, 200, 200), (14, 300, 200)]
    )
    assert drill.recovery_time(rows, 10.0) == pytest.approx(1.0)


def test_an_error_second_restarts_the_recovery_streak():
    rows = timeline(
        [
            (9, 0, 0),
            (10, 0, 100),
            (11, 0, 200),
            (12, 100, 200),
            (13, 100, 300),
            (14, 200, 300),
            (15, 300, 300),
            (16, 400, 300),
        ]
    )
    assert drill.recovery_time(rows, 10.0) == pytest.approx(3.0)


def test_recovery_is_none_while_every_entry_fails():
    rows = timeline([(t, 0, 100 * t) for t in range(9, 20)])
    assert drill.recovery_time(rows, 10.0) is None


def test_first_state_finds_the_next_matching_state():
    alerts = [(0, "inactive"), (5, "pending"), (10, "firing"), (15, "firing"), (20, "inactive")]
    assert drill.first_state(alerts, "firing", 0) == 10
    assert drill.first_state(alerts, "firing", 11) == 15
    assert drill.first_state(alerts, "pending", 6) is None
    assert drill.first_state(alerts, "inactive", 10) == 20


def test_compose_adds_the_profile_for_cassandra_only(monkeypatch):
    calls = []
    monkeypatch.setattr(drill.subprocess, "run", lambda command, **kwargs: calls.append(command))
    drill.compose("cassandra", "stop", "cassandra")
    drill.compose("redis", "stop", "redis")
    assert calls == [
        ["docker", "compose", "--profile", "cassandra", "stop", "cassandra"],
        ["docker", "compose", "stop", "redis"],
    ]


def test_the_recovery_limit_defaults_follow_the_backend():
    assert drill.RECOVERY_LIMIT == {"redis": 60, "cassandra": 180}
    args = drill.parse_args([])
    assert (args.backend, args.recovery_limit, args.keyspace) == ("redis", None, "ff_drill")


def test_the_dry_run_names_the_keyspace_for_cassandra_only(monkeypatch, tmp_path, capsys):
    monkeypatch.setattr(drill, "OUTPUT_DIR", tmp_path)
    assert drill.main(["--backend", "cassandra", "--dry-run"]) == 0
    assert "--cassandra-keyspace ff_drill" in capsys.readouterr().out
    assert drill.main(["--dry-run"]) == 0
    assert "--cassandra-keyspace" not in capsys.readouterr().out
