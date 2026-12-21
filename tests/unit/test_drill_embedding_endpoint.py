"""Tests for the evaluation of the embedding endpoint drill."""

import sys
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"
sys.path.insert(0, str(SCRIPTS))

import drill_embedding_endpoint as drill  # noqa: E402

INF = float("inf")
FIRING = "EmbeddingServiceBackendErrors"


def sample(ok, bad):
    total = float(ok + bad)
    statuses = {"ok": float(ok), "backend_error": float(bad)}
    return {"statuses": statuses, "buckets": {0.005: total, INF: total}}


def outage_timeline():
    rows, ok, bad = [], 0, 0
    for t in range(421):
        if 60 <= t < 245:
            bad += 100
        else:
            ok += 100
        rows.append((float(t), sample(ok, bad)))
    return rows


def alert_log(fires_at):
    log = []
    for t in range(0, 421, 5):
        states = {name: "inactive" for name in drill.ALERTS}
        states[FIRING] = "firing" if t >= fires_at else "inactive"
        log.append((float(t), states))
    return log


EVENTS = {"store_stopped": 60.0, "store_stop_returned": 62.0, "store_started": 242.0}


def test_parse_metrics_sums_the_backends_and_ignores_the_feature_metrics():
    text = "\n".join(
        [
            'featureforge_embedding_entries_total{backend="redis",status="ok"} 120.0',
            'featureforge_embedding_entries_total{backend="redis",status="backend_error"} 3.0',
            'featureforge_lookup_entries_total{backend="redis",status="ok"} 999.0',
            'featureforge_embedding_lookup_duration_seconds_bucket{backend="redis",le="0.05"} 100.0',
            'featureforge_embedding_lookup_duration_seconds_bucket{backend="redis",le="+Inf"} 123.0',
        ]
    )
    parsed = drill.parse_metrics(text)
    assert parsed["statuses"] == {"ok": 120.0, "backend_error": 3.0}
    assert parsed["buckets"] == {0.05: 100.0, INF: 123.0}


def test_pick_states_prefers_firing_over_pending():
    alerts = [
        {"state": "pending", "labels": {"alertname": "EmbeddingServiceLatencyHigh"}},
        {"state": "firing", "labels": {"alertname": FIRING}},
        {"state": "pending", "labels": {"alertname": FIRING}},
    ]
    states = drill.pick_states(alerts)
    assert states[FIRING] == "firing"
    assert states["EmbeddingServiceLatencyHigh"] == "pending"
    assert states["FeatureServiceEventLoopLate"] == "inactive"


def test_alert_times_gives_pending_firing_and_resolved():
    states = ["inactive", "pending", "firing", "inactive"]
    log = [
        (float(5 * i), {**{n: "inactive" for n in drill.ALERTS}, FIRING: s})
        for i, s in enumerate(states)
    ]
    times = drill.alert_times(log, 0.0)[FIRING]
    assert times == {"pending": 5.0, "firing": 10.0, "resolved": 15.0}
    assert drill.alert_times(log, 0.0)["EmbeddingServiceLatencyHigh"]["firing"] is None


def test_total_seconds_and_the_benchmark_command(tmp_path):
    outage = drill.parse_args(["--scenario", "outage"])
    overload = drill.parse_args(["--scenario", "overload", "--load", "720"])
    assert drill.total_seconds(outage) == 420
    assert drill.total_seconds(overload) == 720
    command = drill.benchmark_command(overload, tmp_path / "r.json", 720)
    assert command[command.index("--duration") + 1] == "740"
    assert command[command.index("--rates") + 1] == "1000"
    assert command[command.index("--dim") + 1] == "128"


def test_per_minute_gives_the_share_of_each_window():
    rows = [(0.0, sample(0, 0)), (60.0, sample(600, 0)), (120.0, sample(600, 600))]
    windows = drill.per_minute(rows)
    assert [w["entries"] for w in windows] == [600, 600]
    assert [w["share_backend_error"] for w in windows] == [0.0, 1.0]


def test_a_clean_outage_passes_every_check():
    result = drill.evaluate_outage(
        outage_timeline(), alert_log(190), EVENTS, budget_ms=50.0, recovery_limit=60
    )
    assert all(result["checks"].values()), result["checks"]
    assert result["recovered_s"] == pytest.approx(2.0)
    assert result["first_backend_error_s"] == pytest.approx(1.0)
    assert result["alerts"][FIRING]["firing"] == 190.0


def test_an_alert_that_fires_late_fails_its_check():
    result = drill.evaluate_outage(
        outage_timeline(), alert_log(400), EVENTS, budget_ms=50.0, recovery_limit=60
    )
    assert not result["checks"]["alert_firing_within_60s_after_the_store_start"]


def test_overload_reports_the_alerts_and_the_steady_share():
    rows = [(float(t), sample(90 * t, 10 * t)) for t in range(0, 301)]
    log = [
        (float(t), {**{n: "inactive" for n in drill.ALERTS}, "EmbeddingServiceLatencyHigh": s})
        for t, s in [(0, "inactive"), (100, "pending"), (400, "firing")]
    ]
    result = drill.evaluate_overload(rows, log)
    assert result["steady"]["share_backend_error"] == pytest.approx(0.1)
    assert result["alerts"]["EmbeddingServiceLatencyHigh"]["firing"] == 400.0


def test_a_dry_run_prints_the_plan_and_the_command(capsys):
    assert drill.main(["--dry-run"]) == 0
    out = capsys.readouterr().out
    assert "benchmark_embedding_serving.py" in out
    assert "--dim 128" in out


def test_active_alerts_lists_everything_that_is_not_inactive():
    states = {"A": "inactive", "B": "firing", "C": "pending", "D": "unknown"}
    assert drill.active_alerts(states) == {"B": "firing", "C": "pending", "D": "unknown"}


def test_shift_moves_the_times_to_a_new_origin():
    times = {"A": {"pending": 100.0, "firing": 220.0, "resolved": None}}
    assert drill.shift(times, 60.0) == {"A": {"pending": 40.0, "firing": 160.0, "resolved": None}}


def test_an_outage_result_has_the_times_after_the_stop_and_after_the_start():
    result = drill.evaluate_outage(
        outage_timeline(), alert_log(190), EVENTS, budget_ms=50.0, recovery_limit=60
    )
    assert result["alerts_after_stop"][FIRING]["firing"] == 130.0
    assert result["alerts_after_start"][FIRING]["firing"] == -52.0


def test_the_connections_are_passed_to_the_benchmark_only_when_set(tmp_path):
    plain = drill.parse_args(["--scenario", "overload"])
    wide = drill.parse_args(["--scenario", "overload", "--connections", "512"])
    assert "--connections" not in drill.benchmark_command(plain, tmp_path / "r.json", 720)
    command = drill.benchmark_command(wide, tmp_path / "r.json", 720)
    assert command[command.index("--connections") + 1] == "512"


def test_the_pool_size_is_passed_to_the_benchmark_only_when_set(tmp_path):
    plain = drill.parse_args(["--scenario", "overload"])
    sized = drill.parse_args(["--scenario", "overload", "--redis-pool-size", "200"])
    assert "--redis-pool-size" not in drill.benchmark_command(plain, tmp_path / "r.json", 720)
    command = drill.benchmark_command(sized, tmp_path / "r.json", 720)
    assert command[command.index("--redis-pool-size") + 1] == "200"


def lag_text(low, mid, total, seconds):
    return (
        f'featureforge_event_loop_lag_seconds_bucket{{le="0.025"}} {low}\n'
        f'featureforge_event_loop_lag_seconds_bucket{{le="0.05"}} {mid}\n'
        f'featureforge_event_loop_lag_seconds_bucket{{le="+Inf"}} {total}\n'
        f"featureforge_event_loop_lag_seconds_sum {seconds}\n"
        f"featureforge_event_loop_lag_seconds_count {total}\n"
    )


def test_the_lag_of_a_window_comes_from_the_difference_of_two_scrapes():
    from pytest import approx

    timeline = [
        (0.0, {"lag": drill.parse_lag(lag_text(0, 0, 0, 0))}),
        (10.0, {"lag": drill.parse_lag(lag_text(90, 98, 100, 1.5))}),
    ]
    lag = drill.lag_window(timeline, 0.0, 10.0)
    assert lag["wakeups_per_s"] == approx(10.0)
    assert lag["mean_ms"] == approx(15.0)
    assert lag["share_over_50ms"] == approx(0.02)
    assert lag["p99_ms"] == approx(50.0)


def test_the_lag_quantile_interpolates_inside_a_bucket_like_prometheus():
    from pytest import approx

    buckets = {0.025: 90.0, 0.05: 100.0, float("inf"): 100.0}
    assert drill.lag_quantile(buckets, 0.99) == approx(0.0475)
    assert drill.lag_quantile({}, 0.99) is None


def test_a_window_without_lag_in_the_scrapes_has_no_lag():
    assert drill.lag_window([(0.0, {}), (1.0, {})], 0.0, 1.0) is None
