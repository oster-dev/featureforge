import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))

import benchmark_feature_serving as bench  # noqa: E402

TEXT = """\
# HELP featureforge_event_loop_lag_seconds How late the event loop woke a task.
featureforge_event_loop_lag_seconds_bucket{le="0.025"} 90.0
featureforge_event_loop_lag_seconds_bucket{le="0.05"} 98.0
featureforge_event_loop_lag_seconds_bucket{le="+Inf"} 100.0
featureforge_event_loop_lag_seconds_count 100.0
featureforge_event_loop_lag_seconds_sum 1.5
featureforge_event_loop_lag_seconds_created 1.7e9
featureforge_other_total 5.0
"""
ZERO = {"buckets": {0.025: 0.0, 0.05: 0.0, float("inf"): 0.0}, "sum": 0.0, "count": 0.0}


def test_the_lag_is_read_from_the_metrics_and_other_lines_are_ignored():
    lag = bench.parse_lag(TEXT)
    assert lag["buckets"] == {0.025: 90.0, 0.05: 98.0, float("inf"): 100.0}
    assert (lag["sum"], lag["count"]) == (1.5, 100.0)


def test_the_summary_of_a_run_comes_from_the_difference_of_two_scrapes():
    summary = bench.lag_summary(ZERO, bench.parse_lag(TEXT), 10.0)
    assert summary["wakeups_per_s"] == 10.0
    assert abs(summary["mean_ms"] - 15.0) < 1e-9
    assert abs(summary["share_over_50ms"] - 0.02) < 1e-9
    assert abs(summary["p99_ms"] - 50.0) < 1e-9


def test_a_run_without_new_wakeups_has_no_summary():
    assert bench.lag_summary(bench.parse_lag(TEXT), bench.parse_lag(TEXT), 10.0) is None


def test_the_description_names_a_missing_p99():
    lag = {"wakeups_per_s": 49.9, "mean_ms": 0.1, "p99_ms": None, "share_over_50ms": 0.0}
    text = bench.describe_lag(lag)
    assert "p99 n/a" in text and "49.9 wake-ups per s" in text


POOL_TEXT = """\
featureforge_redis_pool_connect_seconds_bucket{le="0.05",outcome="ok",pool="embeddings"} 8.0
featureforge_redis_pool_connect_seconds_bucket{le="+Inf",outcome="ok",pool="embeddings"} 10.0
featureforge_redis_pool_connect_seconds_count{outcome="ok",pool="embeddings"} 10.0
featureforge_redis_pool_connect_seconds_sum{outcome="ok",pool="embeddings"} 0.3
featureforge_redis_pool_connect_seconds_bucket{le="0.05",outcome="error",pool="embeddings"} 0.0
featureforge_redis_pool_connect_seconds_bucket{le="+Inf",outcome="error",pool="embeddings"} 2.0
featureforge_redis_pool_connect_seconds_count{outcome="error",pool="embeddings"} 2.0
featureforge_redis_pool_connect_seconds_sum{outcome="error",pool="embeddings"} 0.12
"""
CONNECT = "featureforge_redis_pool_connect_seconds"


def test_a_histogram_is_read_by_its_labels_and_summed_without_them():
    ok = bench.parse_histogram(POOL_TEXT, CONNECT, {"outcome": "ok"})
    error = bench.parse_histogram(POOL_TEXT, CONNECT, {"outcome": "error"})
    both = bench.parse_histogram(POOL_TEXT, CONNECT)
    assert (ok["count"], ok["sum"]) == (10.0, 0.3)
    assert error["count"] == 2.0
    assert both["count"] == 12.0
    assert both["buckets"][0.05] == 8.0


def test_the_pool_summary_names_the_series_that_have_calls():
    summary = bench.pool_summary("", POOL_TEXT)
    assert summary["connect_ok"]["count"] == 10.0
    assert summary["connect_error"]["count"] == 2.0
    assert summary["connect_error"]["share_over_50ms"] == 1.0
    assert summary["acquire"] is None
    assert summary["hold"] is None
    assert bench.pool_summary("", "") is None
