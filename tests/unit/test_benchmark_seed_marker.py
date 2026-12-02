"""Tests for the reuse check of the benchmark seed (drill cassandra-outage-under-load, run 1)."""

import importlib.util
import json
import sys
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "benchmark_feature_serving.py"
_spec = importlib.util.spec_from_file_location("benchmark_seed_under_test", SCRIPT)
benchmark = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = benchmark
_spec.loader.exec_module(benchmark)

NOW = 1_000_000.0


def marker(entities=20000, expires_in=7200.0):
    return json.dumps({"entities": entities, "expires_at": NOW + expires_in})


def test_the_marker_holds_the_first_expiry():
    data = json.loads(benchmark.seed_marker(5, NOW, [7200, 90000]))
    assert data == {"entities": 5, "expires_at": NOW + 7200}


def test_a_seed_that_outlives_the_run_and_the_reserve_is_reused():
    assert benchmark.seed_is_valid(marker(expires_in=1000), 20000, 600, NOW)
    assert benchmark.seed_is_valid(marker(expires_in=9000).encode(), 20000, 600, NOW)


def test_a_seed_that_expires_during_the_run_is_replaced():
    assert not benchmark.seed_is_valid(marker(expires_in=430), 20000, 610, NOW)


def test_the_reserve_counts_exactly():
    assert not benchmark.seed_is_valid(marker(expires_in=899), 20000, 600, NOW)
    assert benchmark.seed_is_valid(marker(expires_in=900), 20000, 600, NOW)


def test_a_missing_old_or_differently_sized_seed_is_replaced():
    assert not benchmark.seed_is_valid(None, 20000, 1, NOW)
    assert not benchmark.seed_is_valid(json.dumps({"entities": 20000}), 20000, 1, NOW)
    assert not benchmark.seed_is_valid(marker(entities=10), 20000, 1, NOW)


def test_the_data_has_to_live_for_every_rate_and_repeat():
    assert benchmark.needed_seconds([1000], 10, 600, 1) == 610
    assert benchmark.needed_seconds([100, 200], 10, 60, 2) == 260
