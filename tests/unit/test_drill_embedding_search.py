"""Tests of the evaluation of the search overload drill (ADR-032)."""

import importlib.util
import sys
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))
_SPEC = importlib.util.spec_from_file_location(
    "drill_embedding_search", SCRIPTS / "drill_embedding_search.py"
)
drill = importlib.util.module_from_spec(_SPEC)
sys.modules["drill_embedding_search"] = drill
_SPEC.loader.exec_module(drill)

INF = float("inf")


def test_the_quantile_interpolates_inside_the_bucket():
    before = {0.01: 0.0, 0.1: 0.0, INF: 0.0}
    after = {0.01: 50.0, 0.1: 100.0, INF: 100.0}

    assert drill.quantile(0.99, before, after) == pytest.approx(0.0982)


def test_the_quantile_without_searches_is_none():
    same = {0.01: 5.0, 0.1: 5.0, INF: 5.0}

    assert drill.quantile(0.99, same, same) is None


def test_the_quantile_in_the_last_bucket_is_the_last_finite_edge():
    before = {0.01: 0.0, 0.1: 0.0, INF: 0.0}
    after = {0.01: 0.0, 0.1: 0.0, INF: 10.0}

    assert drill.quantile(0.99, before, after) == 0.1


def test_the_alert_times_of_a_full_cycle():
    log = [
        (0.0, "inactive"),
        (60.0, "inactive"),
        (100.0, "pending"),
        (400.0, "firing"),
        (700.0, "firing"),
        (740.0, "inactive"),
    ]

    assert drill.alert_times(log, 90.0, 690.0) == {
        "active_before_the_load": False,
        "pending_after_load_start_s": 10.0,
        "firing_after_load_start_s": 310.0,
        "inactive_after_load_end_s": 50.0,
    }


def test_an_alert_that_is_active_before_the_load_is_reported():
    log = [(10.0, "pending"), (100.0, "inactive")]

    assert drill.alert_times(log, 90.0, 690.0)["active_before_the_load"] is True


def test_the_checks_hold_for_a_full_cycle_and_fail_without_firing():
    rows = [
        {"phase": "baseline", "p99_inside_ms": 30.0},
        {"phase": "load", "p99_inside_ms": 85.2},
    ]
    full = {
        "active_before_the_load": False,
        "pending_after_load_start_s": 10.0,
        "firing_after_load_start_s": 310.0,
        "inactive_after_load_end_s": 50.0,
    }
    silent = {**full, "firing_after_load_start_s": None}

    assert all(drill.evaluate(full, rows, 720.0).values())
    assert drill.evaluate(silent, rows, 720.0)["alert_firing_during_the_load"] is False
