"""Tests for the evaluation of the crash loop drill."""

import importlib.util
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "drill_crash_loop.py"
_spec = importlib.util.spec_from_file_location("drill_crash_loop", SCRIPT)
assert _spec is not None and _spec.loader is not None
drill = importlib.util.module_from_spec(_spec)
sys.modules["drill_crash_loop"] = drill
_spec.loader.exec_module(drill)

LOOP = [
    (10.0, "start", None),
    (13.0, "die", 1),
    (13.2, "start", None),
    (16.0, "die", 1),
    (16.6, "start", None),
]


def test_parse_events_reads_time_action_and_exit_code():
    text = "13000000000 die 1\n10000000000 start \nnoise\n"

    assert drill.parse_events(text) == [(10.0, "start", None), (13.0, "die", 1)]


def test_lives_pair_each_start_with_its_die():
    runs = drill.lives(LOOP)

    assert [r["start"] for r in runs] == [10.0, 13.2, 16.6]
    assert [r["end"] for r in runs] == [13.0, 16.0, None]


def test_a_die_without_a_start_is_skipped():
    assert drill.lives([(5.0, "die", 0), (6.0, "start", None)]) == [
        {"start": 6.0, "end": None, "exit_code": None}
    ]


def test_evaluate_gives_uptimes_delays_and_exit_codes():
    result = drill.evaluate(LOOP, [], [], [], 0.0)

    assert result["starts"] == 3
    assert result["uptimes"] == pytest.approx([3.0, 2.8])
    assert result["delays"] == pytest.approx([0.2, 0.6])
    assert result["exit_codes"] == [1]
    assert result["still_running"] is True


def test_longest_run_counts_consecutive_samples_of_one_value():
    points = [(0, 1.0), (5, 0.0), (10, 0.0), (15, 1.0), (20, 0.0)]

    assert drill.longest_run(points, 0.0) == 10.0
    assert drill.longest_run(points, 1.0) == 5.0


def test_share_and_changes_of_the_up_series():
    points = [(0, 1.0), (5, 0.0), (10, 0.0), (15, 1.0)]

    assert drill.share(points, 1.0) == pytest.approx(0.5)
    assert drill.changes(points) == 2
    assert drill.share([], 1.0) is None


def test_a_loop_whose_up_keeps_flipping_never_fires():
    up = [(5.0 * i, float(i % 2)) for i in range(40)]

    result = drill.evaluate(LOOP, up, [(10.0, 1.0)], [], 0.0)

    assert result["up_changes"] == 39
    assert result["longest_down_seconds"] == 5.0
    assert result["first_pending_after"] == 10.0
    assert result["pending_seconds"] == 5.0
    assert result["first_firing_after"] is None
    assert result["firing_seconds"] == 0.0


def test_a_stopped_service_fires_after_the_pending_phase():
    up = [(5.0 * i, 0.0) for i in range(60)]
    pending = [(15.0 + 5 * i, 1.0) for i in range(24)]
    firing = [(135.0 + 5 * i, 1.0) for i in range(30)]

    result = drill.evaluate([(1.0, "die", 0)], up, pending, firing, 0.0)

    assert result["starts"] == 0
    assert result["longest_down_seconds"] == 300.0
    assert result["first_firing_after"] == 135.0
    assert result["firing_seconds"] == 150.0
