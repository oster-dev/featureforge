import sys
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"
sys.path.insert(0, str(SCRIPTS))

import profile_feature_serving as profile  # noqa: E402


def test_thread_delta_orders_by_cpu_and_counts_new_threads():
    before = {1: (1.0, 0.5), 2: (0.1, 0.0)}
    after = {1: (1.6, 0.7), 2: (0.1, 0.1), 3: (0.2, 0.0)}
    rows = profile.thread_delta(before, after)
    assert [row["thread"] for row in rows] == [1, 3, 2]
    assert round(rows[0]["user_s"], 3) == 0.6
    assert round(rows[0]["system_s"], 3) == 0.2


def test_thread_summary_splits_the_server_cores():
    rows = [
        {"thread": 1, "user_s": 0.6, "system_s": 0.2},
        {"thread": 2, "user_s": 0.1, "system_s": 0.1},
    ]
    summary = profile.thread_summary(rows, 1.0)
    assert summary["threads"] == 2
    assert round(summary["busiest_cores"], 3) == 0.8
    assert round(summary["others_cores"], 3) == 0.2
    assert round(summary["system_share"], 3) == 0.3


def test_thread_summary_without_cpu_time():
    assert profile.thread_summary([], 0.0)["busiest_cores"] == 0.0


def test_top_functions_ranks_by_own_time_and_shares():
    functions = [
        {"name": "a", "module": "m", "ncall": 1, "own_s": 1.0, "total_s": 2.0},
        {"name": "b", "module": "m", "ncall": 5, "own_s": 3.0, "total_s": 3.0},
    ]
    top = profile.top_functions(functions, 4.0, 1)
    assert top == [{"function": "m:b", "calls": 5, "own_s": 3.0, "own_share": 0.75}]
