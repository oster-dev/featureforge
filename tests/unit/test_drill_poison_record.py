"""Tests for the evaluation of the poison record drill."""

import importlib.util
import sys
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "drill_poison_record.py"
_spec = importlib.util.spec_from_file_location("drill_poison_record", SCRIPT)
assert _spec is not None and _spec.loader is not None
drill = importlib.util.module_from_spec(_spec)
sys.modules["drill_poison_record"] = drill
_spec.loader.exec_module(drill)

TOPIC = "user-embeddings.validated.v1"
DESCRIBE = f"""
GROUP                               TOPIC     PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID  HOST  CLIENT-ID
featureforge-embedding-materializer {TOPIC} 0          6               7               1    -            -     -
"""


def test_the_last_logged_failure_gives_partition_and_offset():
    log = (
        "ERROR x Materialization failed at partition=0 offset=6\n"
        "ValueError: record fields do not match\n"
        "ERROR x Materialization failed at partition=0 offset=9\n"
    )

    assert drill.parse_failed_offset(log) == (0, 9)
    assert drill.parse_failed_offset("nothing here") is None


def test_describe_reads_current_end_and_lag_of_the_partition():
    assert drill.parse_describe(DESCRIBE, TOPIC, 0) == {"current": 6, "log_end": 7, "lag": 1}
    assert drill.parse_describe(DESCRIBE, TOPIC, 1) is None
    assert drill.parse_describe(DESCRIBE, "other", 0) is None


def test_describe_keeps_a_missing_value_as_none():
    text = f"g {TOPIC} 0 - 7 - - - -\n"

    assert drill.parse_describe(text, TOPIC, 0) == {"current": None, "log_end": 7, "lag": None}


def test_the_state_of_a_group_is_found_in_its_row():
    text = (
        "GROUP COORDINATOR (ID) ASSIGNMENT-STRATEGY STATE #MEMBERS\n"
        "featureforge-embedding-materializer kafka:9092 (1) range Empty 0\n"
    )

    assert drill.parse_state(text) == "Empty"
    assert drill.parse_state("Error: group does not exist") is None


def test_the_reset_plan_names_the_new_offset():
    text = f"GROUP TOPIC PARTITION NEW-OFFSET\nfeatureforge-embedding-materializer {TOPIC} 0 7\n"

    assert drill.parse_reset_plan(text, TOPIC, 0) == 7
    assert drill.parse_reset_plan("Error: group is not inactive", TOPIC, 0) is None


def test_missing_history_rows_are_expected_minus_observed():
    assert drill.history_missing(12, 9) == 3
    assert drill.history_missing(12, 12) == 0


def test_the_reset_plan_may_be_printed_on_one_line():
    text = (
        "\nGROUP                          TOPIC                          PARTITION  NEW-OFFSET     "
        f"featureforge-embedding-materializer {TOPIC}   0          7              "
    )

    assert drill.parse_reset_plan(text, TOPIC, 0) == 7
    assert drill.parse_reset_plan(text, TOPIC, 1) is None
