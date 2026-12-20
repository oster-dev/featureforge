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


def vector(*values):
    result = [{"metric": {}, "value": [1.0, str(value)]} for value in values]
    return {"status": "success", "data": {"resultType": "vector", "result": result}}


def test_the_rejected_records_of_the_log_give_reason_partition_and_offset():
    log = (
        "WARNING x Record rejected: reason=rejected_embedding_contract_violation "
        "partition=0 offset=6 detail=bad\n"
        "INFO x something else\n"
        "WARNING x Record rejected: reason=rejected_tombstone partition=0 offset=9 detail=x\n"
    )

    assert drill.parse_rejected(log) == [
        ("rejected_embedding_contract_violation", 0, 6),
        ("rejected_tombstone", 0, 9),
    ]
    assert drill.parse_rejected("nothing here") == []


def test_the_starts_and_the_failures_of_the_service_are_counted():
    log = (
        "INFO x Start: spec=user_embedding topic=t group=g start_offset=0 end_offset=3 bounded=False\n"
        "ERROR x Materialization failed at partition=0 offset=4\n"
    )

    assert drill.count_starts(log) == 1
    assert drill.count_failures(log) == 1
    assert drill.count_starts("") == 0
    assert drill.count_failures("") == 0


def test_a_vector_is_summed_and_an_empty_one_is_none():
    assert drill.parse_vector(vector(1)) == 1.0
    assert drill.parse_vector(vector(1, 2)) == 3.0
    assert drill.parse_vector(vector()) is None
    assert drill.parse_vector({}) is None


def test_the_states_of_an_alert_are_listed():
    payload = {
        "data": {
            "result": [
                {
                    "metric": {"alertname": "StreamRecordsRejected", "alertstate": "pending"},
                    "value": [1, "1"],
                }
            ]
        }
    }

    assert drill.alert_states(payload) == ["pending"]
    assert drill.alert_states(vector()) == []
    assert drill.alert_states({}) == []


def test_describe_reads_current_end_and_lag_of_the_partition():
    assert drill.parse_describe(DESCRIBE, TOPIC, 0) == {"current": 6, "log_end": 7, "lag": 1}
    assert drill.parse_describe(DESCRIBE, TOPIC, 1) is None
    assert drill.parse_describe(DESCRIBE, "other", 0) is None


def test_describe_keeps_a_missing_value_as_none():
    text = f"g {TOPIC} 0 - 7 - - - -\n"

    assert drill.parse_describe(text, TOPIC, 0) == {"current": None, "log_end": 7, "lag": None}


def test_missing_history_rows_are_expected_minus_observed():
    assert drill.history_missing(12, 9) == 3
    assert drill.history_missing(12, 12) == 0
