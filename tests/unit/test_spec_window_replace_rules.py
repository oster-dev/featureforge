"""The spec rules of window_replace: the reserved name and the integer field (ADR-017)."""

import pytest
import yaml

from featureforge.spec.model import FeatureSpec
from featureforge.spec.reference import validate_event_fields

TEMPLATE = """\
name: window_replace_rules_test
version: 1
owner: test
description: Rule test.
entity: user_id
source: interaction-events.validated.v1
aggregations:
%(aggregations)s
%(derived)swindow: {size: 1h, slide: 1m, boundary: right_closed}
lateness: {watermark_delay: 10m, allowed: 30m}
dedupe: {key: event_id, ttl: 24h}
online: {store: redis, ttl: 2h, update_policy: %(policy)s}
offline: {store: iceberg, table: features.window_replace_rules_test}
freshness_slo: 15m
"""


def build(aggregations: str, policy: str = "window_replace", derived: str = "") -> FeatureSpec:
    text = TEMPLATE % {"aggregations": aggregations, "policy": policy, "derived": derived}
    return FeatureSpec.model_validate(yaml.safe_load(text))


def test_events_seen_is_reserved_for_an_aggregation_under_window_replace():
    with pytest.raises(ValueError, match="'events_seen' is reserved"):
        build("  - {name: events_seen, op: count}")


def test_events_seen_is_reserved_for_a_derived_value_under_window_replace():
    with pytest.raises(ValueError, match="'events_seen' is reserved"):
        build(
            "  - {name: play_count, op: count}",
            derived='derived:\n  events_seen: "play_count * 2"\n',
        )


def test_events_seen_is_a_free_name_under_other_policies():
    spec = build("  - {name: events_seen, op: count}", policy="append_only")

    assert spec.aggregations[0].name == "events_seen"


def test_a_last_k_over_an_integer_field_is_valid_under_window_replace():
    spec = build("  - {name: recent, op: last_k, column: play_seconds, k: 3}")

    validate_event_fields(spec)


def test_a_last_k_over_a_text_field_is_rejected_under_window_replace():
    spec = build("  - {name: recent, op: last_k, column: content_id, k: 3}")

    with pytest.raises(ValueError, match="uses last_k over 'content_id'.*not an integer"):
        validate_event_fields(spec)


def build_with_fallback(aggregations: str, defaults: dict[str, float]) -> FeatureSpec:
    text = TEMPLATE % {"aggregations": aggregations, "policy": "window_replace", "derived": ""}
    data = yaml.safe_load(text)
    data["online"]["fallback"] = {"policy": "default_value", "defaults": defaults}
    return FeatureSpec.model_validate(data)


def test_a_default_value_fallback_cannot_name_a_last_k():
    with pytest.raises(ValueError, match="cannot name a last_k aggregation"):
        build_with_fallback(
            "  - {name: recent, op: last_k, column: play_seconds, k: 3}", {"recent": 0.0}
        )


def test_a_default_value_fallback_still_works_for_a_count_under_window_replace():
    spec = build_with_fallback("  - {name: play_count, op: count}", {"play_count": 0.0})

    assert spec.online.fallback.defaults == {"play_count": 0.0}


@pytest.mark.parametrize("column", ["content_id", "play_seconds"])
def test_approx_distinct_counts_a_string_or_an_integer_field(column):
    validate_event_fields(build(f"  - {{name: distinct, op: approx_distinct, column: {column}}}"))


def test_approx_distinct_refuses_a_field_that_is_not_a_string_or_an_integer():
    spec = build("  - {name: distinct, op: approx_distinct, column: event_time}")

    with pytest.raises(ValueError, match="counts distinct values of 'event_time'"):
        validate_event_fields(spec)
