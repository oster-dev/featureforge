"""A window that becomes empty gets a closing record (ADR-034)."""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest

from featureforge.spec.flink_plan import (
    accumulate,
    build_flink_plan,
    closing_record,
    entity_value,
    feature_record,
)
from featureforge.spec.loader import load_spec
from featureforge.streaming.contracts.events import InteractionEventV1
from featureforge.streaming.contracts.feature_record import RecordDecoder, decide_record_update

SPECS = Path(__file__).resolve().parents[2] / "feature_repo" / "specs"
USER = "user_000001"
EVENT = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)


def event_payload() -> dict:
    event = InteractionEventV1(
        event_id=uuid4(), event_time=EVENT, ingested_at=EVENT + timedelta(seconds=1),
        user_id=USER, content_id="content_000001", event_type="play", play_seconds=30,
        source="web", schema_version="v1",
    )  # fmt: skip
    return json.loads(event.model_dump_json())


@pytest.fixture(params=["user_play_count_1h.yaml", "user_skip_rate_24h.yaml"])
def setup(request):
    spec = load_spec(SPECS / request.param)
    plan = build_flink_plan(spec, composite_keys=True)
    decoder = RecordDecoder(spec, composite_keys=True)
    size, slide = plan.window_size_ms, plan.window_slide_ms
    end = round(EVENT.timestamp() * 1000) + size - slide
    one = accumulate(plan, event_payload(), plan.zero)
    last_json = feature_record(plan, USER, end - size, end, one)
    return plan, decoder, last_json, (end, size, slide, one)


def test_the_closing_record_is_the_next_window_with_the_empty_values(setup) -> None:
    plan, decoder, last_json, _ = setup
    last = decoder.parse(last_json)
    closing = decoder.parse(closing_record(plan, last_json))
    slide = timedelta(milliseconds=plan.window_slide_ms)
    assert closing.observation_time == last.observation_time + slide
    assert closing.window_start_exclusive == last.window_start_exclusive + slide
    assert all(value in (0, None) for value in closing.counts.values())
    assert all(value in (0.0, None) for value in closing.derived.values())


def test_the_store_replaces_the_last_record_and_never_goes_back(setup) -> None:
    plan, decoder, last_json, _ = setup
    last = decoder.parse(last_json)
    closing = decoder.parse(closing_record(plan, last_json))
    assert decide_record_update(last, closing) == "written"
    assert decide_record_update(closing, last) != "written"


def test_a_late_event_in_the_empty_window_wins_over_the_closing_record(setup) -> None:
    plan, decoder, last_json, (end, size, slide, one) = setup
    closing = decoder.parse(closing_record(plan, last_json))
    late = decoder.parse(feature_record(plan, USER, end + slide - size, end + slide, one))
    assert late.observation_time == closing.observation_time
    assert decide_record_update(closing, late) == "written"


def test_the_entity_of_a_record_is_the_entity_of_its_events(setup) -> None:
    plan, _, last_json, _ = setup
    assert entity_value(plan, last_json) == entity_value(plan, json.dumps(event_payload()))
