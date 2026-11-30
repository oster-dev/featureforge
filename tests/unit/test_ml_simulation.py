"""The simulator is deterministic and writes events the platform accepts (ADR-018)."""

from dataclasses import replace
from datetime import timedelta

from featureforge.ml.simulation import (
    SimulationConfig,
    simulate_events,
    simulate_observations,
    write_events,
    write_observations,
)
from featureforge.streaming.contracts.events import InteractionEventV1

SMALL = SimulationConfig(num_users=40, days=20, num_observations=50)


def dump(events: list[InteractionEventV1]) -> list[str]:
    return [event.model_dump_json() for event in events]


def test_the_same_seed_gives_the_same_events_and_another_seed_does_not():
    assert dump(simulate_events(SMALL)) == dump(simulate_events(SMALL))
    assert dump(simulate_events(SMALL)) != dump(simulate_events(replace(SMALL, seed=1)))


def test_events_are_unique_sorted_inside_the_period_and_of_every_type():
    events = simulate_events(SMALL)

    assert len({event.event_id for event in events}) == len(events)
    assert [event.event_time for event in events] == sorted(event.event_time for event in events)
    assert all(SMALL.start <= event.event_time < SMALL.end for event in events)
    assert {event.event_type for event in events} == {"impression", "play", "skip", "complete"}


def test_observations_are_distinct_and_have_a_complete_label_window():
    observations = simulate_observations(SMALL)
    earliest = SMALL.start + timedelta(days=SMALL.warmup_days)
    latest = SMALL.end - timedelta(days=SMALL.label_horizon_days)

    assert len(observations) == 50
    assert len({(row["user_id"], row["observation_time"]) for row in observations}) == 50
    assert all(
        earliest.isoformat() <= row["observation_time"] <= latest.isoformat()
        for row in observations
    )
    assert observations == simulate_observations(SMALL)


def test_the_files_hold_events_that_the_contract_accepts(tmp_path):
    events = simulate_events(SMALL)
    events_path = tmp_path / "events.jsonl"
    write_events(events_path, events)
    write_observations(tmp_path / "observations.jsonl", simulate_observations(SMALL))

    lines = events_path.read_text(encoding="utf-8").splitlines()
    assert len(lines) == len(events)
    assert all(InteractionEventV1.model_validate_json(line) for line in lines)
    assert len((tmp_path / "observations.jsonl").read_text().splitlines()) == 50
