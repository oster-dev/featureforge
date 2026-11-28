"""The window_replace decision orders windows, then the events seen (ADR-017)."""

from datetime import UTC, datetime
from itertools import product

import pytest

from featureforge.streaming.contracts.count_vector import UpdateConflictError
from featureforge.streaming.contracts.window_replace import (
    WindowState,
    decide_window_replace_update,
)

T0 = datetime(2026, 1, 1, 10, tzinfo=UTC)
T1 = datetime(2026, 1, 1, 10, 1, tzinfo=UTC)


def state(
    observation: datetime = T0,
    seen: int = 2,
    recent: tuple[int, ...] = (10, 20),
    plays: int = 2,
    entity: str = "user000001",
) -> WindowState:
    return WindowState(entity, observation, seen, {"play_count": plays, "recent": recent})


def test_a_missing_stored_value_is_written():
    assert decide_window_replace_update(None, state()) == "written"


@pytest.mark.parametrize(
    ("stored", "incoming", "outcome"),
    [
        (state(T0, seen=5), state(T1, seen=1), "written"),
        (state(T1, seen=1), state(T0, seen=5), "stale"),
        (state(seen=2), state(seen=3, recent=(20, 30)), "written"),
        (state(seen=2), state(seen=3), "written"),
        (state(seen=3), state(seen=2), "stale"),
        (state(seen=2), state(seen=2), "unchanged"),
    ],
    ids=[
        "newer window with fewer events",
        "older window with more events",
        "more events and other values",
        "more events and the same values",
        "fewer events",
        "identical",
    ],
)
def test_the_decision_for_each_rule(stored, incoming, outcome):
    assert decide_window_replace_update(stored, incoming) == outcome


def test_the_same_events_seen_with_other_values_is_a_conflict():
    with pytest.raises(UpdateConflictError, match="events_seen=2"):
        decide_window_replace_update(state(seen=2, recent=(10, 20)), state(seen=2, recent=(10, 30)))


def test_every_pair_of_states_follows_the_rule():
    states = [
        state(observation, seen, recent, plays)
        for observation, seen, (recent, plays) in product(
            (T0, T1), (1, 2), (((), 0), ((1,), 1), ((2,), 1))
        )
    ]
    assert len(states) == 12

    for stored, incoming in product(states, states):
        stored_key = (stored.observation_time, stored.events_seen)
        incoming_key = (incoming.observation_time, incoming.events_seen)
        if incoming_key > stored_key:
            expected = "written"
        elif incoming_key < stored_key:
            expected = "stale"
        elif incoming.values == stored.values:
            expected = "unchanged"
        else:
            with pytest.raises(UpdateConflictError):
                decide_window_replace_update(stored, incoming)
            continue
        assert decide_window_replace_update(stored, incoming) == expected, (stored, incoming)


def test_swapping_two_records_swaps_written_and_stale():
    older, newer = state(seen=1, recent=(10,), plays=1), state(seen=2)

    assert decide_window_replace_update(older, newer) == "written"
    assert decide_window_replace_update(newer, older) == "stale"


def test_records_of_different_entities_cannot_be_compared():
    with pytest.raises(ValueError, match="different entities"):
        decide_window_replace_update(state(), state(entity="user000002"))


def test_records_with_different_components_cannot_be_compared():
    other = WindowState("user000001", T0, 2, {"play_count": 2})

    with pytest.raises(ValueError, match="components differ"):
        decide_window_replace_update(state(), other)


@pytest.mark.parametrize("seen", [0, -1, True])
def test_a_state_needs_at_least_one_event_seen(seen):
    with pytest.raises(ValueError, match="events_seen"):
        WindowState("user000001", T0, seen, {"play_count": 1})


def test_a_state_needs_values():
    with pytest.raises(ValueError, match="values must not be empty"):
        WindowState("user000001", T0, 1, {})
