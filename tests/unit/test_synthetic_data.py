from __future__ import annotations

from collections import Counter
from datetime import timedelta

from featureforge.config import SyntheticDataConfig
from featureforge.synthetic_data import (
    generate_base_events,
    generate_content,
    generate_observation_labels,
    generate_synthetic_dataset,
    generate_users,
    inject_duplicates,
    inject_late_events,
)


def build_test_config() -> SyntheticDataConfig:
    """Build a small deterministic config for synthetic-data unit tests."""
    return SyntheticDataConfig(
        seed=42,
        start_time="2026-01-01T00:00:00Z",
        end_time="2026-01-31T23:59:59Z",
        num_users=3,
        num_content_items=2,
        num_base_events=10,
        num_observations=5,
        duplicate_rate=0.1,
        late_event_rate=0.1,
        label_horizon_days=7,
        max_late_arrival_hours=24,
    )


def test_generates_expected_number_of_users() -> None:
    config = build_test_config()

    users = generate_users(config)

    assert len(users) == config.num_users
    assert users[0].user_id == "user_000001"
    assert users[-1].user_id == "user_000003"


def test_generates_deterministic_users() -> None:
    config = build_test_config()

    first_run = generate_users(config)
    second_run = generate_users(config)

    assert first_run == second_run


def test_generates_expected_number_of_content_items() -> None:
    config = build_test_config()

    content_items = generate_content(config)

    assert len(content_items) == config.num_content_items
    assert content_items[0].content_id == "content_000001"
    assert content_items[-1].content_id == "content_000002"


def test_generates_deterministic_content_items() -> None:
    config = build_test_config()

    first_run = generate_content(config)
    second_run = generate_content(config)

    assert first_run == second_run


def test_generates_expected_number_of_base_events() -> None:
    config = build_test_config()
    users = generate_users(config)
    content_items = generate_content(config)

    events = generate_base_events(config, users, content_items)

    assert len(events) == config.num_base_events
    assert events[0].event_id == "event_00000001"
    assert events[-1].event_id == "event_00000010"


def test_generates_deterministic_base_events() -> None:
    config = build_test_config()
    users = generate_users(config)
    content_items = generate_content(config)

    first_run = generate_base_events(config, users, content_items)
    second_run = generate_base_events(config, users, content_items)

    assert first_run == second_run


def test_base_events_reference_known_entities() -> None:
    config = build_test_config()
    users = generate_users(config)
    content_items = generate_content(config)

    user_ids = {user.user_id for user in users}
    content_ids = {item.content_id for item in content_items}
    events = generate_base_events(config, users, content_items)

    assert all(event.user_id in user_ids for event in events)
    assert all(event.content_id is None or event.content_id in content_ids for event in events)


def test_base_event_time_and_watch_semantics() -> None:
    config = build_test_config()
    users = generate_users(config)
    content_items = generate_content(config)

    events = generate_base_events(config, users, content_items)

    assert all(event.ingested_at == event.event_time for event in events)

    for event in events:
        if event.event_type in {"play", "watch"}:
            assert event.watch_seconds > 0
        else:
            assert event.watch_seconds == 0


def test_injects_expected_number_of_duplicates() -> None:
    config = build_test_config()
    users = generate_users(config)
    content_items = generate_content(config)
    base_events = generate_base_events(config, users, content_items)

    events = inject_duplicates(config, base_events)

    assert len(events) == 11
    assert len([event for event in events if event.is_duplicate]) == 1


def test_duplicate_injection_is_deterministic() -> None:
    config = build_test_config()
    users = generate_users(config)
    content_items = generate_content(config)
    base_events = generate_base_events(config, users, content_items)

    first_run = inject_duplicates(config, base_events)
    second_run = inject_duplicates(config, base_events)

    assert first_run == second_run


def test_duplicate_preserves_original_event_payload() -> None:
    config = build_test_config()
    users = generate_users(config)
    content_items = generate_content(config)
    base_events = generate_base_events(config, users, content_items)

    events = inject_duplicates(config, base_events)

    duplicate = next(event for event in events if event.is_duplicate)
    original_event_id = duplicate.event_id.removesuffix("_duplicate_01")
    original = next(event for event in events if event.event_id == original_event_id)

    assert duplicate.user_id == original.user_id
    assert duplicate.content_id == original.content_id
    assert duplicate.event_type == original.event_type
    assert duplicate.event_time == original.event_time
    assert duplicate.ingested_at == original.ingested_at
    assert duplicate.session_id == original.session_id
    assert duplicate.device_type == original.device_type
    assert duplicate.watch_seconds == original.watch_seconds


def test_duplicate_injection_does_not_mutate_base_events() -> None:
    config = build_test_config()
    users = generate_users(config)
    content_items = generate_content(config)
    base_events = generate_base_events(config, users, content_items)

    inject_duplicates(config, base_events)

    assert len(base_events) == config.num_base_events
    assert all(not event.is_duplicate for event in base_events)


def test_injects_expected_number_of_late_events() -> None:
    config = build_test_config()
    users = generate_users(config)
    content_items = generate_content(config)
    base_events = generate_base_events(config, users, content_items)
    events_with_duplicates = inject_duplicates(config, base_events)

    events = inject_late_events(config, events_with_duplicates)

    assert len(events) == len(events_with_duplicates)
    assert len([event for event in events if event.is_late]) == 1


def test_late_event_injection_is_deterministic() -> None:
    config = build_test_config()
    users = generate_users(config)
    content_items = generate_content(config)
    base_events = generate_base_events(config, users, content_items)
    events_with_duplicates = inject_duplicates(config, base_events)

    first_run = inject_late_events(config, events_with_duplicates)
    second_run = inject_late_events(config, events_with_duplicates)

    assert first_run == second_run


def test_late_events_have_valid_delays() -> None:
    config = build_test_config()
    users = generate_users(config)
    content_items = generate_content(config)
    base_events = generate_base_events(config, users, content_items)
    events_with_duplicates = inject_duplicates(config, base_events)

    events = inject_late_events(config, events_with_duplicates)

    for event in events:
        if event.is_late:
            delay = event.ingested_at - event.event_time
            assert delay > timedelta(0)
            assert delay <= timedelta(hours=config.max_late_arrival_hours)


def test_late_event_injection_preserves_event_payload() -> None:
    config = build_test_config()
    users = generate_users(config)
    content_items = generate_content(config)
    base_events = generate_base_events(config, users, content_items)
    events_with_duplicates = inject_duplicates(config, base_events)

    events = inject_late_events(config, events_with_duplicates)

    for original, updated in zip(events_with_duplicates, events, strict=True):
        assert updated.event_id == original.event_id
        assert updated.user_id == original.user_id
        assert updated.content_id == original.content_id
        assert updated.event_type == original.event_type
        assert updated.event_time == original.event_time
        assert updated.session_id == original.session_id
        assert updated.device_type == original.device_type
        assert updated.watch_seconds == original.watch_seconds
        assert updated.is_duplicate == original.is_duplicate


def test_late_event_injection_does_not_mutate_input_events() -> None:
    config = build_test_config()
    users = generate_users(config)
    content_items = generate_content(config)
    base_events = generate_base_events(config, users, content_items)
    events_with_duplicates = inject_duplicates(config, base_events)

    inject_late_events(config, events_with_duplicates)

    assert all(not event.is_late for event in events_with_duplicates)


def test_generates_expected_number_of_observation_labels() -> None:
    config = build_test_config()
    users = generate_users(config)
    content_items = generate_content(config)
    base_events = generate_base_events(config, users, content_items)
    events = inject_late_events(config, inject_duplicates(config, base_events))

    labels = generate_observation_labels(config, users, events)

    assert len(labels) == config.num_observations
    assert labels[0].label_id == "label_00000001"
    assert labels[-1].label_id == "label_00000005"


def test_observation_label_generation_is_deterministic() -> None:
    config = build_test_config()
    users = generate_users(config)
    content_items = generate_content(config)
    base_events = generate_base_events(config, users, content_items)
    events = inject_late_events(config, inject_duplicates(config, base_events))

    first_run = generate_observation_labels(config, users, events)
    second_run = generate_observation_labels(config, users, events)

    assert first_run == second_run


def test_observation_labels_reference_known_users() -> None:
    config = build_test_config()
    users = generate_users(config)
    content_items = generate_content(config)
    base_events = generate_base_events(config, users, content_items)
    events = inject_late_events(config, inject_duplicates(config, base_events))

    user_ids = {user.user_id for user in users}
    labels = generate_observation_labels(config, users, events)

    assert all(label.user_id in user_ids for label in labels)


def test_observation_labels_have_valid_time_windows() -> None:
    config = build_test_config()
    users = generate_users(config)
    content_items = generate_content(config)
    base_events = generate_base_events(config, users, content_items)
    events = inject_late_events(config, inject_duplicates(config, base_events))

    labels = generate_observation_labels(config, users, events)

    for label in labels:
        assert label.label_window_end == (
            label.observation_time + timedelta(days=config.label_horizon_days)
        )
        assert label.label_window_end <= config.end_time


def test_observation_labels_match_event_activity() -> None:
    config = build_test_config()
    users = generate_users(config)
    content_items = generate_content(config)
    base_events = generate_base_events(config, users, content_items)
    events = inject_late_events(config, inject_duplicates(config, base_events))

    labels = generate_observation_labels(config, users, events)

    for label in labels:
        expected_value = any(
            event.user_id == label.user_id
            and label.observation_time < event.event_time <= label.label_window_end
            for event in events
        )

        assert label.is_active_next_7d is expected_value


def test_generates_complete_synthetic_dataset() -> None:
    config = build_test_config()

    dataset = generate_synthetic_dataset(config)

    assert len(dataset.users) == config.num_users
    assert len(dataset.content_items) == config.num_content_items
    assert len(dataset.events) == 11
    assert len(dataset.labels) == config.num_observations


def test_synthetic_dataset_generation_is_deterministic() -> None:
    config = build_test_config()

    first_run = generate_synthetic_dataset(config)
    second_run = generate_synthetic_dataset(config)

    assert first_run == second_run


def test_synthetic_dataset_contains_expected_event_quality_flags() -> None:
    config = build_test_config()

    dataset = generate_synthetic_dataset(config)

    assert len([event for event in dataset.events if event.is_duplicate]) == 1
    assert len([event for event in dataset.events if event.is_late]) == 1


def test_synthetic_dataset_labels_match_event_activity() -> None:
    config = build_test_config()

    dataset = generate_synthetic_dataset(config)

    for label in dataset.labels:
        expected_value = any(
            event.user_id == label.user_id
            and label.observation_time < event.event_time <= label.label_window_end
            for event in dataset.events
        )

        assert label.is_active_next_7d is expected_value


def test_behavioral_generation_is_deterministic() -> None:
    """Behavioral mode must produce identical events for the same config."""
    config = build_test_config().model_copy(update={"event_generation_mode": "behavioral"})
    users = generate_users(config)
    content_items = generate_content(config)

    first_run = generate_base_events(config, users, content_items)
    second_run = generate_base_events(config, users, content_items)

    assert first_run == second_run


def test_behavioral_generation_preserves_base_event_count() -> None:
    """Behavioral mode must respect the configured event-count contract."""
    config = build_test_config().model_copy(update={"event_generation_mode": "behavioral"})
    users = generate_users(config)
    content_items = generate_content(config)

    events = generate_base_events(config, users, content_items)

    assert len(events) == config.num_base_events


def test_behavioral_generation_creates_uneven_user_activity() -> None:
    """Behavioral mode must create meaningful per-user activity variation."""
    config = build_test_config().model_copy(
        update={
            "event_generation_mode": "behavioral",
            "num_users": 20,
            "num_base_events": 1_000,
        }
    )
    users = generate_users(config)
    content_items = generate_content(config)

    events = generate_base_events(config, users, content_items)
    event_counts = Counter(event.user_id for event in events)

    assert len(event_counts) > 1
    assert max(event_counts.values()) > min(event_counts.values()) * 2


def test_an_event_at_the_observation_time_is_a_feature_and_never_the_label() -> None:
    config = build_test_config()
    users = generate_users(config)[:1]
    content_items = generate_content(config)
    template = generate_base_events(config, users, content_items)[0]
    observed = generate_observation_labels(config, users, [])[0].observation_time

    def first_label(event_time):
        event = template.model_copy(update={"user_id": users[0].user_id, "event_time": event_time})
        return generate_observation_labels(config, users, [event])[0]

    assert first_label(observed).is_active_next_7d is False
    assert first_label(observed + timedelta(microseconds=1)).is_active_next_7d is True
