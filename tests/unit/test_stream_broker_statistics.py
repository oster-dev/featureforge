import json

from prometheus_client import CollectorRegistry

from featureforge.streaming.metrics import STATISTICS_INTERVAL_MS, StreamMetrics, count_brokers_up

GAUGE = "featureforge_stream_brokers_up"


def statistics(*brokers: tuple[str, str]) -> str:
    return json.dumps(
        {
            "brokers": {
                f"broker-{number}": {"state": state, "source": source}
                for number, (state, source) in enumerate(brokers)
            }
        }
    )


def sample(registry: CollectorRegistry) -> float | None:
    return registry.get_sample_value(GAUGE, {"component": "event_writer", "topic": "events"})


def test_it_counts_the_physical_brokers_in_state_up():
    document = statistics(
        ("UP", "configured"),
        ("UP", "learned"),
        ("DOWN", "learned"),
        ("UP", "logical"),
        ("UP", "internal"),
    )

    assert count_brokers_up(document) == 2


def test_a_document_that_cannot_be_read_is_not_a_count():
    for document in ("", "{", "[]", '{"brokers": null}', '{"brokers": {"a": 1}}'):
        assert count_brokers_up(document) is None


def test_the_gauge_starts_at_zero_and_follows_the_statistics():
    registry = CollectorRegistry()
    metrics = StreamMetrics("event_writer", "events", registry)
    assert sample(registry) == 0.0

    metrics.broker_statistics(statistics(("UP", "learned")))
    assert sample(registry) == 1.0

    metrics.broker_statistics(statistics(("DOWN", "learned")))
    assert sample(registry) == 0.0


def test_a_document_that_cannot_be_read_keeps_the_last_value():
    registry = CollectorRegistry()
    metrics = StreamMetrics("event_writer", "events", registry)
    metrics.broker_statistics(statistics(("UP", "learned")))

    metrics.broker_statistics("{")

    assert sample(registry) == 1.0


def test_an_enabled_consumer_reports_its_statistics_and_a_disabled_one_does_not():
    metrics = StreamMetrics("event_writer", "events", CollectorRegistry())

    settings = metrics.consumer_settings()

    assert settings["statistics.interval.ms"] == STATISTICS_INTERVAL_MS
    assert settings["stats_cb"] == metrics.broker_statistics
    assert StreamMetrics.disabled().consumer_settings() == {}
