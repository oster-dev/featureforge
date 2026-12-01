"""The metrics of the streaming commands, with fake consumers and messages."""

import argparse

import pytest

pytest.importorskip("confluent_kafka")
pytest.importorskip("prometheus_client")

from confluent_kafka import KafkaException
from prometheus_client import CollectorRegistry

from featureforge.streaming import metrics as metrics_module
from featureforge.streaming.metrics import StreamMetrics, add_metrics_arguments

LABELS = {"component": "materializer", "topic": "features.test.v1"}


class FakeConsumer:
    def __init__(self, high: int | Exception) -> None:
        self.high = high
        self.cached_flags: list[bool] = []

    def get_watermark_offsets(self, partition, timeout=None, cached=False):
        self.cached_flags.append(cached)
        if isinstance(self.high, Exception):
            raise self.high
        return 0, self.high


class FakeMessage:
    def __init__(self, milliseconds: int, kind: int = 1) -> None:
        self._timestamp = (kind, milliseconds)

    def timestamp(self):
        return self._timestamp


def _metrics(clock=lambda: 1000.0):
    registry = CollectorRegistry()
    return StreamMetrics("materializer", "features.test.v1", registry, clock), registry


def test_disabled_metrics_accept_every_call_and_touch_nothing():
    metrics = StreamMetrics.disabled()

    metrics.saw(object())
    metrics.record("written")
    metrics.record_batch({"appended": 1})
    metrics.committed(object(), object(), 5)
    metrics.observe_lag(object(), object(), 5)

    assert metrics.enabled is False


def test_records_are_counted_by_outcome():
    metrics, registry = _metrics()

    metrics.record("written")
    metrics.record("written")
    metrics.record("stale")

    sample = "featureforge_stream_records_total"
    assert registry.get_sample_value(sample, {**LABELS, "outcome": "written"}) == 2
    assert registry.get_sample_value(sample, {**LABELS, "outcome": "stale"}) == 1


def test_a_batch_adds_its_counts():
    metrics, registry = _metrics()

    metrics.record_batch({"appended": 3, "duplicate": 1})

    sample = "featureforge_stream_records_total"
    assert registry.get_sample_value(sample, {**LABELS, "outcome": "appended"}) == 3
    assert registry.get_sample_value(sample, {**LABELS, "outcome": "duplicate"}) == 1


def test_a_record_sets_its_read_time_and_its_age():
    metrics, registry = _metrics(clock=lambda: 1000.0)

    metrics.saw(FakeMessage(milliseconds=990_000))

    assert (
        registry.get_sample_value("featureforge_stream_last_record_timestamp_seconds", LABELS)
        == 1000.0
    )
    assert registry.get_sample_value("featureforge_stream_record_age_seconds", LABELS) == 10.0


def test_a_record_without_a_kafka_timestamp_has_no_age():
    metrics, registry = _metrics()

    metrics.saw(FakeMessage(milliseconds=-1, kind=0))

    assert (
        registry.get_sample_value("featureforge_stream_last_record_timestamp_seconds", LABELS)
        == 1000.0
    )
    assert registry.get_sample_value("featureforge_stream_record_age_seconds", LABELS) is None


def test_the_lag_is_the_end_offset_minus_the_next_offset_and_uses_the_cache():
    metrics, registry = _metrics()
    consumer = FakeConsumer(high=150)

    metrics.committed(consumer, object(), 100)

    assert registry.get_sample_value("featureforge_stream_consumer_lag_records", LABELS) == 50
    assert registry.get_sample_value("featureforge_stream_committed_offset", LABELS) == 100
    assert consumer.cached_flags == [True]


def test_the_lag_never_goes_negative():
    metrics, registry = _metrics()

    metrics.observe_lag(FakeConsumer(high=90), object(), 100)

    assert registry.get_sample_value("featureforge_stream_consumer_lag_records", LABELS) == 0


@pytest.mark.parametrize("high", [-1001, KafkaException("broker unreachable")])
def test_an_unknown_end_offset_leaves_the_lag_unset(high):
    metrics, registry = _metrics()

    metrics.observe_lag(FakeConsumer(high=high), object(), 100)

    assert registry.get_sample_value("featureforge_stream_consumer_lag_records", LABELS) is None


def test_the_server_starts_only_with_a_port(monkeypatch):
    started = []
    monkeypatch.setattr(
        metrics_module, "start_server", lambda port, host, registry: started.append((port, host))
    )

    off = StreamMetrics.from_arguments(
        argparse.Namespace(metrics_port=None), component="materializer", topic="t"
    )
    on = StreamMetrics.from_arguments(
        argparse.Namespace(metrics_port=9101, metrics_host="127.0.0.1"),
        component="materializer",
        topic="t",
    )

    assert off.enabled is False
    assert on.enabled is True
    assert started == [(9101, "127.0.0.1")]


def test_the_options_default_to_no_metrics():
    parser = argparse.ArgumentParser()
    add_metrics_arguments(parser)

    assert parser.parse_args([]).metrics_port is None
    assert parser.parse_args(["--metrics-port", "9101"]).metrics_port == 9101
    assert parser.parse_args([]).metrics_host == "127.0.0.1"


def test_a_poll_sets_its_time_even_without_a_record():
    metrics, registry = _metrics(clock=lambda: 1000.0)

    metrics.polled()

    assert (
        registry.get_sample_value("featureforge_stream_last_poll_timestamp_seconds", LABELS)
        == 1000.0
    )
    assert (
        registry.get_sample_value("featureforge_stream_last_record_timestamp_seconds", LABELS)
        is None
    )


def test_a_disabled_metrics_object_accepts_a_poll():
    StreamMetrics.disabled().polled()
