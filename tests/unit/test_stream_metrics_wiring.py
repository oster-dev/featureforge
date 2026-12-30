"""The streaming commands report what they read, write and commit (E1-1)."""

import argparse
import contextlib
from collections import Counter
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest

pytest.importorskip("confluent_kafka")
pytest.importorskip("prometheus_client")

from prometheus_client import CollectorRegistry

from featureforge.streaming import event_writer, materialize_spec
from featureforge.streaming.metrics import StreamMetrics

TOPIC = f"features.test.{uuid4().hex}"


class TimedMessage:
    def __init__(self, offset, milliseconds=995_000):
        self._offset = offset
        self._milliseconds = milliseconds

    def offset(self):
        return self._offset

    def partition(self):
        return 0

    def value(self):
        return b"{}"

    def error(self):
        return None

    def timestamp(self):
        return (1, self._milliseconds)


class FakeConsumer:
    """Reads one single-partition topic. The cached end offset runs ahead of the real one."""

    def __init__(self, polls):
        self.polls = list(polls)
        self.commits = []

    def list_topics(self, topic, **_kwargs):
        partitions = {0: Mock()}
        return SimpleNamespace(topics={topic: SimpleNamespace(error=None, partitions=partitions)})

    def get_watermark_offsets(self, _partition, timeout=None, cached=False):
        return (0, 10) if cached else (0, 3)

    def committed(self, _partitions, **_kwargs):
        return [SimpleNamespace(error=None, offset=-1001)]

    def assign(self, _partitions):
        pass

    def poll(self, **_kwargs):
        return self.polls.pop(0)

    def commit(self, offsets, **_kwargs):
        self.commits.append(offsets[0].offset)
        return []

    def close(self):
        pass


def _metrics(component):
    registry = CollectorRegistry()
    return StreamMetrics(component, TOPIC, registry, clock=lambda: 1000.0), registry


def _sample(registry, name, component, **extra):
    labels = {"component": component, "topic": TOPIC, **extra}
    return registry.get_sample_value(name, labels)


def test_the_materializer_reports_what_it_reads_writes_and_commits(monkeypatch):
    metrics, registry = _metrics("materializer")
    consumer = FakeConsumer([None, TimedMessage(0), TimedMessage(1), TimedMessage(2)])
    outcomes = iter(["written", "written", "stale"])
    store = SimpleNamespace(write=lambda _record: next(outcomes))
    monkeypatch.setattr(materialize_spec, "Consumer", lambda _config: consumer)
    monkeypatch.setattr(
        materialize_spec, "open_online_store", lambda _a, _s: contextlib.nullcontext(store)
    )
    monkeypatch.setattr(
        materialize_spec, "parse_feature_record", lambda _payload, _spec, **_options: object()
    )
    monkeypatch.setattr(
        materialize_spec,
        "StreamMetrics",
        SimpleNamespace(from_arguments=lambda _arguments, *, component, topic: metrics),
    )
    arguments = argparse.Namespace(
        commit_every=2,
        commit_interval_seconds=60.0,
        max_consecutive_rejected=100,
        topic=TOPIC,
        bootstrap_servers="x",
        group_id="g",
        bounded=True,
    )

    results = materialize_spec.materialize(arguments, SimpleNamespace(name="spec"))

    records = "featureforge_stream_records_total"
    assert dict(results) == {"written": 2, "stale": 1}
    assert consumer.commits == [2, 3]
    assert _sample(registry, records, "materializer", outcome="written") == 2
    assert _sample(registry, records, "materializer", outcome="stale") == 1
    assert _sample(registry, "featureforge_stream_committed_offset", "materializer") == 3
    assert _sample(registry, "featureforge_stream_consumer_lag_records", "materializer") == 7
    assert (
        _sample(registry, "featureforge_stream_last_record_timestamp_seconds", "materializer")
        == 1000.0
    )
    assert _sample(registry, "featureforge_stream_record_age_seconds", "materializer") == 5.0
    assert (
        _sample(registry, "featureforge_stream_last_poll_timestamp_seconds", "materializer")
        == 1000.0
    )


def test_the_event_writer_reports_its_batches_and_commits(tmp_path, monkeypatch):
    metrics, registry = _metrics("event_writer")
    consumer = FakeConsumer([None, TimedMessage(0), TimedMessage(1), TimedMessage(2)])
    monkeypatch.setattr(event_writer, "Consumer", lambda _config: consumer)
    monkeypatch.setattr(event_writer, "open_catalog", lambda _root, _url: object())
    monkeypatch.setattr(event_writer, "EventLog", lambda _catalog: object())
    monkeypatch.setattr(
        event_writer, "consume_batch", lambda payloads, _log: Counter(appended=len(payloads))
    )
    monkeypatch.setattr(
        event_writer,
        "StreamMetrics",
        SimpleNamespace(from_arguments=lambda _arguments, *, component, topic: metrics),
    )
    arguments = event_writer.parse_arguments(
        [
            "--topic",
            TOPIC,
            "--group-id",
            "g",
            "--events-root",
            str(tmp_path),
            "--batch-size",
            "2",
            "--bounded",
            "--metrics-port",
            "9102",
        ]
    )

    results = event_writer.write_events(arguments)

    records = "featureforge_stream_records_total"
    assert dict(results) == {"appended": 3}
    assert consumer.commits == [2, 3]
    assert _sample(registry, records, "event_writer", outcome="appended") == 3
    assert _sample(registry, "featureforge_stream_committed_offset", "event_writer") == 3
    assert _sample(registry, "featureforge_stream_consumer_lag_records", "event_writer") == 7
    assert _sample(registry, "featureforge_stream_record_age_seconds", "event_writer") == 5.0
    assert (
        _sample(registry, "featureforge_stream_last_poll_timestamp_seconds", "event_writer")
        == 1000.0
    )


def test_both_commands_accept_the_metrics_port():
    materializer = materialize_spec.parse_arguments(
        ["--spec", "x.yaml", "--group-id", "g", "--metrics-port", "9101"]
    )
    writer = event_writer.parse_arguments(
        ["--topic", "t", "--group-id", "g", "--events-root", "r", "--metrics-port", "9102"]
    )

    assert materializer.metrics_port == 9101
    assert writer.metrics_port == 9102
    assert materialize_spec.parse_arguments(["--spec", "x", "--group-id", "g"]).metrics_port is None


class PollingStopped(Exception):
    pass


class GrowingConsumer(FakeConsumer):
    """The end offset that the consumer saw grows while the topic is idle."""

    def __init__(self, polls, *, idle_high):
        super().__init__(polls)
        self.cached_high = 10
        self.idle_high = idle_high

    def get_watermark_offsets(self, _partition, timeout=None, cached=False):
        return (0, self.cached_high) if cached else (0, 3)

    def poll(self, **_kwargs):
        item = self.polls.pop(0)
        if item is None:
            self.cached_high = self.idle_high
        if isinstance(item, Exception):
            raise item
        return item


def test_the_materializer_reports_a_commit_and_refreshes_the_lag_when_idle(monkeypatch):
    metrics, registry = _metrics("materializer")
    consumer = GrowingConsumer(
        [TimedMessage(0), TimedMessage(1), None, PollingStopped()], idle_high=20
    )
    outcomes = iter(["written", "written"])
    store = SimpleNamespace(write=lambda _record: next(outcomes))
    monkeypatch.setattr(materialize_spec, "Consumer", lambda _config: consumer)
    monkeypatch.setattr(
        materialize_spec, "open_online_store", lambda _a, _s: contextlib.nullcontext(store)
    )
    monkeypatch.setattr(
        materialize_spec, "parse_feature_record", lambda _payload, _spec, **_options: object()
    )
    monkeypatch.setattr(
        materialize_spec,
        "StreamMetrics",
        SimpleNamespace(from_arguments=lambda _arguments, *, component, topic: metrics),
    )
    arguments = argparse.Namespace(
        commit_every=2,
        commit_interval_seconds=60.0,
        max_consecutive_rejected=100,
        topic=TOPIC,
        bootstrap_servers="x",
        group_id="g",
        bounded=False,
    )

    with pytest.raises(PollingStopped):
        materialize_spec.materialize(arguments, SimpleNamespace(name="spec"))

    assert consumer.commits == [2]
    assert _sample(registry, "featureforge_stream_committed_offset", "materializer") == 2
    assert _sample(registry, "featureforge_stream_consumer_lag_records", "materializer") == 18


def test_the_event_writer_refreshes_the_lag_when_idle(tmp_path, monkeypatch):
    metrics, registry = _metrics("event_writer")
    consumer = GrowingConsumer(
        [TimedMessage(0), TimedMessage(1), None, PollingStopped()], idle_high=20
    )
    monkeypatch.setattr(event_writer, "Consumer", lambda _config: consumer)
    monkeypatch.setattr(event_writer, "open_catalog", lambda _root, _url: object())
    monkeypatch.setattr(event_writer, "EventLog", lambda _catalog: object())
    monkeypatch.setattr(
        event_writer, "consume_batch", lambda payloads, _log: Counter(appended=len(payloads))
    )
    monkeypatch.setattr(
        event_writer,
        "StreamMetrics",
        SimpleNamespace(from_arguments=lambda _arguments, *, component, topic: metrics),
    )
    arguments = event_writer.parse_arguments(
        ["--topic", TOPIC, "--group-id", "g", "--events-root", str(tmp_path), "--batch-size", "2"]
    )

    with pytest.raises(PollingStopped):
        event_writer.write_events(arguments)

    assert consumer.commits == [2]
    assert _sample(registry, "featureforge_stream_committed_offset", "event_writer") == 2
    assert _sample(registry, "featureforge_stream_consumer_lag_records", "event_writer") == 18
