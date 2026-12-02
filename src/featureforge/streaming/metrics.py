"""Prometheus metrics of the streaming commands that run outside the Compose stack.

The materializer and the event writer are commands, not services. While they run they serve
metrics on --metrics-port. Without the option they export nothing and cost nothing.
"""

from __future__ import annotations

import argparse
import json
import time
from collections.abc import Callable, Mapping
from typing import Any

from confluent_kafka import TIMESTAMP_NOT_AVAILABLE, KafkaException


def add_metrics_arguments(parser: argparse.ArgumentParser) -> None:
    """Add the options that switch the metrics on."""
    parser.add_argument(
        "--metrics-port",
        type=int,
        default=None,
        help="Serve Prometheus metrics on this port while the command runs. "
        "Omit to export no metrics.",
    )
    parser.add_argument(
        "--metrics-host",
        default="127.0.0.1",
        help="Address of the metrics server. Prometheus in Docker reaches a command on the "
        "host as host.docker.internal.",
    )


STATISTICS_INTERVAL_MS = 5000
_BROKER_SOURCES = ("configured", "learned")


def count_brokers_up(statistics: str) -> int | None:
    """Count the brokers in state UP in a statistics document of librdkafka.

    The logical entries mirror a real broker and are not counted. A document that cannot
    be read is not a count, so None.
    """
    try:
        brokers = json.loads(statistics)["brokers"]
        return sum(
            1
            for broker in brokers.values()
            if broker.get("state") == "UP" and broker.get("source", "configured") in _BROKER_SOURCES
        )
    except (ValueError, KeyError, TypeError, AttributeError):
        return None


class StreamMetrics:
    """The metrics of one streaming command for one topic.

    lag is the end offset that the consumer saw last, minus the next offset it reads.
    The record age is the time between the Kafka timestamp of the last record and its
    processing. It depends on the timestamp that the producer set, so for a replay of
    historical data it is the age of the data and not a delay of the pipeline.
    """

    def __init__(
        self,
        component: str,
        topic: str,
        registry: Any = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.component = component
        self.topic = topic
        self.enabled = registry is not None
        self._clock = clock
        if registry is None:
            return

        from prometheus_client import Counter, Gauge

        labels = ("component", "topic")
        self._records = Counter(
            "featureforge_stream_records_total",
            "Records processed, by outcome.",
            (*labels, "outcome"),
            registry=registry,
        )
        self._committed = Gauge(
            "featureforge_stream_committed_offset",
            "The next offset that was committed.",
            labels,
            registry=registry,
        )
        self._lag = Gauge(
            "featureforge_stream_consumer_lag_records",
            "End offset seen by the consumer minus the next offset to read.",
            labels,
            registry=registry,
        )
        self._last_record = Gauge(
            "featureforge_stream_last_record_timestamp_seconds",
            "Unix time at which the command read its last record.",
            labels,
            registry=registry,
        )
        self._last_poll = Gauge(
            "featureforge_stream_last_poll_timestamp_seconds",
            "Unix time of the last poll of the consumer loop. It stops growing when the loop hangs.",
            labels,
            registry=registry,
        )
        self._age = Gauge(
            "featureforge_stream_record_age_seconds",
            "Age of the last record at its processing, by its Kafka timestamp.",
            labels,
            registry=registry,
        )
        self._brokers_up = Gauge(
            "featureforge_stream_brokers_up",
            "Brokers in state UP. Zero means the consumer has no connection to Kafka.",
            labels,
            registry=registry,
        )
        self._brokers_up.labels(component, topic).set(0)

    @classmethod
    def disabled(cls) -> StreamMetrics:
        return cls("none", "none")

    @classmethod
    def from_arguments(
        cls, arguments: argparse.Namespace, *, component: str, topic: str
    ) -> StreamMetrics:
        """Start the metrics server when --metrics-port is set, else return a no-op."""
        port = getattr(arguments, "metrics_port", None)
        if port is None:
            return cls.disabled()

        from prometheus_client import CollectorRegistry

        registry = CollectorRegistry()
        start_server(port, getattr(arguments, "metrics_host", "127.0.0.1"), registry)
        return cls(component, topic, registry)

    def broker_statistics(self, statistics: str) -> None:
        """Callback of the consumer for its statistics. The consumer calls it from poll()."""
        brokers_up = count_brokers_up(statistics)
        if self.enabled and brokers_up is not None:
            self._brokers_up.labels(self.component, self.topic).set(brokers_up)

    def consumer_settings(self) -> dict[str, Any]:
        """Settings that make a consumer report its broker states to this object."""
        if not self.enabled:
            return {}
        return {
            "statistics.interval.ms": STATISTICS_INTERVAL_MS,
            "stats_cb": self.broker_statistics,
        }

    def polled(self) -> None:
        """Note a poll of the consumer loop, whether or not it returned a record."""
        if self.enabled:
            self._last_poll.labels(self.component, self.topic).set(self._clock())

    def saw(self, message: Any) -> None:
        """Note a record that was read."""
        if not self.enabled:
            return
        now = self._clock()
        self._last_record.labels(self.component, self.topic).set(now)
        kind, milliseconds = message.timestamp()
        if kind != TIMESTAMP_NOT_AVAILABLE and milliseconds is not None and milliseconds >= 0:
            self._age.labels(self.component, self.topic).set(max(now - milliseconds / 1000, 0.0))

    def record(self, outcome: str) -> None:
        if self.enabled:
            self._records.labels(self.component, self.topic, outcome).inc()

    def record_batch(self, outcomes: Mapping[str, int]) -> None:
        if not self.enabled:
            return
        for outcome, count in outcomes.items():
            self._records.labels(self.component, self.topic, outcome).inc(count)

    def committed(self, consumer: Any, partition: Any, next_offset: int) -> None:
        """Note a commit and refresh the lag."""
        if not self.enabled:
            return
        self._committed.labels(self.component, self.topic).set(next_offset)
        self.observe_lag(consumer, partition, next_offset)

    def observe_lag(self, consumer: Any, partition: Any, position: int) -> None:
        """Set the lag from the cached end offset, without asking the broker."""
        if not self.enabled:
            return
        try:
            _, high = consumer.get_watermark_offsets(partition, timeout=5, cached=True)
        except KafkaException:
            return
        if high is None or high < 0:
            return
        self._lag.labels(self.component, self.topic).set(max(high - position, 0))


def start_server(port: int, host: str, registry: Any) -> None:
    from prometheus_client import start_http_server

    start_http_server(port, addr=host, registry=registry)
