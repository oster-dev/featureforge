"""Prometheus metrics of the feature serving service (ADR-016)."""

from __future__ import annotations

import asyncio
import gc
import time
from collections import Counter
from collections.abc import Callable, Sequence

from prometheus_client import CollectorRegistry, Gauge, Histogram, generate_latest
from prometheus_client import Counter as PrometheusCounter

from featureforge.embedding_search import LoadedIndex
from featureforge.embedding_serving import EmbeddingEntry
from featureforge.feature_service import FeatureEntry

STATUSES = ("ok", "missing", "stale", "backend_error")
OUTCOMES = ("ok", "request_error", "fail_policy")
DURATION_BUCKETS = (0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25)
LAG_BUCKETS = (0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0)
LAG_INTERVAL = 0.02
GC_BUCKETS = (0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25)
POOL_BUCKETS = (0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 10.0)


class PoolMetrics:
    """The observer of one Redis pool, with its labelled histograms bound once."""

    def __init__(
        self, acquire: Histogram, connect_ok: Histogram, connect_error: Histogram, hold: Histogram
    ) -> None:
        self._acquire = acquire
        self._connect = {True: connect_ok, False: connect_error}
        self._hold = hold

    def acquired(self, seconds: float) -> None:
        self._acquire.observe(seconds)

    def connected(self, seconds: float, ok: bool) -> None:
        self._connect[ok].observe(seconds)

    def held(self, seconds: float) -> None:
        self._hold.observe(seconds)


class ServiceMetrics:
    """Metrics of one app, in a registry of its own.

    The labelled children are bound once, so a lookup only increments plain counters.
    """

    def __init__(self, backend: str = "redis") -> None:
        self.registry = CollectorRegistry()
        duration = Histogram(
            "featureforge_lookup_duration_seconds",
            "Time the service spent on one lookup, measured inside the lookup.",
            ["backend"],
            buckets=DURATION_BUCKETS,
            registry=self.registry,
        )
        entries = PrometheusCounter(
            "featureforge_lookup_entries_total",
            "Entries returned by lookups, by status.",
            ["backend", "status"],
            registry=self.registry,
        )
        requests = PrometheusCounter(
            "featureforge_lookup_requests_total",
            "Lookup requests, by outcome.",
            ["outcome"],
            registry=self.registry,
        )
        self._duration = duration.labels(backend)
        self._entries = {status: entries.labels(backend, status) for status in STATUSES}
        self._requests = {outcome: requests.labels(outcome) for outcome in OUTCOMES}
        gc_pause = Histogram(
            "featureforge_gc_pause_seconds",
            "Time the interpreter spent in one garbage collection, by generation.",
            ["generation"],
            buckets=GC_BUCKETS,
            registry=self.registry,
        )
        self._gc_pause = {
            str(generation): gc_pause.labels(str(generation)) for generation in range(3)
        }
        self._gc_started = 0.0
        embedding_duration = Histogram(
            "featureforge_embedding_lookup_duration_seconds",
            "Time the service spent on one embedding lookup, measured inside the lookup.",
            ["backend"],
            buckets=DURATION_BUCKETS,
            registry=self.registry,
        )
        embedding_entries = PrometheusCounter(
            "featureforge_embedding_entries_total",
            "Embedding entries returned by lookups, by status.",
            ["backend", "status"],
            registry=self.registry,
        )
        embedding_requests = PrometheusCounter(
            "featureforge_embedding_requests_total",
            "Embedding lookup requests, by outcome.",
            ["outcome"],
            registry=self.registry,
        )
        self._embedding_duration = embedding_duration.labels(backend)
        self._embedding_entries = {
            status: embedding_entries.labels(backend, status) for status in STATUSES
        }
        self._embedding_requests = {
            outcome: embedding_requests.labels(outcome) for outcome in OUTCOMES
        }
        self._search_duration = Histogram(
            "featureforge_embedding_search_duration_seconds",
            "Time the service spent on one similarity search, measured inside the search.",
            buckets=LAG_BUCKETS,
            registry=self.registry,
        )
        search_requests = PrometheusCounter(
            "featureforge_embedding_search_requests_total",
            "Similarity search requests, by outcome.",
            ["outcome"],
            registry=self.registry,
        )
        self._search_requests = {
            outcome: search_requests.labels(outcome)
            for outcome in ("ok", "request_error", "overload")
        }
        # error_type is the class name of an exception, so the set of values is small
        self._backend_errors = PrometheusCounter(
            "featureforge_backend_errors_total",
            "Entries that are backend_error, by endpoint and class of the error.",
            ["endpoint", "error_type"],
            registry=self.registry,
        )
        self._internal_errors = PrometheusCounter(
            "featureforge_internal_errors_total",
            "Requests that ended in an unhandled error and answered 500.",
            registry=self.registry,
        )
        self._index_vectors = Gauge(
            "featureforge_embedding_index_vectors",
            "Vectors in the similarity index of an embedding version.",
            ["embedding", "version"],
            registry=self.registry,
        )
        self._index_built = Gauge(
            "featureforge_embedding_index_built_timestamp_seconds",
            "Unix time at which the similarity index of an embedding version was built.",
            ["embedding", "version"],
            registry=self.registry,
        )
        self._loop_lag = Histogram(
            "featureforge_event_loop_lag_seconds",
            "How late the event loop woke a task that sleeps for a fixed interval.",
            buckets=LAG_BUCKETS,
            registry=self.registry,
        )
        self._pool_acquire = Histogram(
            "featureforge_redis_pool_acquire_seconds",
            "Time a request waited for a Redis connection, with the opening of one if it was not connected.",
            ["pool"],
            buckets=POOL_BUCKETS,
            registry=self.registry,
        )
        self._pool_connect = Histogram(
            "featureforge_redis_pool_connect_seconds",
            "Time to open a Redis connection, by outcome.",
            ["pool", "outcome"],
            buckets=POOL_BUCKETS,
            registry=self.registry,
        )
        self._pool_hold = Histogram(
            "featureforge_redis_pool_hold_seconds",
            "Time a request held a Redis connection, from the acquire to the release.",
            ["pool"],
            buckets=POOL_BUCKETS,
            registry=self.registry,
        )

    def record_lookup(self, entries: Sequence[FeatureEntry], elapsed_ms: float) -> None:
        self._record_entries(entries, elapsed_ms)
        self._requests["ok"].inc()

    def record_failed_lookup(self, entries: Sequence[FeatureEntry], elapsed_ms: float) -> None:
        """A lookup that the fail policy turned into a 503 still read its entries."""
        self._record_entries(entries, elapsed_ms)
        self._requests["fail_policy"].inc()

    def _record_entries(self, entries: Sequence[FeatureEntry], elapsed_ms: float) -> None:
        self._duration.observe(elapsed_ms / 1000)
        for status, count in Counter(entry.status for entry in entries).items():
            self._entries[status].inc(count)
        self._record_error_types("features", entries)

    def _record_error_types(
        self, endpoint: str, entries: Sequence[FeatureEntry] | Sequence[EmbeddingEntry]
    ) -> None:
        errors = Counter(entry.error_type for entry in entries if entry.error_type is not None)
        for error_type, count in errors.items():
            self._backend_errors.labels(endpoint, error_type).inc(count)

    def record_internal_error(self) -> None:
        self._internal_errors.inc()

    def record_rejected(self, outcome: str) -> None:
        self._requests[outcome].inc()

    def record_embedding_lookup(self, entries: Sequence[EmbeddingEntry], elapsed_ms: float) -> None:
        self._embedding_duration.observe(elapsed_ms / 1000)
        for status, count in Counter(entry.status for entry in entries).items():
            self._embedding_entries[status].inc(count)
        self._record_error_types("embeddings", entries)
        self._embedding_requests["ok"].inc()

    def record_embedding_rejected(self, outcome: str) -> None:
        self._embedding_requests[outcome].inc()

    def record_embedding_search(self, elapsed_ms: float) -> None:
        self._search_duration.observe(elapsed_ms / 1000)
        self._search_requests["ok"].inc()

    def record_embedding_search_rejected(self, outcome: str = "request_error") -> None:
        self._search_requests[outcome].inc()

    def set_embedding_index(self, loaded: LoadedIndex) -> None:
        labels = (loaded.spec.name, str(loaded.spec.version))
        self._index_vectors.labels(*labels).set(len(loaded.index))
        self._index_built.labels(*labels).set(loaded.built_at.timestamp())

    def record_loop_lag(self, seconds: float) -> None:
        self._loop_lag.observe(seconds)

    def pool_observer(self, pool: str) -> PoolMetrics:
        return PoolMetrics(
            self._pool_acquire.labels(pool),
            self._pool_connect.labels(pool, "ok"),
            self._pool_connect.labels(pool, "error"),
            self._pool_hold.labels(pool),
        )

    def observe_gc(self) -> Callable[[], None]:
        """Time every garbage collection of the interpreter, by generation.

        Returns the function that stops the timing.
        """

        def callback(phase: str, info: dict[str, int]) -> None:
            if phase == "start":
                self._gc_started = time.perf_counter()
            else:
                self._gc_pause[str(info["generation"])].observe(
                    time.perf_counter() - self._gc_started
                )

        gc.callbacks.append(callback)
        return lambda: gc.callbacks.remove(callback)

    def render(self) -> bytes:
        return generate_latest(self.registry)


async def watch_event_loop_lag(metrics: ServiceMetrics, interval: float = LAG_INTERVAL) -> None:
    """Record how late the event loop wakes this task.

    The task sleeps for a fixed interval and compares the time at which it was woken with the time
    it asked for. Everything else that the loop does in between shows up as lag.
    """
    loop = asyncio.get_running_loop()
    while True:
        expected = loop.time() + interval
        await asyncio.sleep(interval)
        metrics.record_loop_lag(max(0.0, loop.time() - expected))
