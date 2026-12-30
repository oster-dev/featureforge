"""Materialize the Kafka updates of any spec-driven feature into Redis (ADR-009)."""

import argparse
import contextlib
import json
import logging
import signal
import threading
import time
from collections import Counter
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from redis import Redis

from featureforge.spec.loader import load_spec
from featureforge.spec.model import FeatureSpec
from featureforge.streaming.cassandra_schema import DEFAULT_KEYSPACE, ensure_schema
from featureforge.streaming.contracts.feature_record import parse_feature_record
from featureforge.streaming.history import Evidence, HistoryTable, open_catalog
from featureforge.streaming.metrics import StreamMetrics, add_metrics_arguments
from featureforge.streaming.store_protocol import OnlineStore, create_online_store

LOGGER = logging.getLogger(__name__)


def default_topic(spec: FeatureSpec) -> str:
    """Return the feature topic name derived from the spec."""
    return f"features.{spec.name.replace('_', '-')}.v{spec.version}"


def open_history(arguments: argparse.Namespace, spec: FeatureSpec) -> HistoryTable | None:
    """Open the history table when --history-root is set (ADR-011), else record no evidence."""
    root = getattr(arguments, "history_root", None)
    if root is None:
        return None
    catalog_url = getattr(arguments, "history_catalog_url", None)
    return HistoryTable(open_catalog(Path(root), catalog_url), spec)


DEFAULT_COMMIT_INTERVAL_SECONDS = 5.0
DEFAULT_MAX_CONSECUTIVE_REJECTED = 100


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Materialize spec-driven feature updates from Kafka into Redis."
    )
    parser.add_argument("--spec", type=Path, required=True)
    parser.add_argument("--bootstrap-servers", default="127.0.0.1:9092")
    parser.add_argument("--redis-url", default="redis://127.0.0.1:6379/0")
    parser.add_argument("--topic", default=None)
    parser.add_argument("--group-id", required=True)
    parser.add_argument("--key-prefix", default=None)
    parser.add_argument("--cassandra-host", default="127.0.0.1")
    parser.add_argument("--cassandra-port", type=int, default=9042)
    parser.add_argument("--cassandra-local-dc", default="datacenter1")
    parser.add_argument("--keyspace", default=DEFAULT_KEYSPACE)
    parser.add_argument("--commit-every", type=int, default=1000)
    parser.add_argument(
        "--max-consecutive-rejected",
        type=int,
        default=DEFAULT_MAX_CONSECUTIVE_REJECTED,
        help=(
            "Stop the run when more than this many records in a row are rejected "
            "(default %(default)s). A valid record resets the count."
        ),
    )
    parser.add_argument(
        "--commit-interval-seconds",
        type=float,
        default=DEFAULT_COMMIT_INTERVAL_SECONDS,
        help="Settle pending evidence and the offset after this many seconds, also when no record arrives.",
    )
    parser.add_argument("--bounded", action="store_true")
    parser.add_argument(
        "--history-root",
        type=Path,
        default=None,
        help="Directory of the local Iceberg history catalog. Omit to record no evidence.",
    )
    parser.add_argument(
        "--history-catalog-url",
        default=None,
        help="SQL catalog URL of the history, for example the PostgreSQL profile. "
        "Omit to use the SQLite file under --history-root.",
    )
    add_metrics_arguments(parser)
    return parser.parse_args(argv)


@contextlib.contextmanager
def open_online_store(arguments: argparse.Namespace, spec: FeatureSpec) -> Iterator[OnlineStore]:
    """Open the online store that the spec names and close its connection afterwards."""
    backend = spec.online.store
    if backend == "redis":
        with Redis.from_url(
            arguments.redis_url,
            decode_responses=True,
            socket_connect_timeout=3,
            socket_timeout=3,
        ) as redis_client:
            if redis_client.ping() is not True:
                raise RuntimeError("Redis connectivity check failed")
            yield create_online_store(
                spec,
                redis_client=redis_client,
                key_prefix=arguments.key_prefix,
            )
    elif backend == "cassandra":
        # The driver is an optional dependency, so it loads only for this backend.
        from featureforge.streaming.cassandra_connection import open_session

        with open_session(
            arguments.cassandra_host,
            arguments.cassandra_port,
            local_dc=arguments.cassandra_local_dc,
        ) as session:
            ensure_schema(session, arguments.keyspace)
            yield create_online_store(
                spec,
                cassandra_session=session,
                keyspace=arguments.keyspace,
                key_prefix=arguments.key_prefix,
            )
    else:
        raise ValueError(f"online store {backend} is not supported")


STARTUP_RETRY_SECONDS = 60.0
STARTUP_RETRY_DELAY_SECONDS = 2.0
EMPTY_TOPIC_LOG_SECONDS = 60.0
COORDINATOR_ERRORS = frozenset(
    {
        KafkaError.COORDINATOR_LOAD_IN_PROGRESS,
        KafkaError.COORDINATOR_NOT_AVAILABLE,
        KafkaError.NOT_COORDINATOR,
    }
)


def read_committed(
    consumer: Consumer,
    partition: TopicPartition,
    stop: threading.Event,
    *,
    timeout_seconds: float = STARTUP_RETRY_SECONDS,
    delay_seconds: float = STARTUP_RETRY_DELAY_SECONDS,
) -> TopicPartition:
    """Read the committed offset and retry while the group coordinator is not ready.

    A broker that has just started answers with NOT_COORDINATOR for a short time. Any other
    error, a stop signal or the end of the time limit raises the error as before.
    """
    deadline = time.monotonic() + timeout_seconds
    while True:
        try:
            committed = consumer.committed([partition], timeout=10)[0]
        except KafkaException as caught:
            failure = caught
        else:
            if committed.error is None:
                return committed
            failure = KafkaException(committed.error)

        error = failure.args[0]
        if error.code() not in COORDINATOR_ERRORS or stop.is_set() or time.monotonic() >= deadline:
            raise failure

        LOGGER.warning(
            "The group coordinator is not ready (%s), retrying in %.0f s",
            error.name(),
            delay_seconds,
        )
        stop.wait(delay_seconds)


def wait_for_first_record(
    consumer: Consumer,
    partition: TopicPartition,
    topic: str,
    stop: threading.Event,
    metrics: StreamMetrics,
    *,
    delay_seconds: float = STARTUP_RETRY_DELAY_SECONDS,
) -> tuple[int, int] | None:
    """Wait until an empty topic holds a record. Return None when the stop signal comes first.

    The wait counts as a poll, so StreamCommandNotPolling does not fire on an empty topic.
    """
    last_log: float | None = None
    while not stop.is_set():
        low, high = consumer.get_watermark_offsets(partition, timeout=10, cached=False)
        metrics.polled()
        if low != high:
            return low, high

        now = time.monotonic()
        if last_log is None or now - last_log >= EMPTY_TOPIC_LOG_SECONDS:
            LOGGER.info("Topic %s holds no record yet, waiting", topic)
            last_log = now
        stop.wait(delay_seconds)
    return None


def rejection_reason(error: ValueError) -> str:
    """The outcome of a record that the parser refuses; the names follow the event writer."""
    if isinstance(error, UnicodeDecodeError):
        return "rejected_invalid_encoding"
    if isinstance(error, json.JSONDecodeError):
        return "rejected_invalid_json"
    return "rejected_feature_contract_violation"


def commit_offset(
    consumer: Consumer,
    partition: TopicPartition,
    next_offset: int,
) -> None:
    result = consumer.commit(
        offsets=[
            TopicPartition(
                partition.topic,
                partition.partition,
                next_offset,
            )
        ],
        asynchronous=False,
    )

    for committed in result or []:
        if committed.error is not None:
            raise KafkaException(committed.error)


def settle(
    consumer: Consumer,
    partition: TopicPartition,
    next_offset: int,
    history: HistoryTable | None,
    pending: list[Evidence],
) -> None:
    """Append the pending evidence, then commit the offset (failure order of ADR-010)."""
    if history is not None and pending:
        added = history.append(pending)
        LOGGER.info("History: %s of %s evidence rows added", added, len(pending))
        pending.clear()
    commit_offset(consumer, partition, next_offset)


def materialize(
    arguments: argparse.Namespace,
    spec: FeatureSpec,
    stop: threading.Event | None = None,
) -> Counter:
    if stop is None:
        stop = threading.Event()
    arguments = argparse.Namespace(
        **{
            "commit_interval_seconds": DEFAULT_COMMIT_INTERVAL_SECONDS,
            "max_consecutive_rejected": DEFAULT_MAX_CONSECUTIVE_REJECTED,
            **vars(arguments),
        }
    )
    if arguments.commit_every < 1:
        raise ValueError("--commit-every must be positive")
    if arguments.commit_interval_seconds <= 0:
        raise ValueError("--commit-interval-seconds must be positive")
    if arguments.max_consecutive_rejected < 1:
        raise ValueError("--max-consecutive-rejected must be positive")

    topic = arguments.topic or default_topic(spec)
    results: Counter = Counter()
    metrics = StreamMetrics.from_arguments(arguments, component="materializer", topic=topic)

    with open_online_store(arguments, spec) as store:
        history = open_history(arguments, spec)
        pending: list[Evidence] = []

        consumer = Consumer(
            {
                "bootstrap.servers": arguments.bootstrap_servers,
                "broker.address.family": "v4",
                "group.id": arguments.group_id,
                "client.id": f"featureforge-stream-redis-materializer-{spec.name}",
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
                "allow.auto.create.topics": False,
                **metrics.consumer_settings(),
            }
        )

        try:
            metadata = consumer.list_topics(topic, timeout=10)
            topic_metadata = metadata.topics.get(topic)

            if topic_metadata is None or topic_metadata.error is not None:
                raise RuntimeError(f"Topic is not available: {topic}")

            if len(topic_metadata.partitions) != 1:
                raise RuntimeError("Only single-partition feature topics are supported")

            partition_id = next(iter(topic_metadata.partitions))
            partition = TopicPartition(topic, partition_id)

            low, high = consumer.get_watermark_offsets(partition, timeout=10, cached=False)

            if low == high:
                if arguments.bounded:
                    raise RuntimeError(
                        f"No readable records in topic {topic!r}: "
                        f"earliest_available_offset={low}, end_offset={high}. "
                        "Refusing to materialize an empty Kafka range."
                    )
                watermarks = wait_for_first_record(consumer, partition, topic, stop, metrics)
                if watermarks is None:
                    return results
                low, high = watermarks

            committed = read_committed(consumer, partition, stop)

            start = committed.offset if committed.offset >= 0 else low
            start = max(start, low)

            LOGGER.info(
                "Start: spec=%s topic=%s group=%s start_offset=%s end_offset=%s bounded=%s",
                spec.name,
                topic,
                arguments.group_id,
                start,
                high,
                arguments.bounded,
            )

            if arguments.bounded and start >= high:
                LOGGER.info(
                    "No pending records for group=%s at end_offset=%s",
                    arguments.group_id,
                    high,
                )
                return results

            consumer.assign([TopicPartition(topic, partition_id, start)])

            since_commit = 0
            last_offset = None
            consecutive_rejected = 0
            last_settle = time.monotonic()

            while not stop.is_set():
                message = consumer.poll(timeout=1.0)
                metrics.polled()

                if message is None:
                    position = start if last_offset is None else last_offset + 1
                    metrics.observe_lag(consumer, partition, position)
                    if (
                        since_commit
                        and last_offset is not None
                        and time.monotonic() - last_settle >= arguments.commit_interval_seconds
                    ):
                        settle(consumer, partition, last_offset + 1, history, pending)
                        metrics.committed(consumer, partition, last_offset + 1)
                        since_commit = 0
                        last_settle = time.monotonic()
                    continue

                if message.error():
                    raise KafkaException(message.error())

                metrics.saw(message)

                record = None
                reason = ""
                detail = ""
                try:
                    payload = message.value()
                    if payload is None:
                        reason = "rejected_tombstone"
                        detail = "Feature tombstones are not supported"
                    else:
                        record = parse_feature_record(payload, spec, composite_keys=True)
                except ValueError as error:
                    reason = rejection_reason(error)
                    detail = str(error)

                if record is None:
                    LOGGER.warning(
                        "Record rejected: reason=%s partition=%s offset=%s detail=%s",
                        reason,
                        message.partition(),
                        message.offset(),
                        detail,
                    )
                    results[reason] += 1
                    metrics.record(reason)
                    consecutive_rejected += 1
                    if consecutive_rejected > arguments.max_consecutive_rejected:
                        if since_commit and last_offset is not None:
                            settle(consumer, partition, last_offset + 1, history, pending)
                            metrics.committed(consumer, partition, last_offset + 1)
                        raise RuntimeError(
                            f"{consecutive_rejected} records in a row were rejected, "
                            f"the last at offset {message.offset()}: {detail}"
                        )
                else:
                    consecutive_rejected = 0
                    try:
                        outcome = store.write(record)
                        results[outcome] += 1
                        metrics.record(outcome)
                        if history is not None and outcome != "stale":
                            pending.append(Evidence(record=record, published_at=datetime.now(UTC)))
                    except Exception:
                        LOGGER.exception(
                            "Materialization failed at partition=%s offset=%s",
                            message.partition(),
                            message.offset(),
                        )
                        # The records before this one are in the store. Their evidence would
                        # be lost with the process, because a replay finds them stale.
                        if since_commit and last_offset is not None:
                            try:
                                settle(consumer, partition, last_offset + 1, history, pending)
                            except Exception:
                                LOGGER.exception("Settling before the stop failed")
                        raise

                message_offset = message.offset()
                if message_offset is None:
                    raise ValueError("Kafka message carries no offset")
                last_offset = message_offset
                since_commit += 1

                if (
                    since_commit >= arguments.commit_every
                    or time.monotonic() - last_settle >= arguments.commit_interval_seconds
                ):
                    settle(consumer, partition, last_offset + 1, history, pending)
                    metrics.committed(consumer, partition, last_offset + 1)
                    since_commit = 0
                    last_settle = time.monotonic()

                if arguments.bounded and last_offset + 1 >= high:
                    break

            if since_commit and last_offset is not None:
                settle(consumer, partition, last_offset + 1, history, pending)
                metrics.committed(consumer, partition, last_offset + 1)

            return results
        finally:
            consumer.close()


def main(argv: list[str] | None = None) -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    arguments = parse_arguments(argv)
    spec = load_spec(arguments.spec)
    stop = threading.Event()
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda *_: stop.set())
    results = materialize(arguments, spec, stop)
    print(
        json.dumps(
            {"store_results": dict(sorted(results.items()))},
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
