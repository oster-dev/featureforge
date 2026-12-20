"""The embedding materializer without external services (ADR-030)."""

import argparse
import contextlib
import math
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock

import pytest

pytest.importorskip("confluent_kafka")

from featureforge.spec.embedding_model import load_embedding_spec
from featureforge.streaming import materialize_embedding as module
from featureforge.streaming.contracts.embedding_record import EmbeddingRecord
from featureforge.streaming.embedding_history import EmbeddingHistory
from featureforge.streaming.history import open_local_catalog

SPEC_PATH = (
    Path(__file__).resolve().parents[2] / "feature_repo" / "embeddings" / "user_embedding.yaml"
)
SPEC = load_embedding_spec(SPEC_PATH)
DIM = SPEC.embedding.dim
OBSERVATION = datetime(2026, 1, 2, 12, tzinfo=UTC)


def make_arguments(**overrides):
    values = {
        "spec": Path("unused.yaml"),
        "bootstrap_servers": "127.0.0.1:9092",
        "redis_url": "redis://127.0.0.1:6379/0",
        "topic": None,
        "group_id": "embedding-materializer-test",
        "key_prefix": "featureforge-stream:test:embedding",
        "commit_every": 1000,
        "commit_interval_seconds": 5.0,
        "max_consecutive_rejected": 100,
        "bounded": True,
    }
    values.update(overrides)
    return argparse.Namespace(**values)


def unit_vector(seed, dim):
    raw = [i + 1 + seed for i in range(dim)]
    norm = math.sqrt(sum(value * value for value in raw))
    return tuple(value / norm for value in raw)


def payload(entity, *, seed=0.0, dim=DIM, observation=OBSERVATION):
    return (
        EmbeddingRecord(
            feature_name=SPEC.name,
            entity_key=SPEC.entity,
            entity_value=entity,
            model_version=SPEC.embedding.model_version,
            observation_time=observation,
            vector=unit_vector(seed, dim),
        )
        .to_json()
        .encode()
    )


class FakeMessage:
    def __init__(self, offset, value):
        self._offset = offset
        self._value = value

    def offset(self):
        return self._offset

    def partition(self):
        return 0

    def value(self):
        return self._value

    def error(self):
        return None


def message(offset, entity="user_000001", **kwargs):
    return FakeMessage(offset, payload(entity, **kwargs))


class FakeConsumer:
    def __init__(self, *, high, messages, actions):
        self.high = high
        self.messages = iter(messages)
        self.actions = actions
        self.commits = []

    def list_topics(self, topic, timeout):
        self.topic = topic
        return Mock(topics={topic: Mock(error=None, partitions={0: Mock()})})

    def get_watermark_offsets(self, partition, timeout, cached):
        return 0, self.high

    def committed(self, partitions, timeout):
        return [Mock(offset=-1001, error=None)]

    def assign(self, partitions):
        pass

    def poll(self, timeout):
        try:
            return next(self.messages)
        except StopIteration as error:
            raise AssertionError("Materializer polled beyond the supplied messages") from error

    def commit(self, *, offsets, asynchronous):
        assert asynchronous is False
        self.commits.append(offsets[0].offset)
        self.actions.append(("commit", offsets[0].offset))
        return []

    def close(self):
        pass


class FakeStore:
    def __init__(self, actions, outcomes):
        self.actions = actions
        self.outcomes = iter(outcomes)

    def write(self, record):
        self.actions.append(("write", record.entity_value))
        try:
            return next(self.outcomes)
        except StopIteration as error:
            raise AssertionError("Unexpected additional Redis write") from error


class FakeHistory:
    def __init__(self, actions, error=None):
        self.actions = actions
        self.error = error

    def append(self, evidence):
        self.actions.append(("append", [item.record.entity_value for item in evidence]))
        if self.error is not None:
            raise self.error
        return len(evidence)


class Run:
    def __init__(
        self,
        monkeypatch,
        *,
        messages,
        outcomes,
        history_factory,
        commit_every=1000,
        max_consecutive_rejected=100,
    ):
        self.actions = []
        self.consumer = FakeConsumer(high=len(messages), messages=messages, actions=self.actions)
        self.history = history_factory(self.actions)
        store = FakeStore(self.actions, outcomes)

        @contextlib.contextmanager
        def open_store(arguments, spec):
            yield store

        monkeypatch.setattr(module, "open_embedding_store", open_store)
        monkeypatch.setattr(module, "Consumer", Mock(return_value=self.consumer))
        monkeypatch.setattr(module, "open_history", Mock(return_value=self.history))
        self.arguments = make_arguments(
            commit_every=commit_every, max_consecutive_rejected=max_consecutive_rejected
        )

    def run(self):
        return module.materialize(self.arguments, SPEC)


def fake_history(actions):
    return FakeHistory(actions)


def no_history(actions):
    return None


def test_evidence_is_appended_after_the_writes_and_before_the_commit(monkeypatch):
    run = Run(
        monkeypatch,
        messages=[message(0, "user_000001"), message(1, "user_000002")],
        outcomes=["written", "written"],
        history_factory=fake_history,
    )

    results = run.run()

    assert run.actions == [
        ("write", "user_000001"),
        ("write", "user_000002"),
        ("append", ["user_000001", "user_000002"]),
        ("commit", 2),
    ]
    assert results == {"written": 2}


def test_the_topic_is_the_source_of_the_spec(monkeypatch):
    run = Run(
        monkeypatch, messages=[message(0)], outcomes=["written"], history_factory=fake_history
    )

    run.run()

    assert run.consumer.topic == SPEC.source
    assert module.default_topic(SPEC) == SPEC.source


def test_a_stale_write_leaves_no_evidence(monkeypatch):
    run = Run(
        monkeypatch,
        messages=[message(0, "user_000001"), message(1, "user_000002")],
        outcomes=["written", "stale"],
        history_factory=fake_history,
    )

    run.run()

    assert ("append", ["user_000001"]) in run.actions
    assert ("append", ["user_000002"]) not in run.actions


def test_commit_every_one_settles_after_each_message(monkeypatch):
    run = Run(
        monkeypatch,
        messages=[message(0, "user_000001"), message(1, "user_000002")],
        outcomes=["written", "written"],
        history_factory=fake_history,
        commit_every=1,
    )

    run.run()

    assert run.actions == [
        ("write", "user_000001"),
        ("append", ["user_000001"]),
        ("commit", 1),
        ("write", "user_000002"),
        ("append", ["user_000002"]),
        ("commit", 2),
    ]


def test_without_a_history_the_offset_is_committed_after_the_write(monkeypatch):
    run = Run(monkeypatch, messages=[message(0)], outcomes=["written"], history_factory=no_history)

    run.run()

    assert run.actions == [("write", "user_000001"), ("commit", 1)]


def test_a_failed_append_commits_no_offset(monkeypatch):
    run = Run(
        monkeypatch,
        messages=[message(0)],
        outcomes=["written"],
        history_factory=lambda actions: FakeHistory(actions, error=RuntimeError("catalog down")),
    )

    with pytest.raises(RuntimeError, match="catalog down"):
        run.run()

    assert run.consumer.commits == []


def test_an_invalid_record_is_counted_and_skipped(monkeypatch):
    run = Run(
        monkeypatch,
        messages=[message(0, dim=DIM + 1)],
        outcomes=[],
        history_factory=fake_history,
    )

    results = run.run()

    assert results == {"rejected_embedding_contract_violation": 1}
    assert run.actions == [("commit", 1)]


def test_a_cassandra_spec_is_refused():
    cassandra = SPEC.model_copy(
        update={"online": SPEC.online.model_copy(update={"store": "cassandra"})}
    )

    with pytest.raises(ValueError, match="not supported"):
        with module.open_embedding_store(make_arguments(), cassandra):
            pass


def test_the_real_history_holds_each_update_once_across_two_runs(monkeypatch, tmp_path):
    def real_history(actions):
        return EmbeddingHistory(open_local_catalog(tmp_path), SPEC)

    def messages():
        later = OBSERVATION + timedelta(minutes=5)
        return [
            message(0, "user_000001", seed=0.0),
            message(1, "user_000002", seed=2.0),
            FakeMessage(2, payload("user_000001", seed=1.0, observation=later)),
        ]

    first = Run(
        monkeypatch,
        messages=messages(),
        outcomes=["written", "written", "written"],
        history_factory=real_history,
    )
    first.run()
    table = first.history.table
    rows = table.scan().to_arrow().to_pylist()

    second = Run(
        monkeypatch,
        messages=messages(),
        outcomes=["unchanged", "unchanged", "unchanged"],
        history_factory=real_history,
    )
    second.run()
    rows_after = second.history.table.scan().to_arrow().to_pylist()

    assert len(rows) == 3
    assert len(rows_after) == 3
    assert all(row["published_at"].tzinfo is not None for row in rows)
    assert {row[SPEC.entity] for row in rows} == {"user_000001", "user_000002"}


class CoordinatorConsumer:
    def __init__(self, codes, *, as_exception):
        self.codes = list(codes)
        self.as_exception = as_exception
        self.calls = 0

    def committed(self, partitions, timeout):
        self.calls += 1
        if self.codes:
            error = module.KafkaError(self.codes.pop(0))
            if self.as_exception:
                raise module.KafkaException(error)
            return [Mock(offset=-1001, error=error)]
        return [Mock(offset=5, error=None)]


@pytest.mark.parametrize("as_exception", [True, False])
def test_a_coordinator_that_is_not_ready_is_retried(as_exception):
    consumer = CoordinatorConsumer(
        [module.KafkaError.NOT_COORDINATOR, module.KafkaError.COORDINATOR_NOT_AVAILABLE],
        as_exception=as_exception,
    )

    committed = module.read_committed(consumer, Mock(), module.threading.Event(), delay_seconds=0)

    assert committed.offset == 5
    assert consumer.calls == 3


def test_another_error_is_raised_at_once():
    consumer = CoordinatorConsumer([module.KafkaError.UNKNOWN_TOPIC_OR_PART], as_exception=True)

    with pytest.raises(module.KafkaException):
        module.read_committed(consumer, Mock(), module.threading.Event(), delay_seconds=0)

    assert consumer.calls == 1


def test_the_retry_ends_at_the_time_limit():
    consumer = CoordinatorConsumer([module.KafkaError.NOT_COORDINATOR] * 50, as_exception=True)

    with pytest.raises(module.KafkaException):
        module.read_committed(
            consumer, Mock(), module.threading.Event(), timeout_seconds=0, delay_seconds=0
        )

    assert consumer.calls == 1


def test_a_stop_signal_ends_the_retry():
    consumer = CoordinatorConsumer([module.KafkaError.NOT_COORDINATOR] * 50, as_exception=True)
    stop = module.threading.Event()
    stop.set()

    with pytest.raises(module.KafkaException):
        module.read_committed(consumer, Mock(), stop, delay_seconds=0)

    assert consumer.calls == 1


class WatermarkConsumer:
    def __init__(self, watermarks, stop=None):
        self.watermarks = list(watermarks)
        self.stop = stop

    def get_watermark_offsets(self, partition, timeout, cached):
        if self.stop is not None:
            self.stop.set()
        return self.watermarks.pop(0)


def test_an_empty_topic_is_awaited_until_it_holds_a_record():
    consumer = WatermarkConsumer([(0, 0), (0, 0), (0, 2)])
    metrics = Mock()

    result = module.wait_for_first_record(
        consumer, Mock(), "topic", module.threading.Event(), metrics, delay_seconds=0
    )

    assert result == (0, 2)
    assert metrics.polled.call_count == 3


def test_a_stop_signal_ends_the_wait_on_an_empty_topic():
    stop = module.threading.Event()
    consumer = WatermarkConsumer([(0, 0)], stop=stop)

    result = module.wait_for_first_record(consumer, Mock(), "topic", stop, Mock(), delay_seconds=0)

    assert result is None


def test_a_refused_record_between_valid_ones_is_skipped(monkeypatch):
    run = Run(
        monkeypatch,
        messages=[message(0, "user_000001"), message(1, dim=DIM + 1), message(2, "user_000002")],
        outcomes=["written", "written"],
        history_factory=fake_history,
    )

    results = run.run()

    assert results == {"written": 2, "rejected_embedding_contract_violation": 1}
    assert run.actions == [
        ("write", "user_000001"),
        ("write", "user_000002"),
        ("append", ["user_000001", "user_000002"]),
        ("commit", 3),
    ]


def test_each_kind_of_refusal_has_its_own_outcome(monkeypatch):
    run = Run(
        monkeypatch,
        messages=[
            FakeMessage(0, None),
            FakeMessage(1, b"\xff\xff\xff"),
            FakeMessage(2, b"{not json"),
            message(3, dim=DIM + 1),
        ],
        outcomes=[],
        history_factory=no_history,
    )

    results = run.run()

    assert results == {
        "rejected_tombstone": 1,
        "rejected_invalid_encoding": 1,
        "rejected_invalid_json": 1,
        "rejected_embedding_contract_violation": 1,
    }
    assert run.actions == [("commit", 4)]


def test_a_run_of_refusals_beyond_the_limit_stops_after_settling(monkeypatch):
    run = Run(
        monkeypatch,
        messages=[
            message(0, "user_000001"),
            message(1, dim=DIM + 1),
            message(2, dim=DIM + 1),
            message(3, dim=DIM + 1),
        ],
        outcomes=["written"],
        history_factory=fake_history,
        max_consecutive_rejected=2,
    )

    with pytest.raises(RuntimeError, match="3 records in a row were rejected"):
        run.run()

    assert run.actions == [
        ("write", "user_000001"),
        ("append", ["user_000001"]),
        ("commit", 3),
    ]


def test_a_valid_record_resets_the_count_of_refusals(monkeypatch):
    run = Run(
        monkeypatch,
        messages=[
            message(0, dim=DIM + 1),
            message(1, dim=DIM + 1),
            message(2, "user_000001"),
            message(3, dim=DIM + 1),
            message(4, dim=DIM + 1),
        ],
        outcomes=["written"],
        history_factory=no_history,
        max_consecutive_rejected=2,
    )

    results = run.run()

    assert results == {"rejected_embedding_contract_violation": 4, "written": 1}
    assert run.actions == [("write", "user_000001"), ("commit", 5)]


def test_the_limit_of_refusals_must_be_positive():
    with pytest.raises(ValueError, match="--max-consecutive-rejected must be positive"):
        module.materialize(make_arguments(max_consecutive_rejected=0), SPEC)


def written_then_store_down():
    yield "written"
    raise RuntimeError("store down")


def test_a_store_failure_still_raises_without_a_settle(monkeypatch):
    run = Run(
        monkeypatch,
        messages=[message(0, "user_000001"), message(1, "user_000002")],
        outcomes=written_then_store_down(),
        history_factory=fake_history,
    )

    with pytest.raises(RuntimeError, match="store down"):
        run.run()

    assert run.actions == [("write", "user_000001"), ("write", "user_000002")]
    assert run.consumer.commits == []
