"""Unit tests for the spec-driven Kafka-to-Redis materializer without external services."""

import argparse
import json
import threading
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock

import pytest

pytest.importorskip("confluent_kafka")


from featureforge.spec.loader import load_spec
from featureforge.spec.reference import evaluate_expression
from featureforge.streaming import materialize_spec as module
from featureforge.streaming.contracts.feature_record import stamp

SPECS = Path(__file__).resolve().parents[2] / "feature_repo" / "specs"
OBSERVATION = datetime(2026, 1, 2, 12, tzinfo=UTC)

PLAY = load_spec(SPECS / "user_play_count_1h.yaml")
SKIP = load_spec(SPECS / "user_skip_rate_24h.yaml")
CONTENT = load_spec(SPECS / "content_play_count_1h.yaml")

CASES = [
    pytest.param(
        PLAY,
        "user_000001",
        {"play_count": 3},
        "features.user-play-count-1h.v1",
        id="user_play_count_1h",
    ),
    pytest.param(
        SKIP,
        "user_000001",
        {"play_count": 2, "skip_count": 1},
        "features.user-skip-rate-24h.v1",
        id="user_skip_rate_24h",
    ),
    pytest.param(
        CONTENT,
        "content_000001",
        {"play_count": 4},
        "features.content-play-count-1h.v1",
        id="content_play_count_1h",
    ),
]


def make_arguments(**overrides):
    values = {
        "spec": Path("unused.yaml"),
        "bootstrap_servers": "127.0.0.1:9092",
        "redis_url": "redis://127.0.0.1:6379/0",
        "topic": "features.replay.test.v1",
        "group_id": "materializer-unit-test",
        "key_prefix": "featureforge-stream:test:spec",
        "commit_every": 1000,
        "commit_interval_seconds": 5.0,
        "max_consecutive_rejected": 100,
        "bounded": True,
    }
    values.update(overrides)
    return argparse.Namespace(**values)


def payload(spec, entity, counts, *, minutes=0):
    observation = OBSERVATION + timedelta(minutes=minutes)
    data = {
        "feature_schema_version": "v1",
        "feature_name": spec.name,
        spec.keys[0]: entity,
        "observation_time": stamp(observation),
        "window_start_exclusive": stamp(observation - spec.window.size),
        **counts,
    }
    for name, expression in spec.derived.items():
        data[name] = evaluate_expression(expression, counts)
    return json.dumps(data, sort_keys=True, separators=(",", ":")).encode()


class FakeMessage:
    def __init__(self, offset, payload):
        self._offset = offset
        self._payload = payload

    def offset(self):
        return self._offset

    def partition(self):
        return 0

    def value(self):
        return self._payload

    def error(self):
        return None


def play_message(offset):
    return FakeMessage(offset, payload(PLAY, "user_000001", {"play_count": 3}))


class FakeConsumer:
    def __init__(self, *, low, high, committed, messages, actions):
        self.low = low
        self.high = high
        self.committed_offset = committed
        self.messages = iter(messages)
        self.actions = actions
        self.assignments = []
        self.commits = []
        self.closed = False

    def list_topics(self, topic, timeout):
        partition_metadata = Mock()
        topic_metadata = Mock(
            error=None,
            partitions={0: partition_metadata},
        )
        return Mock(topics={topic: topic_metadata})

    def get_watermark_offsets(self, partition, timeout, cached):
        return self.low, self.high

    def committed(self, partitions, timeout):
        return [Mock(offset=self.committed_offset, error=None)]

    def assign(self, partitions):
        self.assignments.extend(partitions)

    def poll(self, timeout):
        try:
            return next(self.messages)
        except StopIteration as error:
            raise AssertionError("Materializer polled beyond the supplied test messages") from error

    def commit(self, *, offsets, asynchronous):
        assert asynchronous is False
        next_offset = offsets[0].offset
        self.commits.append(next_offset)
        self.actions.append(("commit", next_offset))
        return []

    def close(self):
        self.closed = True


class FakeStore:
    def __init__(self, actions, outcomes):
        self.actions = actions
        self.outcomes = iter(outcomes)
        self.records = []

    def write(self, record):
        self.actions.append(("write", record.entity_value))
        self.records.append(record)

        try:
            outcome = next(self.outcomes)
        except StopIteration as error:
            raise AssertionError("Unexpected additional Redis write") from error

        if isinstance(outcome, Exception):
            raise outcome

        return outcome


@pytest.fixture
def harness(monkeypatch):
    def build(
        *,
        low=0,
        high=1,
        committed=-1001,
        messages=None,
        outcomes=None,
    ):
        actions = []
        consumer = FakeConsumer(
            low=low,
            high=high,
            committed=committed,
            messages=[play_message(0)] if messages is None else messages,
            actions=actions,
        )
        store = FakeStore(
            actions,
            ["written"] if outcomes is None else outcomes,
        )

        redis_client = Mock()
        redis_client.ping.return_value = True
        redis_context = Mock()
        redis_context.__enter__ = Mock(return_value=redis_client)
        redis_context.__exit__ = Mock(return_value=False)

        redis_factory = Mock(return_value=redis_context)
        consumer_factory = Mock(return_value=consumer)
        store_factory = Mock(return_value=store)

        monkeypatch.setattr(module.Redis, "from_url", redis_factory)
        monkeypatch.setattr(module, "Consumer", consumer_factory)
        monkeypatch.setattr(module, "create_online_store", store_factory)

        return argparse.Namespace(
            actions=actions,
            consumer=consumer,
            store=store,
            redis_client=redis_client,
            redis_factory=redis_factory,
            consumer_factory=consumer_factory,
            store_factory=store_factory,
        )

    return build


@pytest.mark.parametrize(("spec", "entity", "counts", "topic"), CASES)
def test_writes_before_committing_and_uses_ipv4(harness, spec, entity, counts, topic):
    state = harness(messages=[FakeMessage(0, payload(spec, entity, counts))])

    results = module.materialize(make_arguments(commit_every=1, topic=None), spec)

    assert dict(results) == {"written": 1}
    assert state.actions == [
        ("write", entity),
        ("commit", 1),
    ]
    assert state.consumer.closed is True
    assert state.consumer.assignments[0].topic == topic

    configuration = state.consumer_factory.call_args.args[0]
    assert configuration["broker.address.family"] == "v4"
    assert configuration["enable.auto.commit"] is False
    assert configuration["client.id"].endswith(spec.name)


@pytest.mark.parametrize(("spec", "entity", "counts", "topic"), CASES)
def test_default_topic_matches_the_hand_written_defaults(spec, entity, counts, topic):
    assert module.default_topic(spec) == topic


def test_explicit_topic_overrides_the_default(harness):
    state = harness()

    module.materialize(make_arguments(topic="custom.topic.v1"), PLAY)

    assert state.consumer.assignments[0].topic == "custom.topic.v1"


def test_store_receives_client_spec_and_prefix(harness):
    state = harness()

    module.materialize(make_arguments(key_prefix="custom"), PLAY)

    state.store_factory.assert_called_once_with(
        PLAY,
        redis_client=state.redis_client,
        key_prefix="custom",
    )


def test_failed_write_does_not_commit_failed_record(harness):
    state = harness(
        high=2,
        messages=[play_message(0), play_message(1)],
        outcomes=["written", RuntimeError("Redis write failed")],
    )

    with pytest.raises(RuntimeError, match="Redis write failed"):
        module.materialize(make_arguments(commit_every=1), PLAY)

    assert state.consumer.commits == [1]
    assert state.consumer.closed is True


def test_bounded_run_stops_at_snapshot_end(harness):
    state = harness(
        low=10,
        high=12,
        messages=[play_message(10), play_message(11), play_message(12)],
        outcomes=["written", "written", "written"],
    )

    results = module.materialize(make_arguments(), PLAY)

    assert dict(results) == {"written": 2}
    assert len(state.store.records) == 2
    assert state.consumer.assignments[0].offset == 10
    assert state.consumer.commits == [12]
    assert state.consumer.closed is True


def test_starts_at_low_watermark_without_committed_offset(harness):
    state = harness(
        low=20,
        high=21,
        committed=-1001,
        messages=[play_message(20)],
    )

    module.materialize(make_arguments(), PLAY)

    assert state.consumer.assignments[0].offset == 20
    assert state.consumer.commits == [21]


def test_resumes_from_the_committed_offset(harness):
    state = harness(
        low=10,
        high=13,
        committed=11,
        messages=[play_message(11), play_message(12)],
        outcomes=["written", "written"],
    )

    results = module.materialize(make_arguments(), PLAY)

    assert dict(results) == {"written": 2}
    assert state.consumer.assignments[0].offset == 11
    assert state.consumer.commits == [13]


def test_counts_all_store_outcomes_and_commits_final_partial_batch(harness):
    state = harness(
        high=3,
        messages=[play_message(0), play_message(1), play_message(2)],
        outcomes=["written", "unchanged", "stale"],
    )

    results = module.materialize(make_arguments(commit_every=2), PLAY)

    assert dict(results) == {
        "written": 1,
        "unchanged": 1,
        "stale": 1,
    }
    assert state.consumer.commits == [2, 3]


def test_nothing_pending_returns_without_polling(harness):
    state = harness(low=0, high=3, committed=3, messages=[], outcomes=[])

    results = module.materialize(make_arguments(), PLAY)

    assert results == Counter()
    assert state.consumer.assignments == []
    assert state.consumer.commits == []
    assert state.consumer.closed is True


def test_empty_range_is_refused(harness):
    state = harness(low=5, high=5, messages=[], outcomes=[])

    with pytest.raises(RuntimeError, match="empty Kafka range"):
        module.materialize(make_arguments(), PLAY)

    assert state.consumer.assignments == []
    assert state.consumer.commits == []
    assert state.store.records == []
    assert state.consumer.closed is True


@pytest.mark.parametrize(
    ("poison", "reason"),
    [
        (None, "rejected_tombstone"),
        (b'{"unexpected": 1}', "rejected_feature_contract_violation"),
        (b"not-json", "rejected_invalid_json"),
        (b"\xff\xfe\xfd", "rejected_invalid_encoding"),
    ],
)
def test_a_poison_record_is_counted_skipped_and_committed(harness, poison, reason):
    state = harness(high=2, messages=[FakeMessage(0, poison), play_message(1)])

    results = module.materialize(make_arguments(), PLAY)

    assert results == Counter({reason: 1, "written": 1})
    assert len(state.store.records) == 1
    assert state.consumer.commits == [2]


def test_too_many_rejected_records_in_a_row_stop_the_run(harness):
    state = harness(
        high=3,
        messages=[FakeMessage(offset, b"not-json") for offset in range(3)],
        outcomes=[],
    )

    with pytest.raises(RuntimeError, match="2 records in a row were rejected"):
        module.materialize(make_arguments(max_consecutive_rejected=1), PLAY)

    # The record that breaks the limit stays uncommitted.
    assert state.consumer.commits == [1]


def test_an_unbounded_run_waits_for_the_first_record_of_an_empty_topic(harness, monkeypatch):
    state = harness(low=0, high=0, messages=[play_message(0)])
    stop = threading.Event()
    watermarks = iter([(0, 0), (0, 0), (0, 1)])
    state.consumer.get_watermark_offsets = lambda *_args, **_options: next(watermarks)
    monkeypatch.setattr(stop, "wait", lambda _seconds: None)
    write = state.store.write

    def write_and_stop(record):
        stop.set()
        return write(record)

    state.store.write = write_and_stop

    results = module.materialize(make_arguments(bounded=False), PLAY, stop)

    assert results == Counter({"written": 1})
    assert state.consumer.commits == [1]


class Idle:
    """One record, then an idle topic. The commits are read while the run still polls."""

    def __init__(self, state, stop, clock):
        self.state = state
        self.stop = stop
        self.clock = clock
        self.polls = 0
        self.commits_while_running: list[int] = []

    def poll(self, timeout):
        self.polls += 1
        if self.polls == 1:
            return play_message(0)
        self.clock[0] += 3.0
        self.commits_while_running = list(self.state.consumer.commits)
        if self.polls == 5:
            self.stop.set()
        return None


@pytest.mark.parametrize(("interval", "committed_while_idle"), [(5.0, [1]), (600.0, [])])
def test_pending_work_is_settled_on_the_interval_and_on_the_stop_signal(
    harness, monkeypatch, interval, committed_while_idle
):
    state = harness()
    stop = threading.Event()
    clock = [0.0]
    monkeypatch.setattr(module.time, "monotonic", lambda: clock[0])
    idle = Idle(state, stop, clock)
    state.consumer.poll = idle.poll

    module.materialize(make_arguments(bounded=False, commit_interval_seconds=interval), PLAY, stop)

    assert idle.commits_while_running == committed_while_idle
    assert state.consumer.commits == [1]


def test_main_turns_sigterm_into_a_stop(monkeypatch):
    handlers = {}
    monkeypatch.setattr(
        module.signal, "signal", lambda number, handler: handlers.update({number: handler})
    )
    seen = []

    def fake_materialize(_arguments, _spec, stop):
        handlers[module.signal.SIGTERM](module.signal.SIGTERM, None)
        seen.append(stop.is_set())
        return Counter()

    monkeypatch.setattr(module, "materialize", fake_materialize)

    module.main(["--spec", str(SPECS / "user_play_count_1h.yaml"), "--group-id", "g"])

    assert seen == [True]


def test_multi_partition_topic_is_refused(harness):
    state = harness(messages=[], outcomes=[])
    state.consumer.list_topics = lambda topic, timeout: Mock(
        topics={topic: Mock(error=None, partitions={0: Mock(), 1: Mock()})}
    )

    with pytest.raises(RuntimeError, match="single-partition"):
        module.materialize(make_arguments(), PLAY)

    assert state.consumer.closed is True


def test_commit_every_must_be_positive_and_fails_before_connections(harness):
    state = harness()

    with pytest.raises(ValueError, match="positive"):
        module.materialize(make_arguments(commit_every=0), PLAY)

    state.redis_factory.assert_not_called()
    state.consumer_factory.assert_not_called()


def test_commit_offset_uses_next_offset_and_synchronous_commit():
    consumer = Mock()
    consumer.commit.return_value = []
    partition = module.TopicPartition("features.test.v1", 0)

    module.commit_offset(consumer, partition, 42)

    arguments = consumer.commit.call_args.kwargs
    assert arguments["asynchronous"] is False
    assert len(arguments["offsets"]) == 1
    assert arguments["offsets"][0].topic == "features.test.v1"
    assert arguments["offsets"][0].partition == 0
    assert arguments["offsets"][0].offset == 42


def test_parse_arguments_defaults():
    arguments = module.parse_arguments(["--spec", "a.yaml", "--group-id", "g"])

    assert arguments.spec == Path("a.yaml")
    assert arguments.group_id == "g"
    assert arguments.topic is None
    assert arguments.key_prefix is None
    assert arguments.commit_every == 1000
    assert arguments.bounded is False
    assert arguments.bootstrap_servers == "127.0.0.1:9092"


def test_parse_arguments_requires_spec_and_group():
    with pytest.raises(SystemExit):
        module.parse_arguments(["--group-id", "g"])
    with pytest.raises(SystemExit):
        module.parse_arguments(["--spec", "a.yaml"])
