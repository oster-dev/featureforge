"""Contract tests that every online store backend must pass (ADR-013).

Each test runs once per entry in BACKENDS. A new backend adds one entry and one branch
in the make_store fixture.
"""

import json
import os
import threading
import time
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from featureforge.spec.loader import load_spec
from featureforge.spec.model import FeatureSpec
from featureforge.spec.reference import evaluate_expression
from featureforge.streaming.contracts.count_vector import UpdateConflictError
from featureforge.streaming.contracts.feature_record import parse_feature_record, stamp
from featureforge.streaming.store_protocol import OnlineStore, create_online_store

pytestmark = pytest.mark.integration

BACKENDS = os.environ.get("FEATUREFORGE_STORE_BACKENDS", "redis").split(",")

SPECS = Path(__file__).resolve().parents[2] / "feature_repo" / "specs"
OBSERVATION = datetime(2026, 1, 2, 12, tzinfo=UTC)

PLAY = load_spec(SPECS / "user_play_count_1h.yaml")
SKIP = load_spec(SPECS / "user_skip_rate_24h.yaml")
CONTENT = load_spec(SPECS / "content_play_count_1h.yaml")


def record(spec, entity, counts, *, minutes=0):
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
    return parse_feature_record(json.dumps(data), spec)


def with_ttl(spec: FeatureSpec, seconds: int) -> FeatureSpec:
    online = spec.online.model_copy(update={"ttl": timedelta(seconds=seconds)})
    return spec.model_copy(update={"online": online})


@pytest.fixture
def redis_client() -> Iterator[Any]:
    from redis import Redis

    url = os.environ.get("FEATUREFORGE_REDIS_URL", "redis://127.0.0.1:6379/0")
    with Redis.from_url(
        url,
        decode_responses=True,
        socket_connect_timeout=3,
        socket_timeout=3,
    ) as client:
        assert client.ping() is True
        yield client


def with_backend(spec: FeatureSpec, backend: str) -> FeatureSpec:
    online = spec.online.model_copy(update={"store": backend})
    return spec.model_copy(update={"online": online})


@pytest.fixture(scope="module")
def cassandra_keyspace() -> Iterator[tuple[Any, str]]:
    from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
    from cassandra.policies import DCAwareRoundRobinPolicy

    from featureforge.streaming.cassandra_schema import ensure_schema

    host = os.environ.get("FEATUREFORGE_CASSANDRA_HOST", "127.0.0.1")
    profile = ExecutionProfile(
        load_balancing_policy=DCAwareRoundRobinPolicy(local_dc="datacenter1")
    )
    cluster = Cluster(
        [host],
        port=9042,
        connect_timeout=10,
        execution_profiles={EXEC_PROFILE_DEFAULT: profile},
    )
    session = cluster.connect()
    keyspace = f"ff_contract_{uuid4().hex[:12]}"
    try:
        ensure_schema(session, keyspace)
        yield session, keyspace
    finally:
        session.execute(f"DROP KEYSPACE IF EXISTS {keyspace}")
        cluster.shutdown()


@pytest.fixture(params=BACKENDS)
def make_store(request: pytest.FixtureRequest) -> Iterator[Callable[[FeatureSpec], OnlineStore]]:
    backend = request.param
    redis_client = request.getfixturevalue("redis_client") if backend == "redis" else None
    prefixes: list[str] = []

    def factory(spec: FeatureSpec) -> OnlineStore:
        spec = with_backend(spec, backend)
        prefix = f"featureforge-stream:contract:{uuid4().hex}"
        if backend == "redis":
            prefixes.append(prefix)
            return create_online_store(spec, redis_client=redis_client, key_prefix=prefix)
        if backend == "cassandra":
            session, keyspace = request.getfixturevalue("cassandra_keyspace")
            return create_online_store(
                spec, cassandra_session=session, keyspace=keyspace, key_prefix=prefix
            )
        raise AssertionError(f"no store for backend {backend}")

    yield factory

    if redis_client is not None:
        for prefix in prefixes:
            keys = list(redis_client.scan_iter(match=f"{prefix}:*"))
            if keys:
                redis_client.delete(*keys)


@pytest.mark.parametrize(
    ("spec", "entity", "counts"),
    [
        (PLAY, "user_000001", {"play_count": 3}),
        (SKIP, "user_000001", {"play_count": 2, "skip_count": 1}),
        (CONTENT, "content_000001", {"play_count": 4}),
    ],
)
def test_round_trip(make_store, spec, entity, counts):
    store = make_store(spec)
    incoming = record(spec, entity, counts)

    assert store.read(entity) is None
    assert store.write(incoming) == "written"
    assert store.read(entity) == incoming


def test_newer_window_replaces_the_value_with_zero(make_store):
    store = make_store(PLAY)
    newer = record(PLAY, "user_000001", {"play_count": 0}, minutes=1)

    assert store.write(record(PLAY, "user_000001", {"play_count": 3})) == "written"
    assert store.write(newer) == "written"
    assert store.read("user_000001") == newer


@pytest.mark.parametrize(
    ("incoming_count", "outcome", "stored_count"),
    [(2, "stale", 3), (3, "unchanged", 3), (4, "written", 4)],
)
def test_same_window_corrections_follow_the_policy(
    make_store, incoming_count, outcome, stored_count
):
    store = make_store(PLAY)
    assert store.write(record(PLAY, "user_000001", {"play_count": 3})) == "written"

    result = store.write(record(PLAY, "user_000001", {"play_count": incoming_count}))

    assert result == outcome
    assert store.read("user_000001").counts["play_count"] == stored_count


def test_incomparable_skip_rate_counts_raise_and_keep_the_value(make_store):
    store = make_store(SKIP)
    stored = record(SKIP, "user_000001", {"play_count": 1, "skip_count": 1})
    assert store.write(stored) == "written"

    with pytest.raises(UpdateConflictError, match="Incomparable"):
        store.write(record(SKIP, "user_000001", {"play_count": 2, "skip_count": 0}))
    assert store.read("user_000001") == stored


def test_a_record_for_another_feature_raises_and_leaves_the_store_empty(make_store):
    store = make_store(SKIP)

    with pytest.raises(ValueError):
        store.write(record(PLAY, "user_000001", {"play_count": 1}))
    assert store.read("user_000001") is None


def test_replaying_the_same_records_changes_nothing(make_store):
    store = make_store(PLAY)
    sequence = [
        record(PLAY, "user_000001", {"play_count": 1}),
        record(PLAY, "user_000001", {"play_count": 3}),
        record(PLAY, "user_000001", {"play_count": 2}),
    ]

    assert [store.write(item) for item in sequence] == ["written", "written", "stale"]
    after_first_run = store.read("user_000001")

    assert [store.write(item) for item in sequence] == ["stale", "unchanged", "stale"]
    assert store.read("user_000001") == after_first_run


def test_concurrent_writers_never_lose_the_highest_count(make_store):
    store = make_store(PLAY)
    counts = list(range(1, 9))
    outcomes: list[str] = []
    errors: list[BaseException] = []
    lock = threading.Lock()
    barrier = threading.Barrier(len(counts))

    def write(count: int) -> None:
        try:
            barrier.wait(timeout=5)
            outcome = store.write(record(PLAY, "user_000001", {"play_count": count}))
            with lock:
                outcomes.append(outcome)
        except BaseException as error:  # noqa: BLE001
            with lock:
                errors.append(error)

    threads = [threading.Thread(target=write, args=(count,)) for count in counts]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)

    assert not errors
    assert len(outcomes) == len(counts)
    assert set(outcomes) <= {"written", "stale"}
    assert "written" in outcomes
    assert store.read("user_000001").counts["play_count"] == max(counts)


def wait_until_expired(store, entity, limit_seconds):
    """Poll until the value has expired. Cassandra counts a TTL in whole seconds."""
    deadline = time.monotonic() + limit_seconds
    while time.monotonic() < deadline:
        if store.read(entity) is None:
            return True
        time.sleep(0.2)
    return False


def test_an_expired_value_reads_as_none(make_store):
    store = make_store(with_ttl(PLAY, 3))

    assert store.write(record(PLAY, "user_000001", {"play_count": 3})) == "written"
    assert store.read("user_000001") is not None
    assert wait_until_expired(store, "user_000001", 3 + 2)


def test_unchanged_and_stale_deliveries_do_not_extend_the_expiry(make_store):
    ttl = 6
    store = make_store(with_ttl(PLAY, ttl))
    first = record(PLAY, "user_000001", {"play_count": 3})

    assert store.write(first) == "written"
    started = time.monotonic()
    time.sleep(2)
    assert store.write(first) == "unchanged"
    assert store.write(record(PLAY, "user_000001", {"play_count": 2})) == "stale"
    assert wait_until_expired(store, "user_000001", ttl + 2)
    # Without an extension the value is gone by started + ttl. A write at started + 2 that
    # extended the expiry would keep it until after started + ttl + 1.
    assert time.monotonic() - started < ttl + 1


def test_a_written_update_restarts_the_expiry(make_store):
    ttl = 6
    store = make_store(with_ttl(PLAY, ttl))

    assert store.write(record(PLAY, "user_000001", {"play_count": 1})) == "written"
    time.sleep(3)
    assert store.write(record(PLAY, "user_000001", {"play_count": 2})) == "written"
    time.sleep(3.2)
    # The first write alone has expired by now (3 + 3.2 > 6). The restart keeps the value.
    assert store.read("user_000001") is not None


SUM_AVG = load_spec(
    Path(__file__).resolve().parents[2] / "fixtures" / "specs" / "user_play_seconds_derived_1h.yaml"
)
SUM_ENTITY = "user000001"


def sum_record(play_count, play_seconds_sum):
    counts = {"play_count": play_count, "play_seconds_sum": play_seconds_sum}
    return record(SUM_AVG, SUM_ENTITY, counts)


@pytest.mark.parametrize("counts", [(3, 270), (0, 0)])
def test_sum_round_trip_keeps_a_missing_average(make_store, counts):
    store = make_store(SUM_AVG)
    incoming = sum_record(*counts)

    assert store.read(SUM_ENTITY) is None
    assert store.write(incoming) == "written"
    assert store.read(SUM_ENTITY) == incoming


@pytest.mark.parametrize(
    ("incoming", "outcome", "stored_after"),
    [
        ((3, 270), "unchanged", (3, 270)),
        ((2, 200), "stale", (3, 270)),
        ((4, 350), "written", (4, 350)),
    ],
)
def test_sum_same_window_corrections_follow_the_policy(make_store, incoming, outcome, stored_after):
    store = make_store(SUM_AVG)
    assert store.write(sum_record(3, 270)) == "written"

    assert store.write(sum_record(*incoming)) == outcome
    assert store.read(SUM_ENTITY) == sum_record(*stored_after)


def test_sum_rising_count_with_a_falling_sum_raises_and_keeps_the_value(make_store):
    store = make_store(SUM_AVG)
    stored = sum_record(3, 270)
    assert store.write(stored) == "written"

    with pytest.raises(UpdateConflictError, match="Incomparable"):
        store.write(sum_record(4, 250))
    assert store.read(SUM_ENTITY) == stored


EXTREMES = load_spec(
    Path(__file__).resolve().parents[2]
    / "fixtures"
    / "specs"
    / "user_play_seconds_extremes_1h.yaml"
)


def extremes_record(play_count, smallest, largest):
    counts = {
        "play_count": play_count,
        "min_play_seconds": smallest,
        "max_play_seconds": largest,
    }
    return record(EXTREMES, SUM_ENTITY, counts)


@pytest.mark.parametrize("values", [(3, 60, 120), (0, None, None)])
def test_extremes_round_trip_keeps_missing_extremes(make_store, values):
    store = make_store(EXTREMES)
    incoming = extremes_record(*values)

    assert store.read(SUM_ENTITY) is None
    assert store.write(incoming) == "written"
    assert store.read(SUM_ENTITY) == incoming


@pytest.mark.parametrize(
    ("incoming", "outcome", "stored_after"),
    [
        ((3, 60, 120), "unchanged", (3, 60, 120)),
        ((2, 100, 120), "stale", (3, 60, 120)),
        ((4, 50, 150), "written", (4, 50, 150)),
    ],
)
def test_extremes_same_window_corrections_follow_the_policy(
    make_store, incoming, outcome, stored_after
):
    store = make_store(EXTREMES)
    assert store.write(extremes_record(3, 60, 120)) == "written"

    assert store.write(extremes_record(*incoming)) == outcome
    assert store.read(SUM_ENTITY) == extremes_record(*stored_after)


def test_extremes_a_rising_minimum_with_a_rising_count_raises_and_keeps_the_value(make_store):
    store = make_store(EXTREMES)
    stored = extremes_record(2, 50, 100)
    assert store.write(stored) == "written"

    with pytest.raises(UpdateConflictError, match="Incomparable"):
        store.write(extremes_record(3, 60, 100))
    assert store.read(SUM_ENTITY) == stored


FIXTURE_SPECS = Path(__file__).resolve().parents[2] / "fixtures" / "specs"
LAST2 = load_spec(FIXTURE_SPECS / "user_play_seconds_last2_1h.yaml")


def replaced(seen, recent, plays=None, *, entity="user000001", minutes=0):
    counts = {
        "play_count": len(recent) if plays is None else plays,
        "last_play_seconds": recent,
        "events_seen": seen,
    }
    return record(LAST2, entity, counts, minutes=minutes)


def test_window_replace_round_trip_keeps_the_list_and_the_events_seen(make_store):
    store = make_store(LAST2)
    incoming = replaced(seen=4, recent=[60, 90], plays=3)

    assert store.read("user000001") is None
    assert store.write(incoming) == "written"
    stored = store.read("user000001")
    assert stored == incoming
    assert stored.sequences["last_play_seconds"] == (60, 90)
    assert stored.events_seen == 4


def test_window_replace_writes_a_corrected_list_when_the_count_is_unchanged(make_store):
    store = make_store(LAST2)
    assert store.write(replaced(seen=3, recent=[10, 20], plays=2)) == "written"
    corrected = replaced(seen=4, recent=[20, 30], plays=2)

    assert store.write(corrected) == "written"
    assert store.read("user000001") == corrected


def test_window_replace_ignores_a_record_with_fewer_events_seen(make_store):
    store = make_store(LAST2)
    newest = replaced(seen=4, recent=[20, 30], plays=2)
    assert store.write(newest) == "written"

    assert store.write(replaced(seen=3, recent=[10, 20], plays=2)) == "stale"
    assert store.read("user000001") == newest


def test_window_replace_replaying_a_record_changes_nothing(make_store):
    store = make_store(LAST2)
    incoming = replaced(seen=3, recent=[10, 20], plays=2)

    assert store.write(incoming) == "written"
    assert store.write(incoming) == "unchanged"
    assert store.read("user000001") == incoming


def test_window_replace_conflicts_when_the_same_events_seen_disagree(make_store):
    store = make_store(LAST2)
    stored = replaced(seen=3, recent=[10, 20], plays=2)
    assert store.write(stored) == "written"

    with pytest.raises(UpdateConflictError, match="events_seen=3"):
        store.write(replaced(seen=3, recent=[10, 30], plays=2))
    assert store.read("user000001") == stored


def test_window_replace_newer_window_replaces_the_value_with_fewer_events_seen(make_store):
    store = make_store(LAST2)
    assert store.write(replaced(seen=5, recent=[1, 2], plays=3)) == "written"
    newer = replaced(seen=1, recent=[], plays=0, minutes=1)

    assert store.write(newer) == "written"
    assert store.read("user000001") == newer


def test_window_replace_concurrent_writers_keep_the_most_events_seen(make_store):
    store = make_store(LAST2)
    seen_counts = list(range(1, 9))
    errors: list[BaseException] = []
    lock = threading.Lock()
    barrier = threading.Barrier(len(seen_counts))

    def write(seen: int) -> None:
        try:
            barrier.wait(timeout=5)
            store.write(replaced(seen=seen, recent=[seen], plays=seen))
        except BaseException as error:  # noqa: BLE001
            with lock:
                errors.append(error)

    threads = [threading.Thread(target=write, args=(seen,)) for seen in seen_counts]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)

    assert not errors, errors
    stored = store.read("user000001")
    assert stored.events_seen == 8
    assert stored.sequences["last_play_seconds"] == (8,)
