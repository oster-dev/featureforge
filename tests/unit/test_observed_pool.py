import asyncio
import inspect
import os

import pytest

from featureforge.observed_pool import ObservedPool
from featureforge.service_metrics import ServiceMetrics


class FakeConnection:
    def __init__(self, **kwargs: object) -> None:
        self.connected = False
        self.fail = bool(kwargs.get("fail", False))
        self.pid = os.getpid()

    @property
    def is_connected(self) -> bool:
        return self.connected

    async def connect(self) -> None:
        if self.connected:
            return
        await asyncio.sleep(0.001)
        if self.fail:
            raise TimeoutError("Timeout connecting to server")
        self.connected = True

    async def can_read_destructive(self) -> bool:
        return False

    async def disconnect(self) -> None:
        self.connected = False

    async def re_auth(self) -> None:
        return None

    def should_reconnect(self) -> bool:
        return False


class Recorder:
    def __init__(self) -> None:
        self.acquired_s: list[float] = []
        self.connected_s: list[tuple[float, bool]] = []
        self.held_s: list[float] = []

    def acquired(self, seconds: float) -> None:
        self.acquired_s.append(seconds)

    def connected(self, seconds: float, ok: bool) -> None:
        self.connected_s.append((seconds, ok))

    def held(self, seconds: float) -> None:
        self.held_s.append(seconds)


def _needs_command_name():
    method = super(ObservedPool, ObservedPool).get_connection
    parameter = inspect.signature(method).parameters.get("command_name")
    return parameter is not None and parameter.default is inspect.Parameter.empty


NEEDS_COMMAND_NAME = _needs_command_name()


async def acquire(pool):
    """redis-py before 5.3 requires the command name, from 5.3 on the argument is deprecated."""
    if NEEDS_COMMAND_NAME:
        return await pool.get_connection("GET")
    return await pool.get_connection()


def make_pool(size: int = 2, **kwargs: object) -> tuple[ObservedPool, Recorder]:
    pool = ObservedPool(
        max_connections=size, timeout=None, connection_class=FakeConnection, **kwargs
    )
    recorder = Recorder()
    pool.observer = recorder
    return pool, recorder


def test_a_new_connection_is_timed_once_and_a_reused_one_is_not():
    async def scenario() -> Recorder:
        pool, recorder = make_pool()
        for _ in range(2):
            connection = await acquire(pool)
            await pool.release(connection)
        return recorder

    recorder = asyncio.run(scenario())
    assert len(recorder.acquired_s) == 2
    assert len(recorder.held_s) == 2
    assert [ok for _, ok in recorder.connected_s] == [True]


def test_a_failed_connect_is_an_error_and_is_not_held():
    async def scenario() -> Recorder:
        pool, recorder = make_pool(size=1, fail=True)
        with pytest.raises(TimeoutError):
            await acquire(pool)
        return recorder

    try:
        recorder = asyncio.run(asyncio.wait_for(scenario(), timeout=5))
    except TimeoutError:
        pytest.skip("this redis-py deadlocks when a connect fails (redis-py issue 3056)")
    assert [ok for _, ok in recorder.connected_s] == [False]
    assert recorder.acquired_s == []
    assert recorder.held_s == []


def test_a_caller_that_waits_for_a_connection_has_a_longer_acquire_time():
    async def scenario() -> Recorder:
        pool, recorder = make_pool(size=1)
        first = await acquire(pool)
        waiter = asyncio.create_task(acquire(pool))
        await asyncio.sleep(0.03)
        await pool.release(first)
        second = await waiter
        await pool.release(second)
        return recorder

    recorder = asyncio.run(scenario())
    assert recorder.acquired_s[0] < recorder.acquired_s[1]
    assert recorder.acquired_s[1] >= 0.025


def test_the_pool_observer_feeds_the_metrics_of_its_pool():
    metrics = ServiceMetrics()
    observer = metrics.pool_observer("embeddings")
    observer.acquired(0.003)
    observer.connected(0.06, False)
    observer.connected(0.002, True)
    observer.held(0.002)
    sample = metrics.registry.get_sample_value
    pool = {"pool": "embeddings"}
    assert sample("featureforge_redis_pool_acquire_seconds_count", pool) == 1.0
    assert sample("featureforge_redis_pool_hold_seconds_count", pool) == 1.0
    labels = {**pool, "outcome": "error"}
    assert sample("featureforge_redis_pool_connect_seconds_count", labels) == 1.0
    labels = {**pool, "outcome": "ok"}
    assert sample("featureforge_redis_pool_connect_seconds_count", labels) == 1.0


def test_the_hold_time_is_the_time_between_acquire_and_release():
    async def scenario() -> Recorder:
        pool, recorder = make_pool()
        connection = await acquire(pool)
        await asyncio.sleep(0.03)
        await pool.release(connection)
        return recorder

    recorder = asyncio.run(scenario())
    assert recorder.held_s[0] >= 0.02


def test_a_reconnect_during_a_request_is_not_counted_again():
    async def scenario() -> Recorder:
        pool, recorder = make_pool()
        connection = await acquire(pool)
        await connection.disconnect()
        await connection.connect()
        await pool.release(connection)
        return recorder

    recorder = asyncio.run(scenario())
    assert [ok for _, ok in recorder.connected_s] == [True]


def test_a_connection_that_was_closed_between_two_requests_is_timed_again():
    async def scenario() -> Recorder:
        pool, recorder = make_pool()
        connection = await acquire(pool)
        await pool.release(connection)
        await connection.disconnect()
        connection = await acquire(pool)
        await pool.release(connection)
        return recorder

    recorder = asyncio.run(scenario())
    assert [ok for _, ok in recorder.connected_s] == [True, True]


def test_a_pool_without_an_observer_still_serves_connections():
    async def scenario() -> None:
        pool, _ = make_pool()
        pool.observer = None
        connection = await acquire(pool)
        await pool.release(connection)

    asyncio.run(scenario())


def test_a_released_connection_leaves_nothing_behind_in_the_pool():
    async def scenario() -> ObservedPool:
        pool, _ = make_pool()
        connection = await acquire(pool)
        await pool.release(connection)
        return pool

    pool = asyncio.run(scenario())
    assert vars(pool)["_acquired_at"] == {}
