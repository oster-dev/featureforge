"""A Redis connection pool that reports how it spends its time (ADR-016).

A request that reads Redis waits for a free connection, opens one if the connection it gets is not
connected, and holds it while it sends the command and reads the answer. The wait has no limit. The
socket timeout covers the opening and the reading.

The opening is timed in the connect() of the connection and not in the pool. The pool of redis-py 5
opens a connection in ensure_connection(), the pool of redis-py 4 does not call it.
"""

from __future__ import annotations

import time
from typing import Any, Protocol

from redis.asyncio import BlockingConnectionPool


class PoolObserver(Protocol):
    def acquired(self, seconds: float) -> None: ...

    def connected(self, seconds: float, ok: bool) -> None: ...

    def held(self, seconds: float) -> None: ...


def _observing(connection_class: Any) -> Any:
    class ObservedConnection(connection_class):  # type: ignore[misc]
        observed_pool: ObservedPool | None = None
        checked = False

        async def connect(self) -> None:
            pool = self.observed_pool
            observer = None if pool is None else pool.observer
            first = not self.checked
            was_connected = self.is_connected
            started = time.perf_counter()
            try:
                await super().connect()
            except Exception:
                if first and not was_connected and observer is not None:
                    observer.connected(time.perf_counter() - started, False)
                raise
            self.checked = True
            if first and not was_connected and observer is not None:
                observer.connected(time.perf_counter() - started, True)

    return ObservedConnection


class ObservedPool(BlockingConnectionPool):
    """Report the wait for a connection, the opening of one and the time it is held.

    Only the first connect() of an acquisition counts as an opening, and only if the connection
    was not connected. A connection that the pool reopens because its data was stale, or that is
    reconnected while a request uses it, is not counted again.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        # read from __dict__, mypy cannot type this attribute of redis-py 4
        self.connection_class = _observing(vars(self)["connection_class"])
        self.observer: PoolObserver | None = None
        self._acquired_at: dict[int, float] = {}

    def make_connection(self) -> Any:
        connection = super().make_connection()
        connection.observed_pool = self
        return connection

    async def get_connection(self, *args: Any, **kwargs: Any) -> Any:
        started = time.perf_counter()
        connection = await super().get_connection(*args, **kwargs)
        acquired = time.perf_counter()
        self._acquired_at[id(connection)] = acquired
        if self.observer is not None:
            self.observer.acquired(acquired - started)
        return connection

    async def release(self, connection: Any) -> None:
        acquired = self._acquired_at.pop(id(connection), None)
        if acquired is not None and self.observer is not None:
            self.observer.held(time.perf_counter() - acquired)
        connection.checked = False
        await super().release(connection)
