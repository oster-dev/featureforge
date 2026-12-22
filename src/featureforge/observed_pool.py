"""A Redis connection pool that reports how it spends its time (ADR-016).

A request that reads Redis waits for a free connection, opens one if the connection it gets is not
connected, and holds it while it sends the command and reads the answer. The wait has no limit. The
socket timeout covers the opening and the reading.
"""

from __future__ import annotations

import time
from typing import Any, Protocol

from redis.asyncio import BlockingConnectionPool


class PoolObserver(Protocol):
    def acquired(self, seconds: float) -> None: ...

    def connected(self, seconds: float, ok: bool) -> None: ...

    def held(self, seconds: float) -> None: ...


class ObservedPool(BlockingConnectionPool):
    """Report the wait for a connection, the opening of one and the time it is held.

    A connection that the pool had to reopen because its data was stale is not counted as an
    opening, because that happens inside the check of an already connected connection.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.observer: PoolObserver | None = None
        self._acquired_at: dict[int, float] = {}

    async def get_connection(self, *args: Any, **kwargs: Any) -> Any:
        started = time.perf_counter()
        connection = await super().get_connection(*args, **kwargs)
        acquired = time.perf_counter()
        self._acquired_at[id(connection)] = acquired
        if self.observer is not None:
            self.observer.acquired(acquired - started)
        return connection

    async def ensure_connection(self, connection: Any) -> None:
        was_connected = connection.is_connected
        started = time.perf_counter()
        try:
            await super().ensure_connection(connection)
        except Exception:
            if not was_connected and self.observer is not None:
                self.observer.connected(time.perf_counter() - started, False)
            raise
        if not was_connected and self.observer is not None:
            self.observer.connected(time.perf_counter() - started, True)

    async def release(self, connection: Any) -> None:
        acquired = self._acquired_at.pop(id(connection), None)
        if acquired is not None and self.observer is not None:
            self.observer.held(time.perf_counter() - acquired)
        await super().release(connection)
