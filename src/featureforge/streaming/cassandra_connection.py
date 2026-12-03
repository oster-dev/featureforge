"""Open a Cassandra session with an explicit load-balancing policy (ADR-013)."""

import contextlib
from collections.abc import Callable, Iterator
from typing import Any

RECONNECT_BASE_DELAY = 1.0
RECONNECT_MAX_DELAY = 5.0


def reconnection_policy() -> Any:
    """Retry a lost node every 1 s to 5 s and never give up.

    The default of the driver doubles the delay up to 600 s and stops after 64 attempts. The drill
    `docs/drills/cassandra-outage-under-load.md` showed the service back only 221 s to 257 s after an
    outage of 280 s, which fits that default.
    """
    from cassandra.policies import ExponentialReconnectionPolicy

    return ExponentialReconnectionPolicy(
        RECONNECT_BASE_DELAY, RECONNECT_MAX_DELAY, max_attempts=None
    )


@contextlib.contextmanager
def open_session(
    host: str,
    port: int = 9042,
    *,
    local_dc: str = "datacenter1",
    connect_timeout: float = 10.0,
    row_factory: Callable[[list[str], list[Any]], Any] | None = None,
) -> Iterator[Any]:
    """Yield a session and shut the cluster down afterwards. The caller owns nothing else.

    Rows are named tuples unless `row_factory` says otherwise. The serving service passes
    `tuple_factory`, because the default factory builds a named tuple class for every result.

    A lost node is retried every 1 s to 5 s and never given up, see `reconnection_policy`.
    """
    from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
    from cassandra.policies import DCAwareRoundRobinPolicy

    options: dict[str, Any] = {}
    if row_factory is not None:
        options["row_factory"] = row_factory
    profile = ExecutionProfile(
        load_balancing_policy=DCAwareRoundRobinPolicy(local_dc=local_dc), **options
    )
    cluster = Cluster(
        [host],
        port=port,
        connect_timeout=connect_timeout,
        reconnection_policy=reconnection_policy(),
        execution_profiles={EXEC_PROFILE_DEFAULT: profile},
    )
    try:
        yield cluster.connect()
    finally:
        cluster.shutdown()
