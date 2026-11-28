"""Ordering policy for window_replace features in the online store (ADR-017).

A window_replace record carries the events seen: the number of events in the window after
deduplication, counted whatever the filters say. Events are only added to a window, so
the number only grows, and it orders two records of the same window even when the values
(a list of the last k values, for instance) have no direction of their own.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime

from featureforge.streaming.contracts.count_vector import UpdateConflictError, WriteOutcome

Value = int | None | tuple[int, ...]


@dataclass(frozen=True)
class WindowState:
    """The values of one feature for one entity and window, with the events seen."""

    entity: str
    observation_time: datetime
    events_seen: int
    values: Mapping[str, Value]

    def __post_init__(self) -> None:
        if isinstance(self.events_seen, bool) or self.events_seen < 1:
            raise ValueError("events_seen must be an integer of at least 1")
        if not self.values:
            raise ValueError("values must not be empty")


def decide_window_replace_update(
    stored: WindowState | None,
    incoming: WindowState,
) -> WriteOutcome:
    """A newer window replaces an older one, and in the same window more events seen win.

    The same window with the same events seen and the same values is unchanged. The same
    events seen with other values cannot be ordered and raises: two runs saw the same
    number of events and still disagree. Fewer events seen is stale.
    """
    if stored is None:
        return "written"
    if incoming.entity != stored.entity:
        raise ValueError("cannot compare features for different entities")
    if incoming.values.keys() != stored.values.keys():
        raise ValueError(
            f"value components differ: stored {sorted(stored.values)}, "
            f"incoming {sorted(incoming.values)}"
        )

    if incoming.observation_time > stored.observation_time:
        return "written"
    if incoming.observation_time < stored.observation_time:
        return "stale"
    if incoming.events_seen > stored.events_seen:
        return "written"
    if incoming.events_seen < stored.events_seen:
        return "stale"
    if dict(incoming.values) == dict(stored.values):
        return "unchanged"

    raise UpdateConflictError(
        f"Different values for the same events seen: entity={incoming.entity}, "
        f"observation_time={incoming.observation_time.isoformat()}, "
        f"events_seen={incoming.events_seen}, "
        f"stored={dict(stored.values)}, incoming={dict(incoming.values)}"
    )
