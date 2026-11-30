"""A deterministic simulator of interaction events with persistent user behavior (ADR-018)."""

import json
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Literal

import numpy as np

from featureforge.streaming.contracts.events import InteractionEventV1
from featureforge.synthetic_data import ACTIVITY_SEGMENT_PROBABILITIES, ACTIVITY_SEGMENTS

EventType = Literal["impression", "play", "skip", "complete"]
Source = Literal["web", "mobile", "tv"]

SESSIONS_PER_DAY = {"dormant": 0.05, "casual": 0.3, "engaged": 1.0, "power": 2.5}
SKIP_PROBABILITY = {"dormant": 0.6, "casual": 0.4, "engaged": 0.25, "power": 0.1}
COMPLETE_PROBABILITY = {"dormant": 0.1, "casual": 0.25, "engaged": 0.45, "power": 0.6}
SOURCES: tuple[Source, ...] = ("web", "mobile", "tv")


@dataclass(frozen=True)
class SimulationConfig:
    seed: int = 20261130
    num_users: int = 500
    num_content_items: int = 250
    days: int = 60
    num_observations: int = 1000
    start: datetime = datetime(2026, 1, 1, tzinfo=UTC)
    label_horizon_days: int = 7
    warmup_days: int = 1

    @property
    def end(self) -> datetime:
        return self.start + timedelta(days=self.days)


def _event(
    rng: np.random.Generator,
    moment: datetime,
    user_id: str,
    content_id: str,
    source: Source,
    event_type: EventType,
    play_seconds: int,
) -> InteractionEventV1:
    return InteractionEventV1(
        event_id=uuid.UUID(bytes=rng.bytes(16), version=4),
        event_time=moment,
        ingested_at=moment,
        user_id=user_id,
        content_id=content_id,
        event_type=event_type,
        play_seconds=play_seconds,
        source=source,
        schema_version="v1",
    )


def simulate_events(config: SimulationConfig) -> list[InteractionEventV1]:
    """Events of users with a persistent segment: how often they come, skip and complete."""
    rng = np.random.default_rng(config.seed)
    segments = rng.choice(
        ACTIVITY_SEGMENTS, size=config.num_users, p=ACTIVITY_SEGMENT_PROBABILITIES
    )
    events: list[InteractionEventV1] = []
    for user_index, segment_name in enumerate(segments):
        segment = str(segment_name)
        user_id = f"user{user_index + 1:06d}"
        source = SOURCES[int(rng.integers(0, len(SOURCES)))]
        for day in range(config.days):
            for _ in range(int(rng.poisson(SESSIONS_PER_DAY[segment]))):
                moment = config.start + timedelta(days=day, seconds=int(rng.integers(0, 86_400)))
                for _ in range(1 + int(rng.poisson(1.0))):
                    item = int(rng.integers(1, config.num_content_items + 1))
                    content_id = f"content{item:06d}"
                    events.append(_event(rng, moment, user_id, content_id, source, "impression", 0))
                    moment += timedelta(seconds=int(rng.integers(1, 30)))
                    events.append(_event(rng, moment, user_id, content_id, source, "play", 0))
                    moment += timedelta(seconds=int(rng.integers(5, 60)))
                    draw = float(rng.random())
                    if draw < SKIP_PROBABILITY[segment]:
                        events.append(_event(rng, moment, user_id, content_id, source, "skip", 0))
                    elif draw < SKIP_PROBABILITY[segment] + COMPLETE_PROBABILITY[segment]:
                        watched = int(rng.integers(600, 3_601))
                        events.append(
                            _event(rng, moment, user_id, content_id, source, "complete", watched)
                        )
                        moment += timedelta(seconds=watched)
                    moment += timedelta(seconds=int(rng.integers(5, 300)))
    kept = [event for event in events if event.event_time < config.end]
    return sorted(kept, key=lambda event: (event.event_time, str(event.event_id)))


def simulate_observations(config: SimulationConfig) -> list[dict[str, str]]:
    """Distinct (user, time) observations with a complete label window before the end."""
    earliest = config.start + timedelta(days=config.warmup_days)
    latest = config.end - timedelta(days=config.label_horizon_days)
    span = int((latest - earliest).total_seconds())
    if span < 1:
        raise ValueError("days must exceed warmup_days plus label_horizon_days")
    rng = np.random.default_rng(config.seed + 1)
    seen: set[tuple[str, datetime]] = set()
    while len(seen) < config.num_observations:
        user_id = f"user{int(rng.integers(1, config.num_users + 1)):06d}"
        moment = earliest + timedelta(seconds=int(rng.integers(0, span + 1)))
        seen.add((user_id, moment))
    return [
        {"user_id": user_id, "observation_time": moment.isoformat()}
        for user_id, moment in sorted(seen, key=lambda pair: (pair[1], pair[0]))
    ]


def write_events(path: Path, events: list[InteractionEventV1]) -> None:
    path.write_text("".join(event.model_dump_json() + "\n" for event in events), encoding="utf-8")


def write_observations(path: Path, observations: list[dict[str, str]]) -> None:
    path.write_text("".join(json.dumps(row) + "\n" for row in observations), encoding="utf-8")
