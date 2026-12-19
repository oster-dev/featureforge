"""Produce deterministic embedding records into the topic of an embedding spec (ADR-030).

The vectors come from a seeded generator and have unit length, so that the parser of the
materializer accepts them. A run with the same seed and --end sends the same records. Every record
passes that parser before it is sent, so the producer cannot send what the materializer refuses.
"""

import argparse
import json
import math
import random
import struct
import sys
import time
from collections import Counter
from collections.abc import Iterable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

from confluent_kafka import KafkaError, Message, Producer

from featureforge.spec.embedding_model import EmbeddingSpec, load_embedding_spec
from featureforge.streaming.contracts.embedding_record import (
    EmbeddingRecord,
    parse_embedding_record,
)

DEFAULT_SPEC = Path("feature_repo/embeddings/user_embedding.yaml")


def to_float32(value: float) -> float:
    return struct.unpack("f", struct.pack("f", value))[0]


def make_vector(rng: random.Random, dim: int) -> tuple[float, ...]:
    """A random vector of unit length, rounded to float32 like the dtype of the spec."""
    raw = [rng.gauss(0.0, 1.0) for _ in range(dim)]
    norm = math.sqrt(sum(value * value for value in raw))
    return tuple(to_float32(value / norm) for value in raw)


def entity_value(spec: EmbeddingSpec, index: int) -> str:
    return f"{spec.entity.removesuffix('_id')}_{index:06d}"


def generate_records(
    spec: EmbeddingSpec,
    *,
    entities: int,
    updates: int,
    seed: int,
    end: datetime,
    step: timedelta,
) -> Iterator[EmbeddingRecord]:
    """One round per update: every entity gets its next vector, and the last round is at end."""
    rng = random.Random(seed)
    for update in range(updates):
        observation = end - step * (updates - 1 - update)
        for index in range(1, entities + 1):
            yield EmbeddingRecord(
                feature_name=spec.name,
                entity_key=spec.entity,
                entity_value=entity_value(spec, index),
                model_version=spec.embedding.model_version,
                observation_time=observation,
                vector=make_vector(rng, spec.embedding.dim),
            )


def produce(
    producer: Producer,
    spec: EmbeddingSpec,
    topic: str,
    records: Iterable[EmbeddingRecord],
    *,
    rate: float | None = None,
    flush_seconds: float = 30.0,
) -> Counter:
    """Send the records and count what Kafka confirmed. A refused record raises ValueError."""
    counts: Counter = Counter()

    def delivered(error: KafkaError | None, message: Message) -> None:
        counts["failed" if error is not None else "delivered"] += 1

    started = time.monotonic()
    for record in records:
        payload = record.to_json()
        parse_embedding_record(payload, spec)
        while True:
            try:
                producer.produce(
                    topic, key=record.entity_value, value=payload, on_delivery=delivered
                )
                break
            except BufferError:
                producer.poll(0.5)
        counts["sent"] += 1
        producer.poll(0)
        if rate is not None:
            delay = started + counts["sent"] / rate - time.monotonic()
            if delay > 0:
                time.sleep(delay)

    counts["undelivered"] = producer.flush(flush_seconds)
    return counts


def parse_end(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Produce deterministic embedding records.")
    parser.add_argument("--spec", type=Path, default=DEFAULT_SPEC)
    parser.add_argument("--bootstrap-servers", default="127.0.0.1:9092")
    parser.add_argument("--topic", default=None, help="default: the source of the spec")
    parser.add_argument("--entities", type=int, default=100)
    parser.add_argument("--updates", type=int, default=1, help="vectors per entity")
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument(
        "--end",
        type=parse_end,
        default=None,
        help="observation time of the last round, ISO 8601 (default: now)",
    )
    parser.add_argument("--step-seconds", type=float, default=60.0)
    parser.add_argument("--rate", type=float, default=None, help="records per second")
    parser.add_argument("--flush-seconds", type=float, default=30.0)
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    arguments = parser.parse_args(argv)
    if arguments.entities < 1:
        parser.error("--entities must be positive")
    if arguments.updates < 1:
        parser.error("--updates must be positive")
    if arguments.step_seconds <= 0:
        parser.error("--step-seconds must be positive")
    if arguments.rate is not None and arguments.rate <= 0:
        parser.error("--rate must be positive")

    spec = load_embedding_spec(arguments.spec)
    topic = arguments.topic or spec.source
    end = arguments.end or datetime.now(UTC).replace(microsecond=0)
    records = generate_records(
        spec,
        entities=arguments.entities,
        updates=arguments.updates,
        seed=arguments.seed,
        end=end,
        step=timedelta(seconds=arguments.step_seconds),
    )
    producer = Producer(
        {"bootstrap.servers": arguments.bootstrap_servers, "enable.idempotence": True}
    )
    counts = produce(
        producer,
        spec,
        topic,
        records,
        rate=arguments.rate,
        flush_seconds=arguments.flush_seconds,
    )

    summary = {key: counts[key] for key in ("sent", "delivered", "failed", "undelivered")} | {
        "topic": topic
    }
    print(json.dumps(summary, sort_keys=True))
    succeeded = (
        counts["sent"] > 0
        and counts["delivered"] == counts["sent"]
        and counts["failed"] == 0
        and counts["undelivered"] == 0
    )
    return 0 if succeeded else 1


if __name__ == "__main__":
    sys.exit(main())
