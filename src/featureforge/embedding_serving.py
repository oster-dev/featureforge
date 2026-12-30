"""Embedding serving core (ADR-027): one status per vector, one round trip, no fallback."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Protocol

from featureforge.error_log import log_failure
from featureforge.feature_service import (
    MAX_ENTITIES,
    MAX_FEATURES,
    Freshness,
    RequestError,
    Status,
    check_entity_value,
)
from featureforge.serving_reader import DEFAULT_NAMESPACE
from featureforge.spec.embedding_model import EmbeddingSpec
from featureforge.streaming.contracts.embedding_record import EmbeddingDecoder, EmbeddingRecord

if TYPE_CHECKING:
    from redis import Redis

_LOG = logging.getLogger(__name__)


@dataclass(frozen=True)
class EmbeddingRead:
    """One decoded read: a record, no record, or the type of a decoding error."""

    record: EmbeddingRecord | None = None
    error_type: str | None = None


def decode_embedding_read(
    decoder: EmbeddingDecoder, payload: Any, entity_value: str
) -> EmbeddingRead:
    """Decode the payload of one stored vector. A bad payload fails only its own read."""
    if payload is None:
        return EmbeddingRead()
    try:
        record = decoder.parse(payload)
        if record.entity_value != entity_value:
            raise ValueError("stored embedding entity does not match requested entity")
        return EmbeddingRead(record=record)
    except (ValueError, TypeError) as error:
        return EmbeddingRead(error_type=type(error).__name__)


class EmbeddingReader(Protocol):
    """Read the vectors of one request. A reader raises when its backend fails.

    fetch takes the pairs of spec and entity value and returns one EmbeddingRead per pair,
    in the same order. It never returns a partial result.
    """

    def fetch(self, plan: Sequence[tuple[EmbeddingSpec, str]]) -> list[EmbeddingRead]: ...

    def ping(self) -> bool: ...


@dataclass(frozen=True)
class EmbeddingRef:
    name: str
    version: int | None = None


@dataclass(frozen=True)
class EmbeddingEntry:
    """One vector for one entity and one embedding. Never dropped from a response."""

    embedding: str
    version: int
    entity: Mapping[str, str]
    status: Status
    vector: tuple[float, ...] | None
    model_version: str | None = None
    observation_time: datetime | None = None
    age_seconds: float | None = None
    freshness: Freshness | None = None
    error_type: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "embedding": self.embedding,
            "version": self.version,
            "entity": dict(self.entity),
            "status": self.status,
            "vector": None if self.vector is None else list(self.vector),
            "model_version": self.model_version,
            "observation_time": _iso(self.observation_time),
            "age_seconds": self.age_seconds,
            "freshness": self.freshness,
            "error_type": self.error_type,
        }


@dataclass(frozen=True)
class EmbeddingLookupResult:
    """A combined read, not an atomic snapshot across keys."""

    reference_time: datetime
    entries: tuple[EmbeddingEntry, ...]
    elapsed_ms: float
    atomic: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "reference_time": self.reference_time.isoformat(),
            "atomic": self.atomic,
            "elapsed_ms": round(self.elapsed_ms, 3),
            "entries": [entry.to_dict() for entry in self.entries],
        }


def _iso(moment: datetime | None) -> str | None:
    return None if moment is None else moment.isoformat()


def _reference_time(value: datetime | None) -> datetime:
    if value is None:
        return datetime.now(UTC)
    if value.tzinfo is None or value.utcoffset() is None:
        raise RequestError("reference_time must include an explicit time zone")
    try:
        return value.astimezone(UTC)
    except OverflowError as error:
        raise RequestError("reference_time is outside the supported range") from error


def build_embedding_entry(
    spec: EmbeddingSpec,
    value: str,
    read: EmbeddingRead | None,
    error_type: str | None,
    reference: datetime,
) -> EmbeddingEntry:
    """Turn one read into an entry. A missing vector stays missing, never a default."""
    entity = {spec.entity: value}
    failure = error_type if error_type is not None else (read.error_type if read else None)
    if failure is not None or read is None:
        return EmbeddingEntry(
            embedding=spec.name,
            version=spec.version,
            entity=entity,
            status="backend_error",
            vector=None,
            error_type=failure or "NoRead",
        )
    record = read.record
    if record is None:
        return EmbeddingEntry(
            embedding=spec.name,
            version=spec.version,
            entity=entity,
            status="missing",
            vector=None,
        )

    age = (reference - record.observation_time).total_seconds()
    freshness: Freshness
    status: Status
    if age < 0:
        status, freshness = "stale", "future"
    elif age > spec.freshness_slo.total_seconds():
        status, freshness = "stale", "stale"
    else:
        status, freshness = "ok", "fresh"
    return EmbeddingEntry(
        embedding=spec.name,
        version=spec.version,
        entity=entity,
        status=status,
        vector=record.vector,
        model_version=record.model_version,
        observation_time=record.observation_time,
        age_seconds=age,
        freshness=freshness,
    )


class EmbeddingServer:
    """Serve embedding specs through a reader with an explicit status per vector.

    A request asks its reader once for the vectors of all requested pairs of entity and
    embedding. A reader that raises turns every entry of the request into backend_error,
    and exception messages are not returned. There is no fallback policy: a missing
    vector is missing and never filled. The caller owns the connection of the reader.
    """

    def __init__(
        self,
        reader: EmbeddingReader,
        specs: Sequence[EmbeddingSpec],
        *,
        deadline_seconds: float | None = None,
    ) -> None:
        self._reader = reader
        self.deadline_seconds = deadline_seconds
        self._specs: dict[tuple[str, int], EmbeddingSpec] = {}
        for spec in specs:
            identity = (spec.name, spec.version)
            if identity in self._specs:
                raise ValueError(f"duplicate spec {spec.name} version {spec.version}")
            self._specs[identity] = spec
        if not self._specs:
            raise ValueError("at least one spec is required")

    @classmethod
    def for_redis(
        cls,
        client: Redis,
        specs: Sequence[EmbeddingSpec],
        *,
        namespace: str = DEFAULT_NAMESPACE,
    ) -> EmbeddingServer:
        """Build a server that reads from Redis. The caller sets the socket timeouts."""
        from featureforge.redis_embedding_reader import RedisEmbeddingReader

        return cls(RedisEmbeddingReader(client, specs, namespace=namespace), specs)

    def ping(self) -> bool:
        return self._reader.ping()

    def _resolve(self, ref: EmbeddingRef) -> EmbeddingSpec:
        versions = sorted(version for name, version in self._specs if name == ref.name)
        if not versions:
            raise RequestError(f"unknown embedding {ref.name}")
        version = ref.version if ref.version is not None else versions[-1]
        if version not in versions:
            raise RequestError(f"unknown version {version} of embedding {ref.name}")
        return self._specs[(ref.name, version)]

    def _plan(
        self, embeddings: Sequence[EmbeddingRef], entities: Sequence[Mapping[str, str]]
    ) -> list[tuple[EmbeddingSpec, str]]:
        if not 1 <= len(embeddings) <= MAX_FEATURES:
            raise RequestError(f"embeddings must hold 1 to {MAX_FEATURES} items")
        if not 1 <= len(entities) <= MAX_ENTITIES:
            raise RequestError(f"entities must hold 1 to {MAX_ENTITIES} items")

        specs = [self._resolve(ref) for ref in embeddings]
        identities = [(spec.name, spec.version) for spec in specs]
        if len(set(identities)) != len(identities):
            raise RequestError("an embedding is requested twice")

        plan: list[tuple[EmbeddingSpec, str]] = []
        for entity in entities:
            for spec in specs:
                value = entity.get(spec.entity)
                if value is None:
                    raise RequestError(
                        f"entity lacks the key {spec.entity} required by embedding {spec.name}"
                    )
                plan.append((spec, check_entity_value(spec.entity, value)))
        return plan

    def lookup(
        self,
        embeddings: Sequence[EmbeddingRef],
        entities: Sequence[Mapping[str, str]],
        *,
        reference_time: datetime | None = None,
        start_before: float | None = None,
    ) -> EmbeddingLookupResult:
        started = time.perf_counter()
        reference = _reference_time(reference_time)
        plan = self._plan(embeddings, entities)

        error_type: str | None = None
        reads: list[EmbeddingRead] = []
        try:
            if start_before is not None and started > start_before:
                raise TimeoutError("the deadline passed before the read started")
            reads = self._reader.fetch(plan)
            if len(reads) != len(plan):
                error_type = "ProtocolError"
        except Exception as error:
            error_type = type(error).__name__
            log_failure(_LOG, "embedding read", error)

        entries = tuple(
            build_embedding_entry(
                spec,
                value,
                None if error_type is not None else reads[index],
                error_type,
                reference,
            )
            for index, (spec, value) in enumerate(plan)
        )
        return EmbeddingLookupResult(
            reference_time=reference,
            entries=entries,
            elapsed_ms=(time.perf_counter() - started) * 1000,
        )

    @property
    def supports_async(self) -> bool:
        """True when the reader can fetch without a worker thread."""
        return getattr(self._reader, "has_async", False) is True

    async def lookup_async(
        self,
        embeddings: Sequence[EmbeddingRef],
        entities: Sequence[Mapping[str, str]],
        *,
        reference_time: datetime | None = None,
    ) -> EmbeddingLookupResult:
        started = time.perf_counter()
        reference = _reference_time(reference_time)
        plan = self._plan(embeddings, entities)

        error_type: str | None = None
        reads: list[EmbeddingRead] = []
        try:
            async with asyncio.timeout(self.deadline_seconds):
                reads = await self._reader.fetch_async(plan)  # type: ignore[attr-defined]
            if len(reads) != len(plan):
                error_type = "ProtocolError"
        except Exception as error:
            error_type = type(error).__name__
            log_failure(_LOG, "embedding read", error)

        entries = tuple(
            build_embedding_entry(
                spec,
                value,
                None if error_type is not None else reads[index],
                error_type,
                reference,
            )
            for index, (spec, value) in enumerate(plan)
        )
        return EmbeddingLookupResult(
            reference_time=reference,
            entries=entries,
            elapsed_ms=(time.perf_counter() - started) * 1000,
        )
