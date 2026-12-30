"""Similarity search over the embeddings of the serving service (ADR-032)."""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import numpy as np
from numpy.typing import NDArray

from featureforge.embedding_index import METRICS, EmbeddingIndex, Metric, SearchHit
from featureforge.embedding_serving import EmbeddingRef
from featureforge.serving_reader import DEFAULT_NAMESPACE
from featureforge.spec.embedding_model import EmbeddingSpec
from featureforge.streaming.contracts.embedding_record import EmbeddingDecoder

if TYPE_CHECKING:
    from redis import Redis

DEFAULT_MAX_VECTORS = 1_000_000
SCAN_COUNT = 1000
BATCH = 1000
LOAD_TIMEOUT_SECONDS = 30.0


class SearchRequestError(ValueError):
    """A search request that the service refuses."""


class IndexTooLargeError(RuntimeError):
    """A store that holds more vectors than the service is told to load."""


@dataclass(frozen=True)
class LoadedIndex:
    """The index of one embedding version with the facts of its build."""

    spec: EmbeddingSpec
    index: EmbeddingIndex
    built_at: datetime
    skipped: int
    load_seconds: float


@dataclass(frozen=True)
class SearchResult:
    spec: EmbeddingSpec
    metric: Metric
    k: int
    hits: tuple[SearchHit, ...]
    index_size: int
    built_at: datetime
    skipped: int
    reference_time: datetime
    elapsed_ms: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "embedding": self.spec.name,
            "version": self.spec.version,
            "model_version": self.spec.embedding.model_version,
            "metric": self.metric,
            "k": self.k,
            "reference_time": self.reference_time.isoformat(),
            "index": {
                "size": self.index_size,
                "built_at": self.built_at.isoformat(),
                "age_seconds": round((self.reference_time - self.built_at).total_seconds(), 3),
                "skipped_records": self.skipped,
            },
            "hits": [
                {"entity": {self.spec.entity: hit.entity_value}, "score": hit.score}
                for hit in self.hits
            ],
            "elapsed_ms": round(self.elapsed_ms, 3),
        }


def _escape(text: str) -> str:
    return "".join(f"\\{char}" if char in "*?[]\\" else char for char in text)


def load_index(
    client: Redis,
    spec: EmbeddingSpec,
    *,
    namespace: str = DEFAULT_NAMESPACE,
    max_vectors: int = DEFAULT_MAX_VECTORS,
) -> LoadedIndex:
    """Read every vector of one spec version from Redis and build its index.

    The keys are those of the embedding store. A key that expired between the scan and the
    read is left out without a count. A payload that does not decode, or that belongs to
    another entity than its key, is counted in skipped. A store with more than max_vectors
    keys stops the load, and nothing is cut silently.
    """
    if max_vectors < 1:
        raise ValueError("max_vectors must be at least 1")
    started = time.perf_counter()
    prefix = f"{namespace}:v{spec.version}:{spec.name}:"
    decoder = EmbeddingDecoder(spec)
    dimension = spec.embedding.dim
    values: list[str] = []
    chunks: list[NDArray[np.float32]] = []
    taken: set[str] = set()
    pending: list[str] = []
    skipped = 0

    def read_pending() -> None:
        nonlocal skipped
        rows: list[tuple[float, ...]] = []
        payloads = cast("list[Any]", client.mget(pending)) if pending else []
        for key, payload in zip(pending, payloads, strict=True):
            if payload is None:
                continue
            entity_value = key[len(prefix) :]
            try:
                record = decoder.parse(payload)
                if record.entity_value != entity_value:
                    raise ValueError("stored embedding entity does not match its key")
            except (ValueError, TypeError):
                skipped += 1
                continue
            if entity_value in taken:
                continue
            taken.add(entity_value)
            values.append(entity_value)
            rows.append(record.vector)
        if rows:
            chunks.append(np.array(rows, dtype=np.float32))
        pending.clear()

    for raw in client.scan_iter(match=_escape(prefix) + "*", count=SCAN_COUNT):
        pending.append(raw.decode() if isinstance(raw, bytes) else str(raw))
        if len(taken) + len(pending) > max_vectors:
            raise IndexTooLargeError(
                f"embedding {spec.name} version {spec.version} holds more than "
                f"{max_vectors} vectors in Redis"
            )
        if len(pending) >= BATCH:
            read_pending()
    read_pending()

    matrix = np.concatenate(chunks) if chunks else np.empty((0, dimension), dtype=np.float32)
    chunks.clear()
    taken.clear()
    index = EmbeddingIndex(values, matrix, dimension=dimension)
    return LoadedIndex(
        spec=spec,
        index=index,
        built_at=datetime.now(UTC),
        skipped=skipped,
        load_seconds=time.perf_counter() - started,
    )


class EmbeddingSearch:
    """Answer top-k queries from the indexes of embedding versions, held in memory.

    An index is a snapshot of Redis at its build. The service does not refresh it, and every
    answer states the size and the age of the index it came from.
    """

    def __init__(self, loaded: Sequence[LoadedIndex]) -> None:
        self._indexes: dict[tuple[str, int], LoadedIndex] = {}
        for item in loaded:
            identity = (item.spec.name, item.spec.version)
            if identity in self._indexes:
                raise ValueError(f"duplicate index {item.spec.name} version {item.spec.version}")
            self._indexes[identity] = item
        if not self._indexes:
            raise ValueError("at least one index is required")

    @property
    def loaded(self) -> tuple[LoadedIndex, ...]:
        return tuple(self._indexes.values())

    def _resolve(self, ref: EmbeddingRef) -> LoadedIndex:
        versions = sorted(version for name, version in self._indexes if name == ref.name)
        if not versions:
            raise SearchRequestError(f"unknown embedding {ref.name}")
        version = ref.version if ref.version is not None else versions[-1]
        if version not in versions:
            raise SearchRequestError(f"unknown version {version} of embedding {ref.name}")
        return self._indexes[(ref.name, version)]

    def search(
        self,
        ref: EmbeddingRef,
        *,
        vector: Sequence[float] | None = None,
        entity: Mapping[str, str] | None = None,
        k: int = 10,
        metric: str = "cosine",
        reference_time: datetime | None = None,
    ) -> SearchResult:
        started = time.perf_counter()
        reference = reference_time if reference_time is not None else datetime.now(UTC)
        if reference.tzinfo is None:
            raise SearchRequestError("reference_time must carry a time zone")
        try:
            reference.astimezone(UTC)
        except OverflowError as error:
            raise SearchRequestError("reference_time is outside the supported range") from error
        if metric not in METRICS:
            raise SearchRequestError(f"metric must be one of {', '.join(METRICS)}")
        if (vector is None) == (entity is None):
            raise SearchRequestError("give exactly one of vector and entity")
        loaded = self._resolve(ref)

        exclude: str | None = None
        if entity is not None:
            value = entity.get(loaded.spec.entity)
            if not isinstance(value, str):
                raise SearchRequestError(f"entity must name the key {loaded.spec.entity}")
            stored = loaded.index.vector(value)
            if stored is None:
                raise SearchRequestError(f"no vector for {loaded.spec.entity} {value} in the index")
            query: Sequence[float] = stored
            exclude = value
        else:
            query = vector if vector is not None else ()

        try:
            hits = loaded.index.search(query, k, metric=cast("Metric", metric), exclude=exclude)
        except ValueError as error:
            raise SearchRequestError(str(error)) from error
        return SearchResult(
            spec=loaded.spec,
            metric=cast("Metric", metric),
            k=k,
            hits=tuple(hits),
            index_size=len(loaded.index),
            built_at=loaded.built_at,
            skipped=loaded.skipped,
            reference_time=reference,
            elapsed_ms=(time.perf_counter() - started) * 1000,
        )


def build_embedding_search(
    specs_dir: Path,
    redis_url: str,
    *,
    namespace: str = DEFAULT_NAMESPACE,
    max_vectors: int = DEFAULT_MAX_VECTORS,
    on_loaded: Callable[[LoadedIndex], None] | None = None,
) -> EmbeddingSearch:
    """Load the index of every embedding spec of a directory from Redis."""
    from redis import Redis

    from featureforge.embedding_service import load_embedding_spec

    specs = [load_embedding_spec(path) for path in sorted(specs_dir.glob("*.yaml"))]
    for spec in specs:
        if spec.online.store != "redis":
            raise ValueError(f"spec {spec.name} targets {spec.online.store}, not redis")
    client = Redis.from_url(
        redis_url, socket_timeout=LOAD_TIMEOUT_SECONDS, socket_connect_timeout=LOAD_TIMEOUT_SECONDS
    )
    loaded: list[LoadedIndex] = []
    try:
        for spec in specs:
            item = load_index(client, spec, namespace=namespace, max_vectors=max_vectors)
            if on_loaded is not None:
                on_loaded(item)
            loaded.append(item)
    finally:
        client.close()
    return EmbeddingSearch(loaded)
