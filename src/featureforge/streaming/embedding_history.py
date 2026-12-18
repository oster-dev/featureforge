"""Embedding history: published vectors as one Iceberg table per spec (ADR-029).

The layout follows ADR-011. The identity of an update is spec, version, entity and
observation time. The vector and the model version are payload: the same identity with
the same payload is dropped, the same identity with another payload is a conflict.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import In
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import DayTransform
from pyiceberg.types import (
    FloatType,
    IntegerType,
    ListType,
    NestedField,
    StringType,
    TimestamptzType,
)

from featureforge.spec.embedding_model import EmbeddingSpec
from featureforge.streaming.contracts.embedding_record import EmbeddingRecord
from featureforge.streaming.history import (
    LIST_ELEMENT_ID_BASE,
    PARTITION_FIELD_ID,
    PARTITION_NAME,
    Column,
    HistorySchemaError,
)

RESERVED_COLUMNS = (
    "update_id",
    "spec_version",
    "model_version",
    "observation_time",
    "vector",
    "published_at",
)


class EmbeddingHistoryConflict(ValueError):
    """One update identity carries two different vectors or model versions."""


@dataclass(frozen=True)
class EmbeddingEvidence:
    """One accepted embedding and the time the store accepted it."""

    record: EmbeddingRecord
    published_at: datetime


@dataclass(frozen=True)
class PublishedEmbedding:
    """The vector of an entity as it was known at a point in time."""

    entity_value: str
    model_version: str
    observation_time: datetime
    published_at: datetime
    vector: tuple[float, ...]


def embedding_history_columns(spec: EmbeddingSpec) -> tuple[Column, ...]:
    if spec.entity in RESERVED_COLUMNS:
        raise ValueError(f"entity column of spec {spec.name} clashes with a history column")
    timestamp = pa.timestamp("us", tz="UTC")
    vector = ListType(
        element_id=LIST_ELEMENT_ID_BASE,
        element_type=FloatType(),
        element_required=False,
    )
    return (
        Column("update_id", StringType(), pa.string(), True),
        Column("spec_version", IntegerType(), pa.int32(), True),
        Column(spec.entity, StringType(), pa.string(), True),
        Column("model_version", StringType(), pa.string(), True),
        Column("observation_time", TimestamptzType(), timestamp, True),
        Column("vector", vector, pa.list_(pa.float32()), True),
        Column("published_at", TimestamptzType(), timestamp, True),
    )


def embedding_arrow_schema(spec: EmbeddingSpec) -> pa.Schema:
    return pa.schema(
        [
            pa.field(column.name, column.arrow_type, nullable=not column.required)
            for column in embedding_history_columns(spec)
        ]
    )


def embedding_iceberg_schema(spec: EmbeddingSpec) -> Schema:
    return Schema(
        *(
            NestedField(
                field_id=index,
                name=column.name,
                field_type=column.iceberg_type,
                required=column.required,
            )
            for index, column in enumerate(embedding_history_columns(spec), start=1)
        )
    )


def embedding_partition_spec(spec: EmbeddingSpec) -> PartitionSpec:
    published_at_id = len(embedding_history_columns(spec))
    return PartitionSpec(
        PartitionField(
            source_id=published_at_id,
            field_id=PARTITION_FIELD_ID,
            transform=DayTransform(),
            name=PARTITION_NAME,
        )
    )


def embedding_table_name(spec: EmbeddingSpec) -> str:
    return spec.offline.table


def embedding_update_id(spec: EmbeddingSpec, record: EmbeddingRecord) -> str:
    identity = {
        "spec_name": spec.name,
        "spec_version": spec.version,
        "entity": record.entity_value,
        "observation_time": record.observation_time.astimezone(UTC).isoformat(
            timespec="microseconds"
        ),
    }
    canonical = json.dumps(identity, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _float32(vector: Sequence[float]) -> tuple[float, ...]:
    return tuple(pa.array(list(vector), type=pa.float32()).to_pylist())


def _expected_signature(spec: EmbeddingSpec) -> list[tuple[str, str, bool]]:
    return [
        (column.name, str(column.iceberg_type), column.required)
        for column in embedding_history_columns(spec)
    ]


def ensure_embedding_table(catalog: Catalog, spec: EmbeddingSpec):
    """Create the history table of an embedding spec, or check the existing one."""
    identifier = embedding_table_name(spec)
    catalog.create_namespace_if_not_exists(identifier.split(".", 1)[0])

    if not catalog.table_exists(identifier):
        return catalog.create_table(
            identifier,
            schema=embedding_iceberg_schema(spec),
            partition_spec=embedding_partition_spec(spec),
        )

    table = catalog.load_table(identifier)
    actual = [
        (field.name, str(field.field_type), field.required) for field in table.schema().fields
    ]
    if actual != _expected_signature(spec):
        raise HistorySchemaError(
            f"embedding table {identifier} does not match spec {spec.name}: "
            f"table has {actual}, spec expects {_expected_signature(spec)}"
        )
    partitions = [(field.source_id, str(field.transform)) for field in table.spec().fields]
    expected = [(table.schema().find_field("published_at").field_id, "day")]
    if partitions != expected:
        raise HistorySchemaError(
            f"embedding table {identifier} must be partitioned by day(published_at), "
            f"found {partitions}"
        )
    return table


class EmbeddingHistory:
    """Append published embeddings of one spec idempotently (ADR-029).

    The check and the append are not atomic, so only one appender per table is safe.
    """

    def __init__(self, catalog: Catalog, spec: EmbeddingSpec) -> None:
        self._spec = spec
        self._arrow_schema = embedding_arrow_schema(spec)
        self._table = ensure_embedding_table(catalog, spec)

    @property
    def table(self):
        return self._table

    @property
    def spec(self) -> EmbeddingSpec:
        return self._spec

    def append(self, evidence: Sequence[EmbeddingEvidence]) -> int:
        """Append what the table does not hold yet. Return the rows added."""
        rows: dict[str, dict] = {}
        for item in evidence:
            self._validate(item)
            identity = embedding_update_id(self._spec, item.record)
            row = self._row(identity, item)
            first = rows.setdefault(identity, row)
            if first is not row:
                self._require_same_payload(identity, _payload(first), _payload(row))

        if not rows:
            return 0

        self._table.refresh()
        stored = self._stored(list(rows))
        fresh = []
        for identity, row in rows.items():
            if identity in stored:
                self._require_same_payload(identity, stored[identity], _payload(row))
            else:
                fresh.append(row)
        if not fresh:
            return 0

        self._table.append(pa.Table.from_pylist(fresh, schema=self._arrow_schema))
        return len(fresh)

    def read_as_of(
        self, entity_values: Sequence[str], as_of: datetime
    ) -> dict[str, PublishedEmbedding]:
        """Return per entity the newest observation published at or before as_of."""
        if as_of.tzinfo is None or as_of.utcoffset() is None:
            raise ValueError("as_of must be timezone-aware")
        if not entity_values:
            return {}
        self._table.refresh()
        entity_column = self._spec.entity
        scan = self._table.scan(
            row_filter=In(entity_column, list(entity_values)),  # type: ignore[call-arg,arg-type]
        )
        best: dict[str, PublishedEmbedding] = {}
        for row in scan.to_arrow().to_pylist():
            if row["published_at"] > as_of:
                continue
            candidate = PublishedEmbedding(
                entity_value=row[entity_column],
                model_version=row["model_version"],
                observation_time=row["observation_time"],
                published_at=row["published_at"],
                vector=tuple(row["vector"]),
            )
            current = best.get(candidate.entity_value)
            if current is None or candidate.observation_time > current.observation_time:
                best[candidate.entity_value] = candidate
        return best

    def _validate(self, item: EmbeddingEvidence) -> None:
        if item.published_at.tzinfo is None or item.published_at.utcoffset() is None:
            raise ValueError("published_at must be timezone-aware")
        record = item.record
        if record.feature_name != self._spec.name:
            raise ValueError(
                f"record of embedding {record.feature_name} cannot be added "
                f"to the history of {self._spec.name}"
            )
        if len(record.vector) != self._spec.embedding.dim:
            raise ValueError(
                f"vector has {len(record.vector)} values, spec {self._spec.name} "
                f"expects {self._spec.embedding.dim}"
            )

    def _row(self, identity: str, item: EmbeddingEvidence) -> dict:
        record = item.record
        return {
            "update_id": identity,
            "spec_version": self._spec.version,
            self._spec.entity: record.entity_value,
            "model_version": record.model_version,
            "observation_time": record.observation_time.astimezone(UTC),
            "vector": list(_float32(record.vector)),
            "published_at": item.published_at.astimezone(UTC),
        }

    def _stored(self, identities: list[str]) -> dict[str, tuple[str, tuple[float, ...]]]:
        scan = self._table.scan(
            row_filter=In("update_id", identities),  # type: ignore[call-arg,arg-type]
            selected_fields=("update_id", "model_version", "vector"),
        )
        return {
            row["update_id"]: (row["model_version"], tuple(row["vector"]))
            for row in scan.to_arrow().to_pylist()
        }

    @staticmethod
    def _require_same_payload(
        identity: str,
        existing: tuple[str, tuple[float, ...]],
        incoming: tuple[str, tuple[float, ...]],
    ) -> None:
        if existing != incoming:
            raise EmbeddingHistoryConflict(
                f"update {identity} carries a different vector or model version "
                f"than the one already published"
            )


def _payload(row: dict) -> tuple[str, tuple[float, ...]]:
    return row["model_version"], tuple(row["vector"])
