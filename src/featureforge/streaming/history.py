"""History table of spec-driven streaming features (ADR-011).

One table per spec records the publication evidence of accepted online updates.
The table name comes from offline.table of the spec and the columns come from the
spec. The catalog name is part of every catalog row: a Spark catalog that reads
this table must use the same name (CATALOG_NAME).
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.expressions import In
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import DayTransform
from pyiceberg.types import (
    DoubleType,
    IcebergType,
    IntegerType,
    ListType,
    LongType,
    NestedField,
    StringType,
    TimestamptzType,
)
from sqlalchemy.engine import make_url

from featureforge.spec.model import EVENTS_SEEN, FeatureSpec, UpdatePolicy
from featureforge.streaming.contracts.feature_record import (
    FeatureRecord,
    extreme_names,
    record_fields,
    sequence_names,
)

CATALOG_NAME = "history"
DEFAULT_CATALOG_URL = "postgresql+psycopg2://featureforge:featureforge@127.0.0.1:55432/iceberg"
# One JVM per Python process: spark.jars.packages only counts for the session that starts
# the JVM, so every test that reads the history uses this one list.
SPARK_PACKAGES = ",".join(
    (
        "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.12.0",
        "org.xerial:sqlite-jdbc:3.46.1.3",
        "org.postgresql:postgresql:42.7.4",
    )
)
RESERVED_COLUMNS = ("update_id", "spec_version", "published_at")
PARTITION_NAME = "published_at_day"
PARTITION_FIELD_ID = 1000
# The element of a list column needs a field id of its own, apart from the columns.
LIST_ELEMENT_ID_BASE = 2000


class HistorySchemaError(ValueError):
    """The existing history table does not match the schema derived from the spec."""


@dataclass(frozen=True)
class Column:
    name: str
    iceberg_type: IcebergType
    arrow_type: pa.DataType
    required: bool


@dataclass(frozen=True)
class Evidence:
    """One accepted online update and the time the store accepted it."""

    record: FeatureRecord
    published_at: datetime


def _counter_column(
    name: str, index: int, extremes: frozenset[str], sequences: frozenset[str]
) -> Column:
    """A count, sum, minimum or maximum is a long, a last_k is a list of longs."""
    if name in sequences:
        element = ListType(
            element_id=LIST_ELEMENT_ID_BASE + index,
            element_type=LongType(),
            element_required=False,
        )
        return Column(name, element, pa.list_(pa.int64()), True)
    return Column(name, LongType(), pa.int64(), name not in extremes)


def history_columns(spec: FeatureSpec) -> tuple[Column, ...]:
    """Return the columns of the history table of a spec, in table order."""
    entity_key, counters, derived = record_fields(spec)
    clash = sorted({entity_key, *counters, *derived} & set(RESERVED_COLUMNS))
    if clash:
        raise ValueError(f"column names of spec {spec.name} clash with history columns: {clash}")

    extremes = extreme_names(spec)
    sequences = sequence_names(spec)
    timestamp = pa.timestamp("us", tz="UTC")
    return (
        Column("update_id", StringType(), pa.string(), True),
        Column("spec_version", IntegerType(), pa.int32(), True),
        Column(entity_key, StringType(), pa.string(), True),
        Column("observation_time", TimestamptzType(), timestamp, True),
        Column("window_start_exclusive", TimestamptzType(), timestamp, True),
        *(_counter_column(name, index, extremes, sequences) for index, name in enumerate(counters)),
        *(Column(name, DoubleType(), pa.float64(), False) for name in derived),
        *(
            [Column(EVENTS_SEEN, LongType(), pa.int64(), True)]
            if spec.online.update_policy is UpdatePolicy.WINDOW_REPLACE
            else []
        ),
        Column("published_at", TimestamptzType(), timestamp, True),
    )


def history_arrow_schema(spec: FeatureSpec) -> pa.Schema:
    return pa.schema(
        [
            pa.field(column.name, column.arrow_type, nullable=not column.required)
            for column in history_columns(spec)
        ]
    )


def history_iceberg_schema(spec: FeatureSpec) -> Schema:
    return Schema(
        *(
            NestedField(
                field_id=index,
                name=column.name,
                field_type=column.iceberg_type,
                required=column.required,
            )
            for index, column in enumerate(history_columns(spec), start=1)
        )
    )


def history_partition_spec(spec: FeatureSpec) -> PartitionSpec:
    published_at_id = len(history_columns(spec))
    return PartitionSpec(
        PartitionField(
            source_id=published_at_id,
            field_id=PARTITION_FIELD_ID,
            transform=DayTransform(),
            name=PARTITION_NAME,
        )
    )


def table_name(spec: FeatureSpec) -> str:
    return spec.offline.table


def _component(record: FeatureRecord, name: str) -> int | None | list[int]:
    """The value of a component: a number, or the list of a last_k."""
    if name in record.sequences:
        return list(record.sequences[name])
    return record.counts[name]


def update_id(spec: FeatureSpec, record: FeatureRecord) -> str:
    """Hash the update identity of ADR-010: spec, version, entity, window and counts."""
    _, counters, _ = record_fields(spec)
    identity = {
        "spec_name": spec.name,
        "spec_version": spec.version,
        "entity": record.entity_value,
        "observation_time": record.observation_time.astimezone(UTC).isoformat(
            timespec="microseconds"
        ),
        "counts": [[name, _component(record, name)] for name in counters],
    }
    if record.events_seen is not None:
        # Only a window_replace record has it, so no other identity changes (ADR-017).
        identity[EVENTS_SEEN] = record.events_seen
    canonical = json.dumps(identity, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def catalog_db_path(root: Path) -> Path:
    return Path(root) / "catalog.db"


def warehouse_path(root: Path) -> Path:
    return Path(root) / "warehouse"


def open_local_catalog(root: Path, name: str = CATALOG_NAME) -> SqlCatalog:
    """Open the local profile catalog: a SQLite file and a filesystem warehouse.

    The local profile supports one writer process per catalog.
    """
    root = Path(root).resolve()
    warehouse_path(root).mkdir(parents=True, exist_ok=True)
    return SqlCatalog(
        name,
        uri=f"sqlite:///{catalog_db_path(root)}",
        warehouse=f"file://{warehouse_path(root)}",
    )


def open_sql_catalog(root: Path, url: str, name: str = CATALOG_NAME) -> SqlCatalog:
    """Open an SQL catalog on a database server with a filesystem warehouse under root.

    The compose profile of ADR-011 uses PostgreSQL. Several processes and connections share
    the catalog. This does not make the idempotent append atomic: one appender per table
    remains the rule.
    """
    root = Path(root).resolve()
    warehouse_path(root).mkdir(parents=True, exist_ok=True)
    return SqlCatalog(name, uri=url, warehouse=f"file://{warehouse_path(root)}")


def open_catalog(
    root: Path, catalog_url: str | None = None, name: str = CATALOG_NAME
) -> SqlCatalog:
    """Open the local SQLite profile, or the SQL catalog at catalog_url."""
    if catalog_url is None:
        return open_local_catalog(root, name)
    return open_sql_catalog(root, catalog_url, name)


def spark_catalog_config(
    root: Path, catalog_url: str | None = None, name: str = CATALOG_NAME
) -> dict[str, str]:
    """Spark settings that read the history through the Iceberg JDBC catalog.

    The catalog name must equal the one PyIceberg used to write the table.
    """
    root = Path(root).resolve()
    prefix = f"spark.sql.catalog.{name}"
    config = {
        prefix: "org.apache.iceberg.spark.SparkCatalog",
        f"{prefix}.catalog-impl": "org.apache.iceberg.jdbc.JdbcCatalog",
        f"{prefix}.warehouse": f"file://{warehouse_path(root)}",
    }
    if catalog_url is None:
        config[f"{prefix}.uri"] = f"jdbc:sqlite:{catalog_db_path(root)}"
        return config
    url = make_url(catalog_url)
    if url.get_backend_name() != "postgresql":
        raise ValueError(f"only postgresql catalog URLs are supported, got {url.drivername}")
    config[f"{prefix}.uri"] = f"jdbc:postgresql://{url.host}:{url.port or 5432}/{url.database}"
    config[f"{prefix}.jdbc.user"] = url.username or ""
    config[f"{prefix}.jdbc.password"] = url.password or ""
    return config


def _expected_signature(spec: FeatureSpec) -> list[tuple[str, str, bool]]:
    return [
        (column.name, str(column.iceberg_type), column.required) for column in history_columns(spec)
    ]


def ensure_table(catalog: Catalog, spec: FeatureSpec):
    """Create the history table of a spec, or check the existing one against the spec."""
    identifier = table_name(spec)
    namespace = identifier.split(".", 1)[0]
    catalog.create_namespace_if_not_exists(namespace)

    if not catalog.table_exists(identifier):
        return catalog.create_table(
            identifier,
            schema=history_iceberg_schema(spec),
            partition_spec=history_partition_spec(spec),
        )

    table = catalog.load_table(identifier)
    actual = [
        (field.name, str(field.field_type), field.required) for field in table.schema().fields
    ]
    if actual != _expected_signature(spec):
        raise HistorySchemaError(
            f"history table {identifier} does not match spec {spec.name}: "
            f"table has {actual}, spec expects {_expected_signature(spec)}"
        )
    partitions = [(field.source_id, str(field.transform)) for field in table.spec().fields]
    expected = [(table.schema().find_field("published_at").field_id, "day")]
    if partitions != expected:
        raise HistorySchemaError(
            f"history table {identifier} must be partitioned by day(published_at), "
            f"found {partitions}"
        )
    return table


class HistoryTable:
    """Append publication evidence of one spec idempotently (ADR-011).

    The first row of an update identity wins. The check and the append are not
    atomic, so only one appender per table is safe.
    """

    def __init__(self, catalog: Catalog, spec: FeatureSpec) -> None:
        self._spec = spec
        self._entity_key, self._counters, self._derived = record_fields(spec)
        self._arrow_schema = history_arrow_schema(spec)
        self._table = ensure_table(catalog, spec)

    @property
    def table(self):
        return self._table

    @property
    def spec(self) -> FeatureSpec:
        return self._spec

    def append(self, evidence: Sequence[Evidence]) -> int:
        """Append the evidence that the table does not hold yet. Return the rows added."""
        rows: dict[str, dict] = {}
        for item in evidence:
            if item.published_at.tzinfo is None or item.published_at.utcoffset() is None:
                raise ValueError("published_at must be timezone-aware")
            if item.record.feature_name != self._spec.name:
                raise ValueError(
                    f"record of feature {item.record.feature_name} cannot be added "
                    f"to the history of {self._spec.name}"
                )
            identity = update_id(self._spec, item.record)
            rows.setdefault(identity, self._row(identity, item))

        if not rows:
            return 0

        self._table.refresh()
        known = self._known(list(rows))
        fresh = [row for identity, row in rows.items() if identity not in known]
        if not fresh:
            return 0

        self._table.append(pa.Table.from_pylist(fresh, schema=self._arrow_schema))
        return len(fresh)

    def _known(self, identities: list[str]) -> set[str]:
        scan = self._table.scan(
            row_filter=In("update_id", identities),  # type: ignore[call-arg,arg-type]
            selected_fields=("update_id",),
        )
        return set(scan.to_arrow().column("update_id").to_pylist())

    def _row(self, identity: str, item: Evidence) -> dict:
        record = item.record
        return {
            "update_id": identity,
            "spec_version": self._spec.version,
            self._entity_key: record.entity_value,
            "observation_time": record.observation_time,
            "window_start_exclusive": record.window_start_exclusive,
            **{name: _component(record, name) for name in self._counters},
            **({EVENTS_SEEN: record.events_seen} if record.events_seen is not None else {}),
            **{
                name: None if (value := record.derived[name]) is None else float(value)
                for name in self._derived
            },
            "published_at": item.published_at.astimezone(UTC),
        }
