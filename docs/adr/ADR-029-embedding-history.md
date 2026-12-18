# ADR-029: The embedding history table

Status: Accepted

## Context

ADR-024 gives every embedding spec an offline target, `offline: {store: iceberg, table: ...}`, and
no code reads it. ADR-011 decided the history table of a feature: one Iceberg table per spec, an
update identity, an idempotent append and a publication time for "as of" reads. A training dataset
needs the same for a vector: the vector that was known for an entity at a point in time, and not
the one that the online store holds today.

## Decision

- **Table.** One table per embedding spec. The name is `offline.table` of the spec, split at the
  first dot into namespace and table. The table is created from the spec on first use and never
  by hand. A schema that differs from the spec, or a partitioning other than `day(published_at)`,
  fails with `HistorySchemaError`. A schema is never altered silently.
- **Columns.** `update_id` (string), `spec_version` (int), the entity column named by `entity` of
  the spec (string), `model_version` (string), `observation_time` (timestamp with time zone, UTC),
  `vector` (list of float32) and `published_at` (timestamp with time zone, UTC). The dimension is
  not part of the schema. It comes from the spec and is checked on every append.
- **Identity.** `update_id` is the lowercase hex SHA-256 of the canonical JSON of spec name, spec
  version, entity value and `observation_time` as a UTC ISO string with microseconds. The vector
  and the model version are payload and not part of the identity.
- **Append.** Rows whose `update_id` is already in the table, or twice in the batch, are dropped,
  and the first publication time wins. The same identity with another vector or another model
  version raises `EmbeddingHistoryConflict`, and a batch with a conflict writes nothing. Vectors
  are compared as float32, because that is what the table stores. `published_at` is given by the
  caller, must be timezone-aware, and is the time the store accepted the vector.
- **Read.** `read_as_of(entities, as_of)` returns per entity the vector with the newest
  `observation_time` among the rows with `published_at` at or before `as_of`. A vector that
  arrived late is invisible until its publication time.
- **Writers.** One appender per table, as in ADR-011. The check and the append are not atomic.

## Consequences

- Nothing in the platform calls `EmbeddingHistory.append` yet. There is no embedding
  materializer, and the source of a spec is a name only. The table and its contract exist, tested
  against a local SQL catalog.
- `read_as_of` filters the entities in the scan and `published_at` in memory. It reads every row of
  the requested entities. This is correct and not measured, and it is not meant for a large table.
- Spark has not read the table. The list column is checked with PyIceberg only.
- Table maintenance (ADR-020) is not set up for this table.
- Not built: the materializer, a Spark read test, the use of the table in a training dataset,
  similarity search and a Cassandra reader for the service.
