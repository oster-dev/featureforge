# ADR-024: Embedding specs

Status: Accepted

## Context

A feature spec describes windowed aggregations of events (ADR-008, ADR-009). An embedding is
different: a model outside the platform produces a vector for an entity, and serving needs the
latest vector of one model version. There is no window, no aggregation and no count vector, so
the record, the write decision and the freshness rule of a feature spec do not apply.

## Decision

1. An embedding spec is its own kind, `kind: embedding`, in `feature_repo/embeddings`, as a label
   spec is its own kind (ADR-012). `FeatureSpec` and `FeatureRecord` stay unchanged.
2. Vectors are delivered, not computed. An event carries the entity, the vector, the model
   version and the observation time. The platform runs no model.
3. A spec pins `dim`, `dtype`, `model` and `model_version`. A record with another model version
   or another length fails at the parser, before any store is touched. A new model version is a
   new spec version and goes through the spec upgrade drill.
4. The record is one JSON object with `feature_schema_version`, `feature_name`, the entity key,
   `model_version`, `observation_time` and `embedding`. Every number must be finite. A spec with
   `normalized: true` accepts only vectors of unit length.
5. The spec validation rejects a spec that cannot work: `dedupe.ttl` below `lateness.allowed`,
   `online.ttl` below `freshness_slo` (a value would expire before it could be reported stale),
   a `freshness_slo` that is not positive, and an entity name that clashes with a record field.
6. Stores get their own contract, `EmbeddingStore`, next to `OnlineStore`. This ADR does not
   decide the write rule or the backends. They follow in the store change.

## Rejected

- An embedding as an aggregation op. A window of vectors has no meaning here, and the count
  vector logic of `FeatureRecord` would carry a case it cannot handle.
- A vector inside `FeatureRecord`. Every parser and store would have to branch on it.

## Open

Similarity search, the offline table schema and the serving status for a model version that
differs from the one asked for.
