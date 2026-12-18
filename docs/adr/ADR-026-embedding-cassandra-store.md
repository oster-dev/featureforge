# ADR-026: The Cassandra store for embeddings

Status: Accepted

## Context

ADR-025 gave embeddings a Redis store and a write rule that orders by observation time alone. A
spec can also name Cassandra as its online store (ADR-024), and the serving path reads Redis and
Cassandra behind one contract (ADR-013, ADR-016). An embedding needs the same rule on Cassandra,
and the newest vector must win in every arrival order there too.

## Decision

- **Table.** `CassandraEmbeddingStore` uses the table of ADR-013 and changes no schema. The
  partition is (entity key, entity value), the clustering column `feature` holds the key prefix
  `v{version}:{name}`, and `payload` holds the JSON of the record. The entity key is `entity` of
  the spec.
- **Write.** The store reads the current value at the serial consistency, decides with the rule
  of ADR-025 and writes with a lightweight transaction: `INSERT ... IF NOT EXISTS` for a first
  value and `UPDATE ... IF payload = <value read>` for a replacement. When the condition is not
  applied, it decides again from the value that came back, at most 16 times, and then raises
  `ConcurrentWriteError`, the error of the feature store.
- **Validation and conflicts.** A record is validated against its spec before Cassandra is
  touched, and a stored payload is validated again on read. Two different vectors at one
  observation time raise `EmbeddingConflictError`.
- **Expiry.** The write sets `USING TTL` from `online.ttl`. Only a written update sets it again.
  An unchanged or stale delivery does not.

## Consequences

- The prefix has the shape of a feature prefix, so the name of an embedding spec must differ from
  the name of a feature spec of the same version. The Redis store has the same property.
- The conditional write costs a serial read and a lightweight transaction per accepted vector.
  The cost is not measured here.
- Not built: the Iceberg offline table, a serving status for embeddings and similarity search.
  Embeddings stay planned in STATUS.md until the service delivers them.
