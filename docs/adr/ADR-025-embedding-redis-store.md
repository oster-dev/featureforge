# ADR-025: The Redis store for embeddings

Status: Accepted

## Context

ADR-024 made an embedding its own spec kind with its own record. Serving needs the latest vector
of one entity from one model version. A feature store orders writes by window and count
components (ADR-009), and a vector has neither. The store needs its own write rule, and that rule
must give the same result for every arrival order, because a redelivery or a late vector must
never replace a newer one.

## Decision

- **Layout.** `RedisEmbeddingStore` keeps one key per entity,
  `featureforge-stream:online:v{version}:{name}:{entity}`, the same shape as the spec store. The
  value is the JSON of the record. A new spec version uses a new key space.
- **Write rule.** Only the observation time orders writes. A newer time is `written`, an older
  time is `stale`, the same time with the same vector and model version is `unchanged`. The same
  time with another vector or model version raises `EmbeddingConflictError`, because two
  different vectors at one time cannot be ordered. The newest vector wins in every arrival order.
- **Guard.** The write uses WATCH/MULTI with at most 16 attempts, like ADR-009. Conflicts and
  exhausted retries propagate to the caller.
- **Validation.** Every record passes the decoder of its spec before Redis is touched: the
  dimension, finite numbers, the model version of the spec and, when the spec says so, unit
  length. A stored payload is validated again on read.
- **Expiry.** The Redis expiry is `online.ttl` of the spec. Only an accepted write restarts it,
  and an unchanged or stale delivery does not.

## Consequences

- The JSON value grows linearly with `dim`. A binary `float32` value is smaller but harder to
  read and test. It stays an option if a measurement shows the size matters.
- A stored record of another model version fails its validation on read. This is deliberate: a
  new model version needs a new spec version and with it a new key space.
- Not built: the Cassandra store, the Iceberg offline table, a serving status for embeddings and
  similarity search. Embeddings stay planned in STATUS.md until the service delivers them.
