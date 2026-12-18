# ADR-027: Serving embeddings with a status

Status: Accepted

## Context

The feature serving service answers every entity and feature with one of four statuses and never
with a silent zero (ADR-016). Embeddings have stores on Redis and Cassandra (ADR-025, ADR-026) but
no read path. The core of the service is bound to `FeatureSpec`, `FeatureRecord` and count values,
and its fallback policy can fill a missing value with defaults. A vector has no counts, and a zero
vector would be a value that the model never produced.

## Decision

- **A parallel path.** `EmbeddingServer` and `RedisEmbeddingReader` stand beside `FeatureServer`
  and `RedisServingReader`. The feature path and its measurements stay as they are.
- **One round trip.** A request asks its reader once for all pairs of entity and embedding. The
  Redis reader makes one `MGET` over the keys of `RedisEmbeddingStore` in the same namespace.
- **Status.** The four statuses and the freshness rule of ADR-016 apply. An absent key is
  `missing`. A vector older than `freshness_slo`, or from after the reference time, is `stale` and
  keeps its vector. A reader that raises turns every entry into `backend_error`, and the message
  is not returned. A payload that does not decode, or that belongs to another entity, fails only
  its own entry.
- **No fallback.** An embedding spec has no fallback policy. A missing vector stays missing.
- **Entry.** An entry holds the vector, the model version, the observation time, the age and the
  freshness. It holds no `published_at` and no `defaulted` flag.
- **Request.** An entity names the key of the spec. The limits of the feature service apply: 1 to
  50 embeddings and 1 to 100 entities. A request that is malformed is refused before the reader
  is asked.

## Consequences

- The statuses of both paths are written twice. The two functions are small, and a change of one
  must be made in the other. A test in each path pins the rule.
- Not built: the asynchronous read, the HTTP endpoint, the metrics of the service for
  embeddings, the Cassandra reader and similarity search. Embeddings stay planned in STATUS.md
  until the service answers a request over HTTP.
