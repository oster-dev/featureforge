# ADR-028: The embedding endpoint of the service

Status: Accepted

## Context

ADR-027 gave embeddings a read path with a status per vector, as a library. The serving service
answers features over HTTP (ADR-016), with metrics and a readiness check. Embeddings should reach
a client through the same process, without a change to the feature path that the measurements
of ADR-016 describe.

## Decision

- **Endpoint.** `POST /v1/embeddings/lookup` takes `embeddings` (name and optional version),
  `entities` (maps from the key of the spec to a value) and an optional `reference_time`. It
  answers with the entries of ADR-027. The route exists only when the app is built with an
  `EmbeddingServer`. A request that is malformed answers 422. A backend failure answers 200 with
  `backend_error` entries, as for features. There is no fail policy and no 503 for a lookup.
- **Read path.** `RedisEmbeddingReader` takes an optional asynchronous client. With it the
  service reads on the event loop and otherwise in a worker thread, like the feature path.
- **Metrics.** Embeddings have counters of their own, `featureforge_embedding_entries_total` by
  backend and status, `featureforge_embedding_requests_total` by outcome and a duration
  histogram. The counters of the feature path do not include them.
- **Readiness.** `/readyz` is ready only when the feature server and the embedding server both
  answer a ping.
- **Start.** `featureforge-serve --embeddings-dir <dir>` serves the embedding specs of a
  directory. The option is refused unless the online store of the feature specs is Redis.
- **Pool.** A lookup waits without a limit for one of 40 connections to Redis, and `--redis-pool-size <n>` changes the number. A pool of 200 did not shorten the wait of an overloaded process, see the [drill](../drills/embedding-endpoint.md).

## Consequences

- The endpoint is Redis only. A Cassandra reader for embeddings is not built.
- The latency of the embedding endpoint is not measured. The numbers of ADR-016 describe the
  feature path and say nothing about it. A vector of 768 floats is a larger answer than a few
  counts.
- A new set of series appears on `/metrics` of every service, with the value zero when no
  embedding server runs.
- Not built: the Cassandra reader, the offline table, similarity search and an alert rule for
  embeddings.
