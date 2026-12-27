# ADR-032: Similarity search over the vectors of an embedding

Status: Accepted

## Context

ADR-028 answers a request by entity: the service reads the vector of each named entity from
Redis. There was no way to ask which vectors lie nearest to a given vector. Three ways were open:
a Cassandra reader for embeddings, an approximate index, or an exact search over all vectors of
one version. A search needs the vectors of one version in one place, and Redis holds them as one
JSON value per entity (ADR-025).

## Decision

- **Exact search.** Every vector of one version of one embedding is scored by cosine or dot
  product, in float32, and the top k (1 to 1000) come back in descending score. Equal scores are
  ordered by entity value, also at the edge of k. A vector without direction is never a cosine hit.
- **An index in memory.** With `--embeddings-index` the service reads the vectors of every
  embedding spec from Redis before it serves (`SCAN` on the key prefix of the store and `MGET` in
  batches of 1,000) and holds them as one matrix. A key that expired since the scan is left out.
  A payload that does not decode, or that names another entity than its key, is counted in
  `skipped_records`. A version with more vectors than `--index-max-vectors` (default 1,000,000)
  stops the start, and nothing is cut silently.
- **A snapshot.** The index is not refreshed while the service runs. Every answer states the size
  of the index, the time it was built, its age and the number of skipped records.
- **Endpoint.** `POST /v1/embeddings/search` takes an `embedding` (name and optional version),
  a `query` with exactly one of `vector` and `entity` (the vector of that entity is left out of
  its hits), `k` (default 10, at most 1,000), `metric` (default `cosine`) and an optional
  `reference_time`. A refused request answers 422 with a reason. The search runs in the thread
  pool.
- **Metrics.** `featureforge_embedding_search_duration_seconds`,
  `featureforge_embedding_search_requests_total{outcome}`,
  `featureforge_embedding_index_vectors` and
  `featureforge_embedding_index_built_timestamp_seconds`.
- **Not decided here.** A Cassandra reader for embeddings, an approximate index, filters, a search
  at a past time and a refresh of the index. There is no alert and no runbook for the search.

## Consequences

- On one laptop, one query at a time in the process, the p99 of the exact search stays under the
  50 ms of the lookup budget up to 4,000,000 vectors (36.6 ms with 8 numbers, 44.7 ms with 128).
  It exceeds 50 ms at 6,000,000 vectors with 128 numbers (61.2 ms) and at 8,000,000 with 8
  numbers (69.6 ms). The time grows linearly, about 6.7 ms per million vectors with 8 numbers and
  8.2 ms with 128 ([report](../benchmarks-embeddings.md#similarity-search)).
- The index takes `4 x numbers + 4` bytes per vector, 492 MB for 1,000,000 vectors with 128
  numbers. In the benchmark, which generates the matrix, normalizes it and copies it into the
  index, the peak is about three times that from 1,000,000 vectors on. The peak of the load
  from Redis alone was not measured.
- Redis and the start reach their limits before the search does. A vector with 128 numbers takes
  about 3.0 KB as JSON in Redis, and the load takes about 50 microseconds per vector, so 100,000
  vectors load in 5.1 s. With 8 numbers it takes 9 microseconds per vector.
- An approximate index becomes the next step when a version holds more than about 4,000,000
  vectors, which is the largest size with a p99 under 50 ms here, or when the start time or the
  memory of Redis stops first.
- Not measured: concurrent searches, their effect on the lookup and on the event loop, and a start
  of the service with the flag. The latency alert reads the lookup histogram only, so a slow
  search raises no alert.
