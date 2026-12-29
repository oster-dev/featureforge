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
  product, in float32, and the top k (1 to 1,000) come back in descending score. Equal scores are
  ordered by entity value, also at the edge of k. The index keeps the rank of each entity value for
  that: the vectors above the score of the k-th place are taken, the missing ones are picked among
  the vectors at that score by rank, and only the k hits are sorted. A vector without direction is
  never a cosine hit.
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
  at a past time and a refresh of the index.

## Consequences

- On one laptop, one query at a time in the process, the p99 of the exact search stays under the
  50 ms of the lookup budget up to 4,000,000 vectors (35.0 ms with 8 numbers, 41.9 ms with 128).
  It exceeds 50 ms at 6,000,000 vectors with 128 numbers (61.7 ms) and at 8,000,000 with 8
  numbers (69.1 ms). The time grows linearly, about 6.7 ms per million vectors with 8 numbers and
  8.1 ms with 128 ([report](../benchmarks-embeddings.md#similarity-search)).
- The index takes `4 x numbers + 4` bytes per vector, 492 MB for 1,000,000 vectors with 128
  numbers. The entity values come on top, about 70 bytes each as Python strings. In the
  benchmark, which generates the matrix, normalizes it and copies it into the index, the peak is
  2.7 to 3.7 times the index from 1,000,000 vectors on. Sorting the entity values adds 0.1 to
  0.6 s per 1,000,000 vectors to the build (0.58 s for 1,000,000 shuffled values, 2.7 s for
  4,000,000). A service with 4,000,000 vectors of 8 numbers held 1,110 MB after its start, 77 MB
  without the index and 1,411 MB with the first layout of the index. About half of it was
  probably memory that the load frees and that stays resident on this laptop. This was not
  measured on Linux, and the peak of the load from Redis alone was not measured.
- The first version sorted every vector at the score of the k-th place in Python. A query over
  1,000,000 identical vectors with 128 numbers took 134.7 ms, 16 times the time for random
  vectors, and grew with the number of tied vectors. With the rows in the order of the entity
  values the same query takes 6.1 ms at p50 and 6.6 ms at p99 (6.6 and 7.0 ms with the rank table
  of the first fix), as long as random vectors.
- Redis and the start reach their limits before the search does. A vector with 128 numbers takes
  about 3.0 KB as JSON in Redis, and the load takes about 50 microseconds per vector, so 100,000
  vectors load in 5.1 s. With 8 numbers it takes 9 microseconds per vector. These loads were
  measured before the entity values were sorted at the build.
- An approximate index becomes the next step when a version holds more than about 4,000,000
  vectors, which is the largest size with a p99 under 50 ms here, or when the start time or the
  memory of Redis stops first.
- Concurrent searches were measured with 1,000,000 vectors of 8 numbers and lookups at 1,000
  requests per second ([report](../benchmarks-embeddings.md#concurrent-searches)). Up to 4
  searches at the same time did not change the p99 of the lookup measurably. 16 searches, which
  used 10.4 of the 14 cores, raised it from 5.3 ms to 13.5 ms, still under 25 ms, and the event
  loop never lagged over 50 ms. No limit on concurrent searches applied up to 16.
- The service started with the flag after 10.1 s and held 399 MB for that index.
- Not measured: concurrent searches with 128 numbers or with more than 1,000,000 vectors, and
  more than one service process.
- `EmbeddingSearchLatencyHigh` reads the duration of the search (p99 above 50 ms for 5 minutes) and
  has a runbook, a `promtool` test and a drill ([report](../drills/embedding-search-overload.md)): with
  16 clients on 4,000,000 vectors the alert went pending after 30 s and firing after 330 s. The lookup
  alerts read only the lookup histogram.
- The index is a snapshot of the start of the service. A restart refreshes it, and the runbook
  names the age of the index and the 48 hours after which the lookup no longer has a vector that
  the index still returns. No alert reads the age, because every service that runs longer than a
  day would fire it.
