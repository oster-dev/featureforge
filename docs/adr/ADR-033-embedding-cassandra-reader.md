# ADR-033: The Cassandra reader for embeddings

Status: Accepted

## Context

ADR-026 gave embeddings a Cassandra store. The serving core (ADR-027) and the endpoint
(ADR-028) read from Redis only, and a service whose feature specs name Cassandra refused
`--embeddings-dir`. The feature path already reads Cassandra with one query per entity
partition (ADR-016).

## Decision

- **Reader.** `CassandraEmbeddingReader` reads the rows that `CassandraEmbeddingStore` writes
  (ADR-026). One query per entity partition asks for the key prefixes of all requested
  embeddings of that entity with `feature IN ?`. The queries of a request run concurrently and
  the request waits for all of them. A query that fails raises, and the server turns every entry
  of the request into `backend_error` (ADR-027). A payload that does not decode, or that belongs
  to another entity, fails only its own entry.
- **Decoding.** `decode_embedding_read` holds the rule for both readers. The Redis reader calls
  it instead of its own copy.
- **Budget and consistency.** `--budget-ms` is the client-side timeout of each query. The reads
  use LOCAL_QUORUM. The statement is prepared when the reader is built, so a missing keyspace or
  table fails at the start of the service.
- **No asynchronous read.** The endpoint runs the reader in a worker thread, like the feature
  reader.
- **Start.** When the feature specs name Cassandra, `--embeddings-dir` serves the embedding specs
  of the directory through the same session and keyspace, and a spec that names another store is
  refused. The embeddings follow the store of the features. Features on Redis with embeddings on
  Cassandra, or the reverse, is not supported. `--embeddings-index` is refused with Cassandra,
  because the index loads its vectors from Redis.
- **CI.** The module `test_embedding_serving_cassandra` runs in the Cassandra job, and the job
  fails when the module is missing from the report.

This replaces two statements of ADR-028: the endpoint is no longer Redis only, and `--embeddings-dir`
is no longer refused for Cassandra.

## Consequences

- The latency of the endpoint on Cassandra is measured in the
  [Cassandra section of the benchmarks](../benchmarks-embeddings.md#cassandra). The highest rate with a
  p99 up to 25 ms is 1,500 req/s with dimension 8 (Redis: 4,000), 1,000 req/s with dimension 128 (Redis:
  1,000) and 200 req/s with dimension 768 (Redis: 300). Rarely a query exceeds the budget of 50 ms and
  fails the five entries of its request with `backend_error`. The memory of the endpoint is not measured.
- The materializer still writes Redis only (ADR-030). A vector reaches Cassandra through
  `CassandraEmbeddingStore`, not through the stream.
- Not built: a Cassandra target of the materializer, similarity search on Cassandra and a drill
  for the endpoint with Cassandra stopped.
- Tests: eleven unit tests with a fake session, two tests of the start of the service and seven
  integration tests against Cassandra.
