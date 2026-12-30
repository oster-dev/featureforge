# Runbook: embedding service, backend errors, stale entries and slow lookups

Alerts: `EmbeddingServiceBackendErrors` (critical), `EmbeddingServiceStaleEntries` (warning),
`EmbeddingServiceLatencyHigh` (warning), `EmbeddingServiceMissingEntries` (warning).

They read the embedding metrics of the endpoint `POST /v1/embeddings/lookup` (ADR-028). The
`FeatureService*` alerts read other metrics and stay silent for it.

## Symptom

More than 1 percent of the embedding entries come back as `backend_error`, more than 10 percent
come back as `stale`, or the p99 of the embedding lookup duration is above 50 ms for five minutes.

## First checks

```bash
curl -s http://127.0.0.1:8080/metrics | grep featureforge_embedding_entries_total
curl -s http://127.0.0.1:8080/metrics | grep featureforge_embedding_lookup_duration_seconds
docker stats --no-stream
docker compose ps redis
docker compose exec redis redis-cli ping
docker compose --profile materializer ps embedding-materializer
docker compose --profile materializer logs --tail 50 embedding-materializer
```

When the feature specs name Cassandra, the endpoint reads Cassandra (ADR-033). Check the node instead
of Redis:

```bash
docker compose --profile cassandra ps cassandra
docker compose --profile cassandra exec cassandra cqlsh -e "SELECT now() FROM system.local"
```

The embedding materializer writes Redis only. On Cassandra the vectors come from the process that
writes through `CassandraEmbeddingStore`, so look there for stale entries. The numbers on this page
were measured with Redis.

## What it means

| Alert | Pattern | Likely cause |
|---|---|---|
| `EmbeddingServiceBackendErrors` | Every entry is a `backend_error` | The store of the embeddings (Redis or Cassandra) is down or unreachable. Follow [feature-service-backend-errors.md](feature-service-backend-errors.md) |
| `EmbeddingServiceBackendErrors` | Every entry is a `backend_error` and `redis-cli ping` answers `PONG` | The reader raises for another reason. Read the log of the service (`docker compose logs feature-service --tail 100`) |
| `EmbeddingServiceStaleEntries` | The embedding materializer is not running or its lag grows | The vectors are older than the `freshness_slo` of the spec (24 h for `user_embedding`). See [stream-process-stopped.md](stream-process-stopped.md) and [stream-command-stalled.md](stream-command-stalled.md) |
| `EmbeddingServiceStaleEntries` | The materializer runs and its lag is zero | No new vectors reach the topic, or their observation time lies after the reference time. Look at the job that writes `user-embeddings.validated.v1` |
| `EmbeddingServiceLatencyHigh` | The CPU of the service is near one core | The process is saturated. One process saturated at about 5,700 requests per second with 8 numbers per vector, about 2,040 with 128 and about 470 with 768 ([benchmarks-embeddings.md](../benchmarks-embeddings.md)) |
| `EmbeddingServiceLatencyHigh` | The CPU of the service is low and the lookup duration is high | The Redis store is slow. Look at `docker compose exec redis redis-cli slowlog get 10` and [store-slow.md](store-slow.md) |

The alert compares the p99 of the lookup duration with 50 ms, the default budget (`--budget-ms`) and the socket timeout of one Redis operation. Past the saturation point the service keeps answering with status 200 and fails entries with a `TimeoutError`. In the drill at 768 numbers and 500 requests per second 4.4 percent of the entries failed, and `EmbeddingServiceBackendErrors` fired after 180.9 s, `EmbeddingServiceLatencyHigh` after 320.2 s (pending after 15.7 s, then 5 minutes of `for`) and `FeatureServiceEventLoopLate` after 341.6 s ([drill](../drills/embedding-endpoint.md)). How a saturated process shows depends on the number of requests in flight. With 8 numbers per vector at 6,000 requests per second and at most 128 in flight the p99 stayed at 48 ms and no alert became pending. With up to 600 in flight the p99 rose to 250 ms or more, the rate fell from 5,437 to 4,732 requests per second, and only `EmbeddingServiceLatencyHigh` fired, after 313.7 s, while 0.007 percent of the entries failed. More connections of the callers made it worse, so limit them first. A larger Redis pool does not help: 200 connections instead of 40 raised the rate by 8 to 15 percent and more than doubled the failed entries.

A vector that nobody refreshes for 48 hours expires from Redis (`online.ttl`) and the entry turns
`missing`. A long stop of the materializer therefore ends in `missing` and not in `stale`, and
`EmbeddingServiceMissingEntries` reports it when more than half of the entries are `missing` for
ten minutes. Requests for entities without any vector count too.

## What to do

1. Bring the store or the embedding materializer back
   (`docker compose --profile materializer up -d embedding-materializer`). It resumes at its
   committed offset.
2. Confirm that the share of `backend_error` or `stale`, or the p99 of the lookup duration, falls in Prometheus and the alert resolves.
3. For `EmbeddingServiceLatencyHigh` caused by saturation, reduce the load or find the client that sends it. There is one process and no scale-out yet.

## What not to do

Never write vectors into the store by hand and never lower the checks of the record parser to make a
record pass.

## Evidence

The alerts are shown by the `promtool` unit tests in `docker/prometheus/alerts_test.yml`. A drill stopped Redis under load: `EmbeddingServiceBackendErrors` was pending 30.6 to 30.7 s after the stop, fired after 146.4 to 151.3 s and resolved 132.0 to 137.1 s after the start ([drill](../drills/embedding-endpoint.md)).

The limits behind `EmbeddingServiceLatencyHigh` are measured in
[benchmarks-embeddings.md](../benchmarks-embeddings.md).

The similarity search has its own alert and runbook:
[embedding-search-slow.md](embedding-search-slow.md).
