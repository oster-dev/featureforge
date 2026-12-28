# Runbook: embedding search, slow searches and an old index

Alert: `EmbeddingSearchLatencyHigh` (warning).

It reads `featureforge_embedding_search_duration_seconds` of the endpoint
`POST /v1/embeddings/search` (ADR-032). The lookup alerts of
[embedding-service.md](embedding-service.md) read other metrics and stay silent for it.

## Symptom

The p99 of the search duration is above 50 ms for five minutes. The histogram measures the time
inside one search, so a client sees more: with 16 concurrent searches the median inside was
13.6 ms and the median at the client 17.5 ms.

## First checks

```bash
curl -s http://127.0.0.1:8080/metrics | grep featureforge_embedding_search
curl -s http://127.0.0.1:8080/metrics | grep featureforge_embedding_index_vectors
curl -s http://127.0.0.1:8080/metrics | grep featureforge_embedding_index_built_timestamp_seconds
docker stats --no-stream
```

The age of the index in seconds is `time() - featureforge_embedding_index_built_timestamp_seconds` in Prometheus.

## What it means

| Pattern | Likely cause |
|---|---|
| `featureforge_embedding_index_vectors` is above 4,000,000 | The exact search reads every vector, so its time grows with their number. The p99 stayed under 50 ms up to 4,000,000 vectors and was 62.1 ms at 6,000,000 vectors with 128 numbers. |
| The CPU of the service is several cores and `featureforge_embedding_search_requests_total` grows fast | One search uses about one core. 16 concurrent searches used 10.4 of 14 cores and raised the p99 of the lookup from 5.3 to 13.5 ms. The service sets no limit, so find the client that sends them. |
| `EmbeddingServiceLatencyHigh` fires as well | The searches take the cores of the lookup. Reduce the search load first. |
| The index is small, the load is low and the CPU of the service is low | Something else on the host takes the cores. Look at `docker stats` and the host. |

## The index and its refresh

The index is a snapshot of Redis at the start of the service. It is not refreshed while the
service runs. A vector that nobody refreshes expires from Redis after 48 hours (`online.ttl`), and
the lookup then answers `missing`, while the index still returns the vector. No alert reads the age
of the index, because every service that runs longer than a day would fire it. Restart the service
to refresh the index, at the latest every 48 hours while new vectors arrive.

The service answers only after the index is loaded: 10.1 s for 1,000,000 vectors with 8 numbers,
and 5.1 s for 100,000 vectors with 128 numbers in an earlier run.

## What to do

1. Read the number of vectors and the CPU of the service with the first checks.
2. If the load causes it, find the client that sends the searches and reduce them. There is one
   process and no limit on concurrent searches yet.
3. If the index is too large, reduce the number of vectors. There is no approximate index.
4. To refresh an old index, restart the service. Afterwards `featureforge_embedding_index_vectors` and `featureforge_embedding_index_built_timestamp_seconds` show the new
   index, the p99 falls and the alert resolves.

## What not to do

Do not restart the service in a peak to clear a slow search: the start takes the whole service,
including the lookup, out of service for the length of the load. Do not raise the threshold of the
alert before the cause is known.

## Evidence

The alert is shown by the `promtool` unit tests in `docker/prometheus/alerts_test.yml`: it fires
when the p99 lies between 50 and 100 ms, stays silent when every search is under 25 ms and stays
silent without any search. The limits behind it are measured in
[benchmarks-embeddings.md](../benchmarks-embeddings.md#similarity-search) and
[benchmarks-embeddings.md](../benchmarks-embeddings.md#concurrent-searches). A drill overloaded
the search with 16 clients on 4,000,000 vectors: the alert went pending after 30 s,
firing after 330 s and inactive 317 s after the load ended
([embedding-search-overload.md](../drills/embedding-search-overload.md)).
