# Runbook: embedding service, backend errors and stale entries

Alerts: `EmbeddingServiceBackendErrors` (critical), `EmbeddingServiceStaleEntries` (warning).

They read the embedding metrics of the endpoint `POST /v1/embeddings/lookup` (ADR-028). The
`FeatureService*` alerts read other metrics and stay silent for it.

## Symptom

More than 1 percent of the embedding entries come back as `backend_error`, or more than 10 percent
come back as `stale`.

## First checks

```bash
curl -s http://127.0.0.1:8080/metrics | grep featureforge_embedding_entries_total
docker compose ps redis
docker compose exec redis redis-cli ping
docker compose --profile materializer ps embedding-materializer
docker compose --profile materializer logs --tail 50 embedding-materializer
```

## What it means

| Alert | Pattern | Likely cause |
|---|---|---|
| `EmbeddingServiceBackendErrors` | Every entry is a `backend_error` | The Redis store of the embeddings is down or unreachable. Follow [feature-service-backend-errors.md](feature-service-backend-errors.md) |
| `EmbeddingServiceBackendErrors` | Every entry is a `backend_error` and `redis-cli ping` answers `PONG` | The reader raises for another reason. Read the log of the service (`docker compose logs feature-service --tail 100`) |
| `EmbeddingServiceStaleEntries` | The embedding materializer is not running or its lag grows | The vectors are older than the `freshness_slo` of the spec (24 h for `user_embedding`). See [stream-process-stopped.md](stream-process-stopped.md) and [stream-command-stalled.md](stream-command-stalled.md) |
| `EmbeddingServiceStaleEntries` | The materializer runs and its lag is zero | No new vectors reach the topic, or their observation time lies after the reference time. Look at the job that writes `user-embeddings.validated.v1` |

A vector that nobody refreshes for 48 hours expires from Redis (`online.ttl`) and the entry turns
`missing`. A long stop of the materializer therefore ends in `missing` and not in `stale`, and
neither alert fires for `missing`.

## What to do

1. Bring the store or the embedding materializer back
   (`docker compose --profile materializer up -d embedding-materializer`). It resumes at its
   committed offset.
2. Confirm that the share of `backend_error` or `stale` falls in Prometheus and the alert resolves.

## What not to do

Never write vectors into Redis by hand and never lower the checks of the record parser to make a
record pass.

## Evidence

The alerts are shown by the `promtool` unit tests in `docker/prometheus/alerts_test.yml`. No
recovery drill ran for the embedding endpoint, so the time between a fault and the alert is not
measured.
