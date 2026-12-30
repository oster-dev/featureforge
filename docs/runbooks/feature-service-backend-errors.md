# Runbook: backend errors and failing requests

Alerts: `FeatureServiceBackendErrors` (critical), `FeatureServiceRequestsFailing` (critical),
`FeatureServiceInternalErrors` (warning).

## Symptom

More than 1 percent of the entries come back as `backend_error`, or requests answer 503 because a
feature has the fallback policy `fail`.

## First checks

```bash
curl -s http://127.0.0.1:8080/readyz
curl -s http://127.0.0.1:8080/metrics | grep featureforge_lookup_entries_total
docker compose logs feature-service --tail 100
docker compose ps redis
docker compose exec redis redis-cli ping
```

For Cassandra:

```bash
docker compose --profile cassandra ps cassandra
docker compose exec cassandra cqlsh -e 'DESCRIBE CLUSTER'
```

## What it means

A `backend_error` is a timeout, a connection error or a record that fails validation. The budget is
50 ms as a socket timeout per store operation. A Redis lookup also ends at its deadline
(`--deadline-ms`, default the budget), which includes the wait for a connection. The metric
`featureforge_backend_errors_total` counts the entries by `error_type`, and the log of the service
holds the traceback, at most once per 10 seconds for each kind of failure.

| Pattern | Likely cause |
|---|---|
| Every entry is a `backend_error` | The store is down or unreachable |
| Every entry is a `backend_error` and `redis-cli ping` answers `LOADING` | Redis restarted and loads its append-only file. Wait. It took about 7 s in the [drill](../drills/redis-outage-under-load.md) |
| Every entry is a `backend_error` with `error_type` `NoHostAvailable` and Cassandra answers again | The driver of the service retries every 1 s to 5 s. In the [drill](../drills/cassandra-outage-under-load.md) the entries were `ok` again 16 s to 18 s after Cassandra had started, after outages of 180 s and 280 s. Wait about 20 s. A restart of the service was not drilled |
| A few entries, always the same entity | A corrupt record. It fails only its own entry |
| Bursts under high load | Timeouts. They also occur well below saturation and the cause is open, see [feature-service-slow.md](feature-service-slow.md) |

`FeatureServiceRequestsFailing` fires when a feature with the policy `fail` has a `backend_error`.
The fallback policy is part of the spec (`online.fallback`: `omit`, `default_value` or `fail`).

The alert is late in both directions. In the [drill](../drills/redis-outage-under-load.md) it fired 126 s to 137 s after Redis stopped and resolved 127 s to 138 s after it was back, because the rule uses a rate window of 2 minutes. With Cassandra it fired 131 s to 141 s after the stop and resolved 118 s to 132 s after the entries were `ok` again, see [the Cassandra drill](../drills/cassandra-outage-under-load.md).

## Internal errors

`FeatureServiceInternalErrors` fires when requests end in an unhandled error and answer 500
(`featureforge_internal_errors_total`). This is a defect of the service and not a state of the
store. Read the traceback in `docker compose logs feature-service`, keep the request that caused
it if you can, and roll back the service if it started with a release.

## What to do

1. Bring the store back (`docker compose up -d redis`, or the Cassandra node).
2. For a corrupt record, find the upstream producer and fix or replay it.
3. Confirm that the share of `backend_error` falls in Prometheus and the alert resolves.

## What not to do

Never edit Redis by hand and never weaken the record validation to make an entry pass.

## Evidence

`tests/integration/test_feature_service_faults.py` and the drills [redis-outage-under-load.md](../drills/redis-outage-under-load.md) and [cassandra-outage-under-load.md](../drills/cassandra-outage-under-load.md). Known timeout bursts under load are listed in
[STATUS.md](../../STATUS.md) under Known gaps.
