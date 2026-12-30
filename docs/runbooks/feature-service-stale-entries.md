# Runbook: many stale or missing entries

Alerts: `FeatureServiceStaleEntries` (warning), `FeatureServiceMissingEntries` (warning).

## Symptom

More than 10 percent of the entries are `stale` for ten minutes, or more than half of the
entries are `missing` for ten minutes.

## What it means

A value is `stale` when it is older than the freshness SLO of its spec, or when its observation time
lies in the future. The service still returns the value with its age, so the caller decides. An
expired key is `missing`, not `stale`. A pipeline that stays down therefore first raises the stale
alert and later, when the keys pass their TTL, the missing alert. The stale alert ending does not
mean that the pipeline is back. Requests for entities without any history are `missing` too, so
check what the caller asks for.

## First checks

Is the computation running?

```bash
curl -s http://127.0.0.1:8081/overview
curl -s http://127.0.0.1:8081/jobs/overview
docker compose logs jobmanager --tail 100
docker compose logs taskmanager --tail 100
```

Is the feature topic moving? The materializer is a command, not a Compose service, so check that it
runs.

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --all-groups
grep -n freshness feature_repo/specs/*.yaml
```

## What to do

1. If the Flink job is not running, submit it again. If the TaskManager is missing, run
   `docker compose up -d taskmanager`.
2. If the consumer group lags, start or restart the materializer for the spec.
3. If the source stopped sending events, the values only age. Fix the source.

## What not to do

Never write a value into Redis by hand and never raise the freshness SLO to silence the alert.

## See also

For the batch path see [stale-features.md](stale-features.md).
