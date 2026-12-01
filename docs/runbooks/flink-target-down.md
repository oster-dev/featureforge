# Runbook: a Flink target is down

Alert: `FlinkTargetDown` (critical).

## Symptom

Prometheus cannot scrape the JobManager or the TaskManager for two minutes. The target shows as
down at [http://127.0.0.1:9090/targets](http://127.0.0.1:9090/targets).

## What it means

Either the container is not running, or it runs without the Prometheus reporter on port 9249.
While the JobManager is gone no job runs. While the TaskManager is gone a running job has no slot
and makes no progress. The streaming data then ages in Kafka, and the serving alert
`FeatureServiceStaleEntries` follows after a while.

## First checks

```bash
docker compose ps jobmanager taskmanager
docker compose logs jobmanager --tail 100
docker compose logs taskmanager --tail 100
docker compose exec jobmanager curl -s http://localhost:9249/metrics | grep -c '^flink'
curl -s http://127.0.0.1:8081/overview
```

A count of zero from the metrics call, with a running container, means that the reporter is not
loaded. Check `metrics.reporters: prom` in `FLINK_PROPERTIES` of both services in
`docker-compose.yml`. The image build fails when the plugin is missing from the base image.

## What to do

1. If a container stopped, read its log for the reason, then run
   `docker compose up -d jobmanager taskmanager`.
2. If the reporter is not loaded, restore the properties and run
   `docker compose up -d --build jobmanager taskmanager`.
3. After the restart, check `curl -s http://127.0.0.1:8081/jobs/overview`. Submit the job again if
   it did not recover from its checkpoint.

## What not to do

Do not delete the checkpoint or the savepoint directory to get a clean start. A job that restarts
from them keeps its state.

## See also

[feature-service-stale-entries.md](feature-service-stale-entries.md)
