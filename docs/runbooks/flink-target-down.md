# Runbook: a Flink target is down or its job is not healthy

Alerts: `FlinkTargetDown` (critical), `FlinkNoRunningJob` (critical), `FlinkJobRestarting` (warning),
`FlinkCheckpointsFailing` (warning).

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
3. After a restart of the TaskManager, check `curl -s http://127.0.0.1:8081/jobs/overview`. The
   job resumes on its own from its checkpoint. After a restart of the JobManager nothing runs,
   because the stack has no HA service. Submit the job again from its checkpoint, see below.

## After the loss of the JobManager

The checkpoints of the job are on the volume `flink-savepoints`, so they survive the JobManager. The
job does not continue on its own. Find the newest finished checkpoint, which has a `_metadata` file:

```bash
docker compose exec -T jobmanager sh -c 'ls -t $(find /opt/flink/savepoints/checkpoints -name _metadata) | head -5'
```

The directory above `chk-N` is the ID of the lost job. If several jobs ran, take the one of the job
that was lost. Then submit the job again with the command that started it and add the path of the
checkpoint after `run`:

```bash
docker compose exec -T jobmanager /opt/flink/bin/flink run --detached -s file:/opt/flink/savepoints/checkpoints/<job-id>/chk-<n> ...
```

Check that the new job restored it:

```bash
curl -s http://127.0.0.1:8081/jobs/<new-job-id>/checkpoints | grep -o '"restored":[^}]*'
```

A job that is submitted without `-s` starts with empty state. It counts events again and forgets
which events it has seen. The drill [jobmanager-loss.md](../drills/jobmanager-loss.md) shows this path.

## The job alerts

The targets are up and the job is not healthy. Look at
`curl -s http://127.0.0.1:8081/jobs/overview` and the log of the TaskManager for the exception.

- `FlinkNoRunningJob`: a job ran within the last day and none runs now. If it failed, fix the cause
  and submit it again from its newest checkpoint as described above. If it was cancelled on
  purpose, the alert ends one day after the last running job.
- `FlinkJobRestarting`: the job fails and restarts. It may report as running between two attempts
  and make no progress. A record that always fails or a store that is down are usual causes.
- `FlinkCheckpointsFailing`: check the space and the permissions of the volume `flink-savepoints`
  and the duration of the checkpoints at
  `http://127.0.0.1:8081/jobs/<job-id>/checkpoints`.

## What not to do

Do not delete the checkpoint or the savepoint directory to get a clean start. A job that restarts
from them keeps its state.

## See also

[feature-service-stale-entries.md](feature-service-stale-entries.md)
