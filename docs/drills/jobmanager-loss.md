# Drill: loss of the Flink JobManager

The JobManager is killed while the generic job runs. The drill shows what survives and what does not.
Run it alone, because it kills the shared JobManager. Start the stack first: `docker compose up -d`.

Test: `test_generic_job_is_resubmitted_from_a_retained_checkpoint_after_the_jobmanager_is_lost` in
`tests/integration/test_generic_job_checkpoint_recovery.py`. Local development machine, Docker
Compose, Flink 1.20.3, one JobManager and one TaskManager.

## Setup

The cluster writes its checkpoints to the volume `flink-savepoints` (`state.checkpoints.dir`) and keeps
them when a job ends (`RETAIN_ON_CANCELLATION`). Without a directory Flink keeps the checkpoints in the
memory of the JobManager, so the loss of the JobManager would take them along.

## What the drill does

1. It starts the job, publishes an event and waits for the output and a checkpoint after it.
2. It reads the path of that checkpoint from the REST interface and kills the JobManager.
3. While the JobManager is down it publishes a redelivery of the first event, a correction in the same
   window and an event of another user.
4. It starts the JobManager again and checks that no job runs.
5. It submits the job again with `-s <path of the checkpoint>` and waits for the restore.

## Expected

There is no HA service, so the job does not continue on its own. It has to be submitted again, and
then it resumes from the retained checkpoint and from the committed Kafka offsets. The redelivery must
not count, and the correction must count once.

## Result

| Measure | Value |
|---|---|
| Retained checkpoint | `chk-1` under `/opt/flink/savepoints/checkpoints/<job>` |
| A job running after the restart of the JobManager | none |
| Restored checkpoint | 1, reported with `is_savepoint: true` because the path was given with `-s` |
| Time from the kill to the running job | 45.7 s |
| Count of the noon window after redelivery and correction | 2 |
| Late events | none |

The count of 2 means the state of the dedupe and the window survived. A 3 would mean the dedupe state
was lost. The events published while the JobManager was down were read after the resubmission, and
none was lost or counted twice.

## What it shows

- With the JobManager gone, no job runs, and the generic job resumes only after it is submitted again from the retained checkpoint.
- The state of the dedupe and of the window survives the loss: the redelivered event does not count, and the late correction counts once (count of 2).
- The events published while the JobManager was down are read after the resubmission, none is lost and none is counted twice.

## What it does not show

- An automatic continuation. That needs a HA service (ZooKeeper or Kubernetes), which the Compose
  stack does not have.
- Anything under load or with a large state. The state is one event and the retained checkpoint is the
  first one of the job.
- The 45.7 s as a recovery time of a production cluster. It includes the restart of the container, its
  health check and the submission by the test.
- A crash during the write of a checkpoint. A checkpoint that was not finished has no `_metadata` file,
  and the drill resumes from a finished one.

Retained checkpoints stay on the volume after the job ends. The drill removes its own. `docker compose
down -v` removes all of them.

## Run it

```bash
python -m pytest tests/integration/test_generic_job_checkpoint_recovery.py \
  -m integration -k jobmanager -s
```
