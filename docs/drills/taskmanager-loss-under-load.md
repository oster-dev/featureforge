# Drill: loss of the Flink TaskManager under load

The TaskManager is killed while events arrive at a constant rate. The drill shows how long the job needs
to run again, and whether any event is lost or counted twice. Run it alone, because it kills the shared
TaskManager. Start the stack first: `docker compose up -d`.

Script: `scripts/drill_taskmanager_loss.py`. Local development machine, Docker Compose, Flink 1.20.3,
one JobManager and one TaskManager with two slots, parallelism 1.

## Setup

The cluster takes a checkpoint every 10 seconds and keeps the checkpoints on the volume
`flink-savepoints`. The restart strategy is `fixed-delay` with 30 attempts and a delay of 3 seconds. The
job is the generic job for `user_play_count_1h`: a window of one hour that moves every minute, and the
start of the window is excluded.

## What the drill does

1. It creates three topics and starts the job with its own consumer group.
2. It sends 600 events in 60 seconds (10 per second) for 5 users to one partition. The event times lie
   between 11:00:01 and 11:59:59 on one day.
3. At second 20 it kills the TaskManager container (`docker compose kill`), and at second 35 it starts it
   again.
4. A sampler reads the job state, the number of finished checkpoints and the committed offsets of the
   job once per second.
5. After the load it sends every seventh event again (86 events) and one event at 12:11 that closes the
   window.
6. It reads the feature topic and takes the highest count per user. The count must equal the number of
   events sent for that user. The late topic must stay empty, and the input topic must hold every record
   that was sent.

## Expected

The job fails when the TaskManager is gone, restarts by itself and resumes from the last finished
checkpoint and the committed Kafka offsets. The events sent in the meantime are read afterwards. No
event is lost, and the redelivered events do not count.

## Result

| Run | Restored checkpoint | Job seen not running after the kill | Kill to running job | Highest lag | Count complete after |
|---|---|---|---|---|---|
| No kill (control) | none | none | none | 182 | 0.9 s |
| Kill 1 | 2 | 28.7 s | 31.8 s | 391 | 3.3 s |
| Kill 2 | 2 | 22.6 s | 25.6 s | 310 | 3.3 s |
| Kill 3 | 2 | 22.6 s | 25.7 s | 322 | 0.9 s |

In every run each user reached the number of events sent (120), the late topic stayed empty and the
input topic held all 687 records. The lag is the distance to the last committed offset. Flink commits
offsets with a checkpoint, so the lag grows between two checkpoints even without a kill, and it is an
upper bound for the real backlog.

Two earlier runs with other settings gave the same picture: a kill with 300 events (restored checkpoint
1, running again after 21.5 s) and a kill with 600 users who sent one event each (restored checkpoint 1,
running again after 25.7 s).

## What it shows

- With a constant load of 10 events per second, the loss of the TaskManager costs no event and counts
  no event twice. The job resumed from a checkpoint in every kill run, and the redelivered events did not
  count.
- The job needs 25.6 to 31.8 seconds from the kill to the running state. This includes the 15 seconds
  in which the TaskManager was down, and the start of the container.
- The job showed `RUNNING` for 22.6 to 28.7 seconds after the kill. In that time the producer kept
  sending and the lag grew.
- The count was complete within 0.9 to 3.3 seconds after the last events were published.

### How the loss was detected

The JobManager log (Flink 1.20.3) reports the lost TaskManager as `no longer reachable`. The stack trace runs through `handleHeartbeatRpcFailure` and `notifyTargetUnreachable`, so a failed heartbeat call found the loss and not the 50 s heartbeat timeout. The JobMaster and the ResourceManager each have their own heartbeat monitor and reported the same loss up to 5 s apart (15:48:44 and 15:48:49 UTC in the third run). The detection time is therefore bound to the 10 s heartbeat interval, which fits the 22.6 to 28.7 s the sampler saw. The Compose files set no heartbeat option, so Flink uses its defaults (interval 10 s, timeout 50 s). The values were not changed, and a drill with shorter values has not been run.

## What it does not show

- Whether shorter heartbeat values shorten the recovery. The loss was found by a failed heartbeat
  call (see above), and the Compose files keep the defaults. A drill with shorter values has not been
  run, and it is the first thing to look at for a faster recovery.
- Anything with more than one partition, a higher parallelism or a large state. The state is small:
  five keys, 120 events each.
- A recovery time of a production cluster. The time includes the restart of a container on one laptop.
- A crash during the write of a checkpoint, or the loss of the JobManager at the same time.
- The same drill with a higher rate. The rate was 10 events per second and was not varied.

## Two traps in the measurement

- A window excludes its start. An event at exactly 11:00:00 counts in the window that ends at 11:00 and
  not in the window that ends at 12:00. With events from 11:00:00 on, the first user was short of one
  event in every run, with and without a kill. The drill now starts at 11:00:01.
- The broker deletes old records. The event times lie in January 2026, and Kafka took the whole feature
  topic away while the drill ran (earliest offset equal to the latest). The topics are now created with
  `retention.ms=-1` and `LogAppendTime`, and the report of the script contains the earliest offset.
  Another test that reads the output topic late has the same risk.

## Run it

```bash
python scripts/drill_taskmanager_loss.py --rate 10 --duration 60 --kill-at 20 --down 15
python scripts/drill_taskmanager_loss.py --no-kill --rate 10 --duration 60   # control run
```

The script exits with 1 when a count differs. It writes a JSON file and a CSV file with one row per
second to `output/drills/`, which git ignores. A run takes about two to three minutes.
