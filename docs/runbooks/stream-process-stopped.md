# Runbook: a streaming command stopped

Alert: `StreamCommandStopped` (critical).

## Symptom

Prometheus cannot scrape the materializer (port 9101), the event writer (port 9102) or the embedding
materializer (port 9108), and it could be scraped
within the last day. The label `job` of the alert names the command: `materializer`, `event-writer` or
`embedding-materializer`.

## What it means

The process has exited, crashed or was stopped, or its metrics port is not reachable. Nothing reads
the topic, so its lag grows, and the store, the history or the event table receive no updates.
Served values turn stale after their TTL, and `FeatureServiceStaleEntries` may follow.

The committed offset stays where it was. A restart resumes there and loses nothing. The exception is an identity conflict of the event
writer: a restart fails at the same batch again, see
[event-identity-conflict.md](event-identity-conflict.md).

A command that was never started raises nothing, and the alert ends one day after the last
successful scrape. A command that stays down for longer is no longer reported, so look at the
Targets page of Prometheus when in doubt.

## First checks

```bash
pgrep -fl featureforge
curl -s http://127.0.0.1:9101/metrics | head -3
curl -s http://127.0.0.1:9102/metrics | head -3
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --all-groups
```

Read the log in the terminal where the command ran. Look for an exception, a failed connection to
Kafka or to a store, or a process that the system killed.

The embedding materializer runs as a Compose service, not in a terminal:

```bash
docker compose --profile materializer ps embedding-materializer
docker compose --profile materializer logs --tail 50 embedding-materializer
```

`restart: unless-stopped` starts it again after a crash. An alert that lasts means that the service
was stopped (`docker compose stop`, or the profile is down) or that it fails at each start, for
example because the topic does not exist.

In a restart loop `docker compose ps` shows `Restarting` and the log shows the same exception at each start, for example a record that the parser refuses. Docker waits longer before each restart, up to about a minute. In the [drill](../drills/embedding-crash-loop.md) the alert fired 135 s to 140 s after the fault.

## What to do

If the log of the event writer says that an event is already known with another payload,
follow [event-identity-conflict.md](event-identity-conflict.md). A restart fails again.

1. If the cause is outside the command, fix it first: the store, see
   [feature-service-backend-errors.md](feature-service-backend-errors.md), or Kafka.
2. Start the command again with the same arguments. It resumes at the committed offset. A batch is
   committed only after its write and the writes are idempotent, so a restart repeats work and
   loses nothing.
3. Check that the alert ends, that `featureforge_stream_last_poll_timestamp_seconds` advances and
   that the lag falls.

For the embedding materializer, start the service with
`docker compose --profile materializer up -d embedding-materializer`. It resumes at the
committed offset as well.

## What not to do

Never reset the consumer group to the latest offset to clear the lag. That skips updates silently.

## A record that the parser refuses

The embedding materializer stops at a record that the parser refuses, and the restart policy starts it again at the same
offset, so it fails at each start. The log names the record: `Materialization failed at partition=0 offset=N`, followed
by the `ValueError`. The [drill](../drills/embedding-poison-record.md) ran this way out:

1. Read the offset `N` from the log (`docker compose --profile materializer logs --tail 100 embedding-materializer`).
   Find the producer that wrote the record and fix it first, or the next record is refused too.
2. Stop the service. The group must be empty for a reset, and a stopped service does not restart:
   `docker compose --profile materializer stop embedding-materializer`.
3. Look at the committed offset. Since the change of 2026-12-20 it stands on the refused record:
   `docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group featureforge-embedding-materializer`.
4. Plan the reset behind the record with the offset from the log, then execute it. The tool prints the plan on one line:
   `... --reset-offsets --group featureforge-embedding-materializer --topic user-embeddings.validated.v1:0 --to-offset <N+1> --dry-run`
   and, if `NEW-OFFSET` is `N+1`, the same command with `--execute`.
5. Start the service: `docker compose --profile materializer up -d embedding-materializer`. In the drill it was healthy after
   6 s and had committed up to the end of the log after about 17 s. Check that `up` is 1 and that the lag falls.

The skipped record is lost. The newest-wins rule lets the next update of that entity replace it. Before the change of
2026-12-20 a skip also lost the history rows of the records between the committed offset and the refused one (2 rows in the
drill), and a service of an older version can still do that.

Never reset to the latest offset to get rid of the loop. That skips every record behind the refused one.

## See also

[stream-command-stalled.md](stream-command-stalled.md)
