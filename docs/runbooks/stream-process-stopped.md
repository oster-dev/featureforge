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

The feature materializer and the embedding materializer (ADR-031) do not stop at such a record. The embedding materializer counts the record as
`rejected_tombstone`, `rejected_invalid_encoding`, `rejected_invalid_json` or
`rejected_embedding_contract_violation`, writes a line `Record rejected` with the reason, the partition and the
offset to its log, and reads on. [stream-records-rejected.md](stream-records-rejected.md) has the steps for that case.

The feature materializer counts a record that does not match its spec as `rejected_feature_contract_violation`
instead. Either command stops only when more than `--max-consecutive-rejected` records in a row (default 100) are rejected.
The log then names the last record (`N records in a row were rejected, the last at offset X`), and the committed
offset stands on it. The cause is a producer that breaks the contract for every record, so fix the producer first.
A restart begins at the record that went over the limit, skips it and reads on, and it counts from 0 again, so it
needs no offset reset. If the producer still sends bad records, the service stops again after the next 100.

A service of a version before ADR-031 stops at the first refused record. The way out for it, with its measured
cost, is in the [report of the drill](../drills/embedding-poison-record.md).

## See also

[stream-command-stalled.md](stream-command-stalled.md)
