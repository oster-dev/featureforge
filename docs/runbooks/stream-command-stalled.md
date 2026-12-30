# Runbook: a streaming command stalls or falls behind

Alerts: `StreamCommandNotPolling` (critical), `StreamLagNotFalling` (warning) and
`StreamNoRecords` (warning).

## Symptom

The consumer loop of the materializer or the event writer has not polled for two minutes, or its lag
is above 5,000 records and does not fall for ten minutes. The label `component` of the alert names
the command.

## What it means

A healthy loop polls every second, with or without a record. A poll time that stops growing means
that the loop is blocked, most likely in a write to the store, the history or the event table, or in
a commit. A lag that does not fall means that the command is slower than the producer.

`StreamNoRecords` means that a materializer polls and has received nothing for 30 minutes. The
command is not the cause then: check the producer, the Flink job and the topic. It does not depend
on lookups, so it also fires when nobody reads. A topic without any traffic raises it too. The
embedding materializer is left out, because its topic can be quiet for long.

All three alerts need a running command. A command that was stopped is reported by `StreamCommandStopped`, see
[stream-process-stopped.md](stream-process-stopped.md).

## First checks

The metrics of the command show where it stands. The ports are 9101 for the materializer and 9102
for the event writer, unless it was started with another `--metrics-port`.

```bash
curl -s http://127.0.0.1:9101/metrics | grep featureforge_stream
docker compose exec redis redis-cli ping
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --all-groups
```

Read the log of the command in the terminal where it runs. Look for a failed or slow write.

## What to do

1. If the store is down or slow, fix the store first, see
   [feature-service-backend-errors.md](feature-service-backend-errors.md).
2. If the loop hangs while the store is healthy, stop the command with `SIGTERM` or Ctrl-C and start it
   again. The embedding materializer settles its pending batch on that signal. If a store call
   hangs, the command does not stop within a few seconds and has to be killed. It resumes at the
   committed offset. A batch is committed only after its write and the writes are idempotent, so
   a restart repeats work and loses nothing.
3. If the command is healthy but slower than the producer, measure first. Then a larger
   `--commit-every` of the materializer or `--batch-size` of the event writer writes fewer, larger
   batches. `--commit-interval-seconds` of the embedding materializer limits how long a partial
   batch waits when the traffic is low.

## What not to do

Never reset the consumer group to the latest offset to clear the lag. That skips updates silently.

## See also

[feature-service-stale-entries.md](feature-service-stale-entries.md)
