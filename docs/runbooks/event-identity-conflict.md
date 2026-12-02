# Runbook: the event writer stops on an identity conflict

Alert: `StreamCommandStopped` (critical) for the event writer. The conflict has no alert of its own,
because the writer ends and its target goes down.

## Symptom

The event writer is not running and its lag grows. The last lines of its output say that an event
is already known with another payload.

## What it means

The writer found an `event_id` that is already in the event table with different content. The
first row wins and the table is never changed by the writer, so it stops and writes nothing more.
It does not commit the offset of the batch, so a restart reads the same batch and fails the same
way until the table or the topic changes.

The fields that are compared are `PAYLOAD_FIELDS` in `src/featureforge/streaming/event_log.py`.
`ingested_at` is receipt metadata and is not compared. A producer that sends the same `event_id`
with other content is the usual cause.

## First checks

The last lines of the command name the `event_id` and the differing fields, never the values.

```text
event <event_id> is already known with another payload, differing in [<fields>]
```

Read the incoming message from the topic and compare it with the stored row.

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic <topic> --from-beginning | grep <event_id>
```

## What to do

1. Find the producer that sends this `event_id` and why its content changed, for example an id that
   is reused or an event that was corrected under the same id.
2. Decide which version is the fact. The stored row is the one the system holds. A corrected event
   needs a new `event_id`.
3. Fix the producer. The writer does not move past the event by itself. Skipping it loses that
   record and has no tested procedure yet, so decide it with the owner of the data.

## What not to do

Do not edit or delete rows in the event table to clear the conflict. Do not start a second writer
for the same table, because the check and the append are not atomic (ADR-011). Do not reset the
consumer group to the latest offset, because that skips every event in between.

## See also

- [stream-process-stopped](stream-process-stopped.md)
- [stream-records-rejected](stream-records-rejected.md)
- [ADR-015](../adr/ADR-015-iceberg-event-fact-store.md)
