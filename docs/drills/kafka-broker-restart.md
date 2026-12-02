# Drill: the event writer across a restart of the Kafka broker

Date: 2026-12-02. Test: [`test_stream_broker_restart.py`](../../tests/integration/test_stream_broker_restart.py).

## Setup

One broker (KRaft, replication factor 1) with its data volume kept, a topic with one partition and
the event writer as a process on the host. The test writes 50 events, restarts the broker with
`docker compose restart kafka`, waits until the broker answers and writes 50 more events.

## Result

| Measure | Value |
|---|---|
| The event writer kept running | yes, without a restart |
| The broker answered again after | 3.9 s to 5.0 s in three runs |
| The second batch was written after | 1.5 s |
| Largest age of the last poll | 1.0 s |
| Events appended, duplicates | 100, 0 |
| Committed offset | 100 |
| Rows in the event table | 100 different `event_id` |

## What it shows

The writer reconnects by itself, loses no event and writes none twice. The restart lasted about 5 s,
far below the 2 minutes of `StreamCommandNotPolling`, so neither this alert nor
`StreamCommandStopped` would have fired.

## What it does not show

- An outage longer than a few seconds, and whether `StreamCommandNotPolling` fires during one. The
  sampler of the poll age did not run while the restart command and the producer retry blocked.
- Events that arrive while the broker is down. The second batch was written after the broker answered.
- The materializer, a broker with several nodes and a lost data volume.

## Run it

```bash
docker compose up -d --wait kafka
python -m pytest tests/integration/test_stream_broker_restart.py -m integration -s -q --no-header
```

The drill restarts the shared broker, so run it alone. CI runs it as the last module of
[`run_flink_integration.sh`](../../scripts/ci/run_flink_integration.sh).
