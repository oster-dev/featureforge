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

- An outage of several minutes or a broker that does not come back. The second drill lasts 130 s.
- Events that arrive while the broker is down. The second batch was written after the broker answered.
- The materializer, a broker with several nodes and a lost data volume.

## Outage of 130 seconds

Test: `test_the_event_writer_after_an_outage_longer_than_the_poll_alert`. The broker is stopped with
`docker compose stop kafka` for 130 s, which is longer than the 2 minutes of `StreamCommandNotPolling`,
and then started again.

| Measure | Value |
|---|---|
| The event writer ended | no |
| Samples of the poll age during the outage | 130 |
| Largest age of the last poll | 1.0 s |
| Committed offset after the second batch | 100 |
| Duplicates | 0 |
| Rows in the event table | 100 different `event_id` |
| Samples of the broker gauge | 130, all 0 |
| Gauge back at 1 after the broker answered | 0.5 s |

### What it shows

The writer keeps polling while the broker is down, so `featureforge_stream_last_poll_timestamp_seconds`
stays fresh. `StreamCommandNotPolling` does not fire, `StreamCommandStopped` does not fire because the
process runs, and no other alert looked at the broker. That was a gap, and `StreamBrokerUnreachable` closes it. The lag
does not grow either, because it comes from the end offset that the consumer cached with its last fetch.
No event is lost or written twice.

The drill samples `featureforge_stream_brokers_up` as well. It was 0 at every sample and returned to 1 within 0.5 s of the broker answering. The first sample came after `docker compose stop` returned, so the time until the gauge falls is not measured.

## Run it

```bash
docker compose up -d --wait kafka
python -m pytest tests/integration/test_stream_broker_restart.py -m integration -s -q --no-header
```

The drill restarts the shared broker, so run it alone. CI runs it as the last module of
[`run_flink_integration.sh`](../../scripts/ci/run_flink_integration.sh).
