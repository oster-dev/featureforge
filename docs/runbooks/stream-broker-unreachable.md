# Runbook: a streaming command has no connection to Kafka

Alert: `StreamBrokerUnreachable` (critical).

## Symptom

The consumer of the materializer or the event writer reports no broker in state UP for two minutes.
The label `component` of the alert names the command.

## What it means

The consumer reports the state of its brokers every 5 seconds, and the gauge
`featureforge_stream_brokers_up` counts those in state UP. At zero the command has no connection to
Kafka, most likely because the broker is stopped, restarting or unreachable.

The command does not end and keeps polling every second. That is why `StreamCommandNotPolling` and
`StreamCommandStopped` stay silent. It reads no event until the broker is back, and it connects again
without a restart. The drill with an outage of 130 seconds lost no event and wrote none twice, see
[kafka-broker-restart.md](../drills/kafka-broker-restart.md).

## First checks

```bash
docker compose ps kafka
docker compose logs --tail=50 kafka
curl -s http://127.0.0.1:9102/metrics | grep featureforge_stream_brokers_up
```

The port is 9102 for the event writer and 9101 for the materializer, unless the command was started
with another `--metrics-port`.

## What to do

1. If the broker is stopped or unhealthy, start it again with `docker compose up -d --wait kafka`.
   The command connects by itself, and the gauge returns to 1 within seconds.
2. If the broker is healthy and the gauge stays at 0 for minutes, check that the command reaches
   the address of its `--bootstrap-servers`. Only then restart the command. It resumes at the
   committed offset and loses nothing.
3. After the broker is back, a lag may remain for a while. See
   [stream-command-stalled.md](stream-command-stalled.md) if it does not fall.

## What not to do

Do not restart the command while the broker is down. It does not help, and the command reconnects on its own.

## See also

[stream-process-stopped.md](stream-process-stopped.md)
