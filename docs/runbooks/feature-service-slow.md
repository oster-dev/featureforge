# Runbook: slow lookups and a late event loop

Alerts: `FeatureServiceLatencyHigh` (warning), `FeatureServiceEventLoopLate` (warning).

## Symptom

The p99 of the lookup duration is above 25 ms, or the event loop wakes a task more than 50 ms late,
for five minutes.

## First checks

```bash
curl -s http://127.0.0.1:8080/metrics | grep -E 'featureforge_event_loop_lag|featureforge_lookup_duration'
docker stats --no-stream
docker compose exec redis redis-cli slowlog get 10
```

Compare the request rate in the dashboard "FeatureForge feature serving" with the measured limits of
one process on one laptop: about 4,400 to 4,900 requests per second with Redis and about 2,100 with
Cassandra ([docs/benchmarks.md](../benchmarks.md)).

## What it means

| Observation | Likely cause |
|---|---|
| CPU of the service near one core, lookup duration high | The process is saturated. The lag can stay low (p99 about 8 ms at saturation with small requests). There is one process, and more than one is not built yet |
| Event loop lag p99 above 50 ms | Single requests keep the loop busy for long, for example large responses such as embedding vectors of 768 numbers (p99 99 ms at saturation). This is the case that `FeatureServiceEventLoopLate` sees |
| CPU of the service low, lookup duration high | The store is slow (see the slowlog, or the node for Cassandra) |
| Cassandra only | The reader runs in a thread pool, so a wait for a thread adds to the time |

The lookup histogram measures the time inside the lookup. It leaves out HTTP handling, so the time a
client sees is higher.

## What to do

1. Reduce the load, or find the client that sends it.
2. If the store is slow, fix the store first (see the backend error runbook).
3. If the process is saturated, there is no scale-out yet. Record the load and the saturation point.

A Redis lookup that passes its deadline (`--deadline-ms`) is `backend_error` with `TimeoutError`, so
overload can show as backend errors rather than as a long lookup duration.

## Evidence

`docs/benchmarks.md` holds the baselines. The rare timeouts have an open cause and also occur below saturation, see
[STATUS.md](../../STATUS.md).
