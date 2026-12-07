# Runbook: the store answers, but slowly

No alert of its own. `FeatureServiceLatencyHigh` and `FeatureServiceEventLoopLate` often come first
([feature-service-slow](feature-service-slow.md)). `FeatureServiceBackendErrors` follows when the
waits pass the budget of 50 ms per store operation
([feature-service-backend-errors](feature-service-backend-errors.md)).

## Symptom

The p99 of the lookup duration is high while the event loop lag is low, or lookups are slow before
any `backend_error` shows up. The store answers `PING`, so it is not an outage.

## What it means

A wait of more than 50 ms becomes a `backend_error`. A wait between 25 ms and 50 ms stays `ok` and
only raises the latency. The drills cover a store that is gone, not a store that is slow. The checks
below were run on the development stack on 7 Dec 2026 without a load test, and the baseline is the
reference for what is normal there.

## First checks

Redis. The commands marked "not run" come from the Redis documentation and were not run on this stack.

```bash
docker compose exec redis redis-cli slowlog get 10
docker compose exec redis redis-cli --intrinsic-latency 5
docker compose exec redis redis-cli info | grep -E 'instantaneous_ops_per_sec|used_memory_human|latest_fork_usec|aof_rewrite_in_progress|rdb_bgsave_in_progress'
docker stats --no-stream
```

The last two blocks are not run. `--intrinsic-latency 5` keeps one core busy for 5 seconds, so do
not run it while the service is saturated.

| Reading | Baseline here | What a deviation points to |
|---|---|---|
| Slowlog (`slowlog-log-slower-than` is 10,000 microseconds) | empty | A command that blocks the server. The entry names the command, the client address and the duration |
| Intrinsic latency over 5 s | max 388 microseconds, average 33 nanoseconds per run | The environment: kernel, Docker VM or host. Redis is not the cause |
| `aof_enabled` | 1 | The append-only file is on, so writing and syncing it can add latency. The `appendfsync` policy was not read |
| `latency-monitor-threshold` | 0 (off) | `LATENCY LATEST` and `LATENCY DOCTOR` return nothing until it is set. `CONFIG SET latency-monitor-threshold 100` changes the running server and is lost on restart. Not tried |

Cassandra. From the Cassandra documentation, not run on this stack. The keyspace and the table are
created in `src/featureforge/streaming/cassandra_schema.py`.

```bash
docker compose --profile cassandra exec cassandra nodetool proxyhistograms
docker compose --profile cassandra exec cassandra nodetool tablehistograms <keyspace> <table>
docker compose --profile cassandra exec cassandra nodetool tpstats
```

`proxyhistograms` shows the latency the coordinator sees. `tablehistograms` shows the local read
latency and how many SSTables one read touches. `tpstats` shows pending and blocked requests.

## What to do

1. If the slowlog has entries, find the client named in the entry and what it sends.
2. If the intrinsic latency is far above the baseline, look at the load around Docker: `docker stats`
   and the resource limits of Docker Desktop. Reduce what competes with the store.
3. If a snapshot or an AOF rewrite is running (`rdb_bgsave_in_progress`, `aof_rewrite_in_progress`),
   compare the time of the slow period with it.
4. If none of this explains it, record the numbers with the time. Do not tune without a measurement.

## What not to do

Do not restart Redis to clear the slowness. The service then reports `backend_error` while Redis
loads its append-only file, about 7 s in the [drill](../drills/redis-outage-under-load.md). Do not
raise the budget of 50 ms to hide a slow store. Do not edit Redis by hand.

## See also

- [feature-service-slow](feature-service-slow.md)
- [feature-service-backend-errors](feature-service-backend-errors.md)
- [Redis latency diagnosis](https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/latency/)
- [Cassandra: use nodetool](https://cassandra.apache.org/doc/4.0/cassandra/troubleshooting/use_nodetool.html)
