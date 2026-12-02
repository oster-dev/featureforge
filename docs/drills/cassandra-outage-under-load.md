# Drill: the feature service across a stopped Cassandra under load

Date: 2026-12-02. Script: [`drill_store_outage.py`](../../scripts/drill_store_outage.py). Tests of its
evaluation: [`test_drill_store_outage.py`](../../tests/unit/test_drill_store_outage.py). Data of the five
runs: [`data/cassandra-outage-under-load/`](data/cassandra-outage-under-load/). It is the twin of the
[Redis drill](redis-outage-under-load.md).

## Setup

Cassandra 5.0.9 as one node (Compose profile `cassandra`, data volume kept), keyspace `ff_drill` with 20,000
users (40,000 rows), read consistency `LOCAL_QUORUM`. The service is the one that
`scripts/benchmark_feature_serving.py --backend cassandra` starts on the host (one uvicorn process, port
18080, budget 50 ms), with `cassandra-driver` 3.30.1. The load is constant at 1,000 requests per second, about
10,000 entries per second. After 60 s the script runs `docker compose --profile cassandra stop -t 60 cassandra`.
The command took 4.9 s to 5.1 s. The script waits 180 s (runs 1, 2 and 4) or 280 s (runs 3 and 5), starts the
container again and keeps the load on for 420 s or 480 s more.

The limit for the time until the entries are `ok` again, 180 s, was set before the first run from the health
check of the container (60 s start period, then up to 18 tries every 10 s). It is not a service level objective.
`open_session` sets no reconnection policy, so the driver uses its documented default: exponential delays from
1 s up to 600 s, each with a random share of up to 15 percent.

## Result

| Measure | Run 1 | Run 2 | Run 3 | Run 4 | Run 5 |
|---|---|---|---|---|---|
| Outage | 180 s | 180 s | 280 s | 180 s | 280 s |
| Entries during the outage | 1,749,390 | 1,749,600 | 2,741,120 | 1,740,890 | 2,748,440 |
| Of them `backend_error` | 100 % | 100 % | 100 % | 100 % | 100 % |
| `ok` or `missing` during the outage | 0 | 0 | 0 | 0 | 0 |
| p99 inside the service, before the outage | 14.5 ms | 7.7 ms | 7.0 ms | 7.1 ms | 5.8 ms |
| p99 inside the service, during the outage | 0.9 ms | 0.9 ms | 0.9 ms | 0.9 ms | 0.9 ms |
| p99 inside the service, after the recovery | 8.0 ms | 8.0 ms | 6.9 ms | 7.4 ms | 6.6 ms |
| Entries `ok` again, after the start | 54.6 s | 66.6 s | 220.9 s | 90.7 s | 257.0 s |
| Limit of 180 s | met | met | missed | met | missed |
| Alert firing, after the stop | 135.8 s | 140.8 s | 130.9 s | 130.7 s | 135.8 s |
| Alert resolved, after the start | 176.2 s | 191.4 s | 339.4 s | 217.3 s | 388.6 s |
| `backend_error` after the recovery | 0 | 230 | 0 | 300 | 30 |

Run numbers follow the order of the runs. The files carry the time stamps 20261202T205109Z (run 1),
20261202T211040Z (run 2), 20261202T212219Z (run 3), 20261202T214004Z (run 4) and 20261202T215143Z (run 5).
All errors are `NoHostAvailable`, except the late ones after the recovery. Those are `OperationTimedOut`.

## What it shows

During the outage the service keeps answering. Every entry is a `backend_error` and none is `ok` or `missing`,
and it fails fast, with a p99 of 0.9 ms inside the service.

Cassandra itself is ready quickly. In the log of run 1 the node started at 20:55:23, replayed 0 mutations after
the clean shutdown and logged `Startup complete` about 10 s later. The service needed much longer: 55 s to 91 s
after an outage of 180 s and 221 s and 257 s after an outage of 280 s.

The times fit the default of the driver. Its attempts come about 1, 3, 7, 15, 31, 63, 127, 255 and 511 s after the
node was marked down. For an outage of 180 s the next attempt after Cassandra is ready lies between about 32 s and
108 s after the start (calculated after runs 1, 2 and 4, measured 55 s to 91 s). For an outage of 280 s the interval
is about 150 s to 300 s (calculated before runs 3 and 5, measured 221 s and 257 s). A fixed delay would not give both.
This is an explanation that fits five runs and not a proof, because the driver was not instrumented.

The alert fired 131 s to 141 s after the stop. It resolved 118 s to 132 s after the entries were `ok` again, so after
a long outage it stays up for minutes after the store is back, 176 s to 389 s after the start.

## What it does not show

- A fix. The report shows the state before it, and the recovery after 280 s misses the limit of 180 s in both runs.
- An outage longer than 280 s. The delay between attempts grows up to 10 minutes.
- Whether a restart of the service shortens the recovery. That was not drilled.
- Several nodes, replication, a crashed Cassandra (the stop is a clean shutdown) and other consistency levels.
- The cause of the late errors. Three of five runs had 30 to 300 entries with `OperationTimedOut`, 24 s to 325 s
  after the recovery and without a fixed offset. They have the type of the known timeout bursts under load (see
  [STATUS.md](../../STATUS.md)). No run without an outage was made to compare.
- Numbers for a service level objective. Five runs on one laptop (Apple M4 Pro) are not a basis for it. The p99
  before the outage varied between 5.8 ms and 14.5 ms, and the cause of the 14.5 ms in run 1 was not examined.
