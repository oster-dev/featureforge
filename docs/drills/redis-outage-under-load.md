# Drill: the feature service across a stop of Redis under load

Date: 2026-12-02. Script: [`drill_store_outage.py`](../../scripts/drill_store_outage.py) (the two runs used its first version, `drill_redis_outage.py`, which knew only Redis). Tests of its
evaluation: [`test_drill_store_outage.py`](../../tests/unit/test_drill_store_outage.py). Data of both runs:
[`data/redis-outage-under-load/`](data/redis-outage-under-load/).

## Setup

Redis 7.4.12 with `appendonly yes` and its data volume kept. The service is the one that
`scripts/benchmark_feature_serving.py` starts on the host (one uvicorn process, port 18080, Redis
database 1, budget 50 ms), with 20,000 users and 5 entities per request. The load is constant at
1,000 requests per second, about 10,000 entries per second. After 60 s the script runs
`docker compose stop redis`, waits 180 s, runs `docker compose start redis` and keeps the load on for
180 s more. It reads the metrics of the service once per second and asks Prometheus for the state of
`FeatureServiceBackendErrors`. The script needs Docker and runs about 7.5 minutes, so CI does not run it.

## Result

| Measure | Run 1 | Run 2 |
|---|---|---|
| First `backend_error` after the stop | 0.5 s | 0.4 s |
| Entries during the outage | 1,741,020 | 1,733,640 |
| Of them `backend_error` | 100 % | 100 % |
| Entries with `ok` or `missing` during the outage | 0 | 0 |
| p99 inside the service, before / during the outage | 2.5 ms / 3.5 ms | 3.7 ms / 6.6 ms |
| Redis loaded its append-only file in | 7.15 s | 6.97 s |
| Entries `ok` again after the start | 8.3 s | 7.3 s |
| `FeatureServiceBackendErrors` pending, after the stop | 10.5 s | 20.5 s |
| `FeatureServiceBackendErrors` firing, after the stop | 126 s | 137 s |
| `FeatureServiceBackendErrors` resolved, after the start | 127 s | 138 s |
| `backend_error` after the service was back | 370 in one second | 0 |

In run 1 the benchmark report shows the types of the 1,878,100 `backend_error` of the whole run:
1,805,930 `ConnectionError`, 71,240 `BusyLoadingError` and 930 `TimeoutError`. All 410,000 requests got
a reply, and the rate stayed at 999.9 requests per second. Measured by the load generator over the whole
run, including the two transitions, the latency was p99 17.5 ms, p99.9 74 ms and at most 160 ms.

## What it shows

The service keeps answering while Redis is stopped. It marks every entry as `backend_error` and never
returns `ok` or `missing` in its place, so a missing store cannot look like a user without features. A
refused connection fails fast, so the time inside the service stays at a few milliseconds, far below
the budget of 50 ms.

The alert fired 126 s to 137 s after the stop and resolved 127 s to 138 s after the start. Both times
come from the rate window of 2 minutes in the rule, so the alert is late in both directions. The spread of
about 10 s between the runs fits the evaluation interval of Prometheus.

## Redis loads before it answers

After the start Redis needs about 7 s to load its append-only file. During that time it refuses
commands with `BusyLoadingError`, and the service reports these entries as `backend_error`. In run 1 these
were 71,240 entries, about 7 s at 10,000 entries per second, which matches the log. The recovery of 8.3 s
and 7.3 s is therefore almost only this load, plus about 1 s until the service answers `ok`.

The log shows a base file that is 7 days old and holds 1,768,572 keys. The load time probably comes
from there and not from the 40,001 keys of the drill. That was not verified. A smaller or freshly rewritten
append-only file would shorten it, and a larger one would extend it.

## What it does not show

- An outage shorter than the alert window. The rate window of 2 minutes may keep the ratio above 1 % for
  2 minutes after a short outage, so the alert may fire although the store is back. Not tested. The script can
  run it with `--outage 30`.
- A crashed Redis. `docker compose stop` is a clean shutdown with a final snapshot, not a kill.
- Cassandra, a Redis replica, the Compose service under the same load and the event writer or materializer.
- Numbers for a service level objective. Two runs on one laptop (Apple M4 Pro) are not a basis for it.
- The 370 entries with `backend_error` in one second of run 1, about 75 s after the last event in the
  Redis log. Redis logged nothing at that time and run 2 had no error after the recovery. Other work ran on
  the machine during run 1. The cause is open.
