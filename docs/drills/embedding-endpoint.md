# Drill: the embedding endpoint under load, with a stopped Redis and with an overload

Date: 2026-12-21. Script: [`drill_embedding_endpoint.py`](../../scripts/drill_embedding_endpoint.py). Tests of its
evaluation: [`test_drill_embedding_endpoint.py`](../../tests/unit/test_drill_embedding_endpoint.py). Alerts:
[`alerts.yml`](../../docker/prometheus/alerts.yml) and the runbook [embedding-service.md](../runbooks/embedding-service.md).
Limits of one process: [benchmarks-embeddings.md](../benchmarks-embeddings.md). Data of all runs:
[`data/embedding-endpoint/`](data/embedding-endpoint/).

The drill asks how long the alerts of the endpoint take to react. The first run of the outage used the first version
of the script, which printed the alert times from the start of the load. The data holds the events of the run, and
this report counts from the stop and from the start of Redis. A first run of the overload with 8 numbers began while
the alerts of the run before were still firing. It is not part of the data, and the script now refuses to start while an
alert is active.

## Setup

The service is the one that `scripts/benchmark_embedding_serving.py` starts on the host (one uvicorn process, port
18080, Redis database 1, budget 50 ms), with 20,000 users and 5 entities per request. Redis is the container
`redis:7.4-alpine` with the append-only file on. Prometheus scrapes the service as the job
`feature-service-benchmark`. The script reads the metrics of the service once per second and asks Prometheus every
5 s for the state of three alerts: `EmbeddingServiceBackendErrors` (more than 1 percent `backend_error` over 2
minutes, for 2 minutes), `EmbeddingServiceLatencyHigh` (p99 of the lookup duration above 50 ms over 5 minutes, for 5
minutes) and `FeatureServiceEventLoopLate` (p99 of the event loop lag above 50 ms over 5 minutes, for 5 minutes).

The outage keeps 1,000 requests per second with 128 numbers per vector (about 5,000 entries per second). After 60 s
the script runs `docker compose stop redis`, waits 180 s, runs `docker compose start redis` and keeps the load on for
180 s more. The overload changes nothing and holds a rate above the limit of one process for 720 s: 500 requests per
second with 768 numbers per vector, and 6,000 requests per second with 8 numbers, once with the default connections of the load generator and once with `--connections 512`, which gives 150 connections per worker and 600 in all. The script needs Docker and runs
about 7.5 minutes for the outage and 13 minutes for an overload, so CI does not run it.

## Result

### Redis stopped

| Measure | Run 1 | Run 2 |
|---|---|---|
| Redis stopped for | 180.1 s | 180.0 s |
| First `backend_error` after the stop | 0.5 s | 0.4 s |
| Entries during the outage | 870,350 | 869,840 |
| Of them `backend_error` | 100.0 % | 100.0 % |
| Entries with `ok` or `missing` during the outage | 0 | 0 |
| p99 inside the service, before / during / after the outage (ms) | 21.1 / 2.5 / 9.6 | 11.6 / 2.2 / 9.4 |
| Entries `ok` again after the start | 3.2 s | 1.2 s |
| `EmbeddingServiceBackendErrors` pending, after the stop | 30.7 s | 30.6 s |
| `EmbeddingServiceBackendErrors` firing, after the stop | 146.4 s | 151.3 s |
| `EmbeddingServiceBackendErrors` resolved, after the start | 132.0 s | 137.1 s |
| `EmbeddingServiceLatencyHigh` and `FeatureServiceEventLoopLate` | never pending | never pending |
| `backend_error` in the window before the stop / after the recovery | 375 / 50 | 0 / 0 |
| Failed entries of the run: `ConnectionError` / `BusyLoadingError` / `TimeoutError` | 902,770 / 11,530 / 1,060 | 901,970 / 390 / 1,610 |
| Rate reached by the load generator | 999.9 req/s | 999.9 req/s |
| Client latency of the whole run, p99 / p99.9 / max (ms) | 12.6 / 48.3 / 99.7 | 11.7 / 53.7 / 122.6 |

### Overload

| Measure | 768 numbers, 500 req/s | 8 numbers, 6,000 req/s | 8 numbers, 6,000 req/s, `--connections 512` |
|---|---|---|---|
| Rate reached | 463 req/s | 5,437 req/s | 4,732 req/s |
| CPU of the service | 0.94 cores | 0.91 cores | 0.91 cores |
| Entries / failed | 1,850,000 / 81,685 (4.4 %) | 22,200,000 / 0 | 22,200,000 / 1,585 (0.007 %) |
| Error type of the failed entries | `TimeoutError` | none | `TimeoutError` |
| Share of failed entries per minute | 4.1 to 5.2 % | 0 % | 0 to 0.06 % |
| p99 of the lookup duration, whole load (ms), and per minute | 244.3, 244.1 to 244.4 | 48.2, 48.1 to 48.3 | 250.0 (top bucket), 249.8 to 250.0 |
| `EmbeddingServiceBackendErrors` pending / firing, after the start of the load | 63.4 s / 180.9 s | never | never |
| `EmbeddingServiceLatencyHigh` pending / firing | 15.7 s / 320.2 s | never | 10.1 s / 313.7 s |
| `FeatureServiceEventLoopLate` pending / firing | 42.0 s / 341.6 s | never | never |
| Client latency p50 / p99 (it counts the queue of the load generator) | 29.2 s / 58.2 s | 38.7 s / 76.7 s | 94.5 s / 196.7 s |
| Requests on the wire at most | 52 | 128 | 600 |

### Pool size

The same overload (8 numbers, 6,000 req/s, `--connections 512`) ran twice with 40 connections of the service
to Redis, the default, and once with 200. `--redis-pool-size` sets it.

| Measure | 40, run 1 | 40, run 2 | 200 |
|---|---|---|---|
| Rate reached | 4,732 req/s | 5,031 req/s | 5,449 req/s |
| CPU of the service | 0.91 cores | 0.91 cores | 0.97 cores |
| Failed entries (of 22,200,000) | 1,585 | 1,735 | 3,930 |
| p99 of the lookup duration, whole load (ms) | 250.0 | 249.1 | 246.7 |
| Send to response p50 / p99 (ms) | 122.6 / 261.4 | 116.2 / 243.2 | 108.1 / 226.7 |
| `EmbeddingServiceLatencyHigh` pending / firing | 10.1 s / 313.7 s | 20.3 s / 318.5 s | 26.0 s / 325.6 s |
| `EmbeddingServiceBackendErrors`, `FeatureServiceEventLoopLate` | never | never | never |

A pool five times as large does not remove the wait. The rate is 8 to 15 percent higher, which is little more
than the 6 percent between the two runs with 40. The CPU is at 0.97 cores and the p99 of the lookup duration
stays in the top bucket. The median from send to response is 108 ms, which is what 600 requests on the wire
divided by 5,449 req/s gives, so the requests wait in front of a process that runs at about one core. The
failed entries more than doubled. The pool waits without a limit and outside of the 50 ms budget, so a larger
pool moves part of the wait into reads that have the budget as their timeout. That fits the numbers but was
not tested. The alerts behave as with 40 connections. `FeatureServiceEventLoopLate` stays silent because the p99 of the lag stays below its limit of 50 ms
(about 18 ms with 40 connections and 41 to 43 ms with 200).

### Event loop lag

The drill reads the lag of the event loop from the metrics of the service, the same watcher that feeds
`FeatureServiceEventLoopLate`. A task sleeps for 20 ms and the lag is how late the loop wakes it, so a free
loop gives 50 wake-ups per second. All runs use 8 numbers per vector and 300 s of load. The last one
is the saturation of the runs above, with 600 requests on the wire and 40 connections to Redis.

| Offered load | Rate reached | CPU of the service (cores) | Failed entries | Lookup p99 (ms) | Lag mean (ms) | Lag p99 (ms) | Wake-ups later than 50 ms | Wake-ups per s |
|---|---|---|---|---|---|---|---|---|
| 1,000 req/s | 1,000 req/s | 0.46 | 265 (0.017 %) | 3.6 | 0.02 | 0.5 | 0.006 % | 49.9 |
| 3,000 req/s | 2,999 req/s | 0.62 | 0 (0.000 %) | 2.3 | 0.00 | 0.5 | 0.000 % | 50.0 |
| 4,000 req/s | 3,998 req/s | 0.68 | 200 (0.003 %) | 7.3 | 0.03 | 1.7 | 0.000 % | 49.9 |
| 6,000 req/s, 600 on the wire | 5,041 req/s | 0.91 | 630 (0.007 %) | 249.1 | 1.74 | 18.2 | 0.006 % | 46.0 |

Up to 4,000 req/s the loop is free: the p99 of the lag is at most 1.7 ms and almost every wake-up comes on
time. At 6,000 req/s the process is saturated and the loop is late, with 46 wake-ups per second, a mean lag
of 1.7 ms and a p99 of 18.2 ms. That is ten times the highest p99 of the healthy runs but below the 50 ms of
`FeatureServiceEventLoopLate`, which is why the alert stays silent. In the runs of 12 minutes the p99 of the
lag was 17 to 20 ms with 40 connections and 41 to 43 ms with 200, read from Prometheus and not kept in the
data. In the run with 768 numbers the alert fired, so the p99 was above 50 ms there.

Entries fail in two of the three healthy runs too: 265 at 1,000 req/s and 200 at 4,000 req/s, while the loop
is free and the lookup p99 is 3.6 and 7.3 ms. The rare timeouts therefore do not come from saturation alone. At 1,000 req/s they fall into the third and
fourth minute (0.057 and 0.034 percent of the entries), at 3,000 and 4,000 req/s into the first minute
(0.0006 and 0.019 percent). A snapshot of Redis does not explain them: its last fork took 1.2 ms. The cause
is open.

### Lag by work per request

The lag at saturation depends on how long one request keeps the loop busy. Three overloads of 300 s with the
default connections of the load generator, so with 128, 128 and 52 requests on the wire, differ in the numbers
per vector and with them in the CPU per request (see `docs/benchmarks-embeddings.md`).

| Overload | CPU per request | On the wire | Rate reached | Lookup p99 (ms) | Lag mean / p99 (ms) | Wake-ups later than 50 ms | Wake-ups per s | Alerts that fire, after the start of the load |
|---|---|---|---|---|---|---|---|---|
| 8 numbers, 6,000 req/s | about 0.2 ms | 128 | 5,825 req/s | 48.0 | 1.2 / 7.5 | 0.00 % | 47.1 | none |
| 128 numbers, 2,500 req/s | about 0.6 ms | 128 | 2,032 req/s | 123.1 | 4.6 / 24.0 | 0.00 % | 40.6 | `LatencyHigh` 333.5 s |
| 768 numbers, 500 req/s | about 2 ms | 52 | 485 req/s | 243.7 | 43.9 / 99.0 | 51.48 % | 15.6 | `BackendErrors` 149.8 s, `LatencyHigh` 331.2 s, `EventLoopLate` 325.8 s |

The mean lag grows from 1.2 to 4.6 to 43.9 ms and the p99 from 7.5 to 24.0 to 99.0 ms. With 8 and 128 numbers
the process is saturated, but the p99 of the lag stays below the 50 ms of `FeatureServiceEventLoopLate`, and the
alert stays silent. With 768 numbers more than half of the wake-ups are later than 50 ms, the loop wakes the
watcher only 15.6 times per second and all three alerts fire. The lag alert therefore sees a saturated process
only when single requests are heavy. For small and medium vectors `EmbeddingServiceLatencyHigh` is the alert
that sees it, and with 8 numbers only when enough requests are on the wire (see "Overload" above).

## What it shows

The endpoint behaves like the feature service when Redis is stopped. Every entry is a `backend_error`, never `ok`
or `missing`, so a missing store cannot look like a user without a vector. A refused connection fails fast, and the
time inside the service stays at about 2 ms. `EmbeddingServiceBackendErrors` is pending 30.6 s to
30.7 s after the stop and fires 146.4 s to 151.3 s after it, which is the pending time
plus the 2 minutes of `for`. It fires before Redis comes back and resolves 132.0 s to 137.1 s
after the start, the rate window of 2 minutes. The latency alert and the event loop alert stay silent, as they should.

The overload with 768 numbers shows the three alerts in a fixed order. `EmbeddingServiceBackendErrors` fires first,
180.9 s after the start of the load, then `EmbeddingServiceLatencyHigh`
after 320.2 s and `FeatureServiceEventLoopLate` after
341.6 s. The latency alert fires 139 s after the backend error alert, but its condition is met first. It is
pending after 15.7 s and the backend error alert after 63.4 s. The latency alert has a `for` of 5 minutes and
the backend error alert one of 2 minutes, so the backend error alert fires first. With a `for` of 2 minutes
the latency alert would have fired first in this run, after about 136 s. Whether that is wise for the p99 of a
rate window was not tested, because a short burst of slow lookups would fire it as well. The threshold of 50 ms
is the budget of the service, the socket timeout of one Redis operation, and 4.4 percent of the entries failed
with a timeout in this run.

The overload with 8 numbers depends on how many requests are in flight. With the default of the load
generator, at most 128, the process is at its limit (5,437 of 6,000 req/s, 0.91 cores) and callers wait in
the queue of the generator, but every lookup ends within the budget (p99 48.1 to 48.3 ms, 0 failed entries)
and no alert becomes pending. With up to 600 requests in flight the same process reaches less, 4,732 req/s
at 0.91 cores, the p99 of the lookup duration is in the top bucket of 250 ms in every minute and 1,585 of
22.2 million entries (0.007 percent) fail with a `TimeoutError`. `EmbeddingServiceLatencyHigh` is pending
after 10.1 s and fires after 313.7 s. `EmbeddingServiceBackendErrors` stays silent, because far fewer than 1
percent fail, and `FeatureServiceEventLoopLate` stays silent too, because the p99 of its lag stays below 50 ms: the loop
is late by 18 ms at the 99th percentile, as the section on the event loop lag shows. The pool of 40 Redis connections of the reader, which waits without a limit, is not that place; the section
on the pool size shows why. More connections lowered the rate reached by 13 percent
and slowed every lookup. The latency alert is therefore the one alert that sees a saturated process with
small vectors, and only when enough requests are in flight.

## What it does not show

- Callers with unlimited connections. The load generator keeps at most 4 workers times
  `min(connections, rate per worker / 10)` requests on the wire: 52 at 500 req/s, and 128 or 600 at 6,000
  req/s with the default or with `--connections 512`. The run with 768 numbers could not be widened, because
  13 connections per worker are the limit at that rate. Real callers may open more.
- Where exactly the wait sits. The pool is ruled out as the main cause and the process runs at 0.91 to 0.97
  cores, but the CPU of Redis and of the Docker network was not measured.
- The waiting time of callers. The client latency (p50 of 29.2 s and 38.7 s
  in the queue of the generator) appears in no metric of the service, and no alert covers it.
- A second run of each overload, and the time an alert needs to resolve after an overload. The load ran to the end.
- The reason for the `backend_error` entries outside the outage in run 1 (375 / 50 in two windows, none in run 2)
  and for the different load times of Redis after the start (3.2 s and 1.2 s until `ok`,
  `BusyLoadingError` for 11,530 and 390 entries). Both are open.
- Delivery. The states come from the API of Prometheus. Alertmanager and a channel are not part of the drill.
- A crashed Redis (`docker compose stop` is a clean shutdown), a slow Redis without a stop, Cassandra (the endpoint
  served Redis only when the drill ran, ADR-033 added Cassandra later), vectors with varied values and the Compose service under the same load.
- Numbers for a service level objective. These are runs on one laptop (Apple M4 Pro), one process and one Redis.
