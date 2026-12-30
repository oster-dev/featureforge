<a id="top"></a>

<div align="center">
  <img src="images/header-observability.svg" alt="FeatureForge observability: metrics, dashboards and alert rules of the serving and the streaming path" width="100%">
</div>

# Observability of the serving and the streaming path

<div align="center">

[Start](#start) · [Metrics](#metrics) · [Streaming commands](#streaming-commands) · [Dashboard](#dashboard) · [Watching a benchmark](#watching-a-benchmark) · [Latency panel](#what-the-latency-panel-measures) · [Event loop lag](#event-loop-lag) · [Limits](#limits)

</div>

Prometheus and Grafana run in the Compose stack next to the feature service.

> [!NOTE]
> The alert rules cover the serving path, the streaming path (the Flink targets and the
> streaming commands), the embedding endpoint and the table maintenance. The stores export no metrics, the
> default Alertmanager reaches only a webhook sink (a Slack channel is optional), and a command that was
> never started raises nothing. A broker that is down is reported by `StreamBrokerUnreachable`.
> See [Streaming alerts](#streaming-alerts).

```mermaid
flowchart LR
    CLIENT["Client or<br/>benchmark"] -->|"POST /v1/features/lookup"| SVC["Feature service<br/>port 8080"]
    BENCH["Benchmark service<br/>on the host, port 18080"]
    SVC -->|"GET /metrics"| PROM["Prometheus<br/>scrape every 5 s,<br/>keeps 7 days"]
    BENCH -.->|"job feature-service-benchmark,<br/>up only during a run"| PROM
    PROM --> GRAF["Grafana dashboard<br/>FeatureForge feature serving"]
```

## Start

```bash
docker compose up -d --build feature-service prometheus alertmanager alert-sink grafana
python scripts/smoke_feature_service.py
```

| Component | Address | Notes |
|---|---|---|
| Feature service | http://127.0.0.1:8080 | `/metrics`, `/readyz`, `/healthz` |
| Prometheus v3.16.0 | http://127.0.0.1:9090 | scrapes every 5 s, keeps 7 days |
| Alertmanager v0.35.1 | http://127.0.0.1:9093 | routes the alerts to the alert sink |
| Alert sink | http://127.0.0.1:9095/alerts | keeps the last 200 notifications in memory |
| Grafana 13.4.0 | http://127.0.0.1:3000 | anonymous viewers, admin password from `GRAFANA_ADMIN_PASSWORD` (default `admin`, local only) |

All ports are bound to 127.0.0.1. The dashboard "FeatureForge feature serving"
and the Prometheus data source are provisioned from files in `docker/grafana`.

## Metrics

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `featureforge_lookup_duration_seconds` | histogram | `backend` | time inside one lookup |
| `featureforge_lookup_entries_total` | counter | `backend`, `status` | entries returned, by `ok`, `missing`, `stale`, `backend_error` |
| `featureforge_lookup_requests_total` | counter | `outcome` | requests by `ok`, `request_error`, `fail_policy` |
| `featureforge_embedding_entries_total` | counter | `backend`, `status` | embedding entries returned, by `ok`, `missing`, `stale`, `backend_error` |
| `featureforge_embedding_requests_total` | counter | `outcome` | embedding requests by `ok` and `request_error`. `fail_policy` exists as a label value and stays zero, because embeddings have no fail policy |
| `featureforge_embedding_lookup_duration_seconds` | histogram | `backend` | time spent on one embedding lookup, measured inside the lookup |
| `featureforge_embedding_search_duration_seconds` | histogram | - | time spent on one similarity search, measured inside the search |
| `featureforge_embedding_search_requests_total` | counter | `outcome` | similarity search requests by `ok`, `request_error` and `overload` (503, more than 32 searches were waiting) |
| `featureforge_backend_errors_total` | counter | `endpoint`, `error_type` | `backend_error` entries by the class name of the exception |
| `featureforge_internal_errors_total` | counter | none | requests that ended in an unhandled error and answered 500 |
| `featureforge_embedding_index_vectors` | gauge | `embedding`, `version` | vectors in the similarity index |
| `featureforge_embedding_index_built_timestamp_seconds` | gauge | `embedding`, `version` | Unix time at which the similarity index was built, at the start of the service |
| `featureforge_event_loop_lag_seconds` | histogram | none | how late the event loop wakes a task that sleeps for 20 ms |
| `featureforge_redis_pool_acquire_seconds` | histogram | `pool` | how long a request waited for a Redis connection, with the opening of one if the connection was not connected |
| `featureforge_redis_pool_connect_seconds` | histogram | `pool`, `outcome` | how long it took to open a Redis connection, with `outcome` `ok` or `error` |
| `featureforge_redis_pool_hold_seconds` | histogram | `pool` | how long a request held a Redis connection, from the acquire to the release |
| `featureforge_gc_pause_seconds` | histogram | `generation` | how long one garbage collection of the interpreter took, by generation 0, 1 or 2 |

Every label has a small, fixed set of values. An entity id is never a label, and the serving
metrics use no feature name either.

The service logs a failed read with its traceback, at most once per 10 seconds for each place and
exception class, with the number of failures left out. A request above `--max-body-bytes`
(default 1 MiB) is answered with 413 and is not counted.

## Streaming commands

The materializer and the event writer are commands, not services. While they run with
`--metrics-port` they serve metrics on that port, and without the option they export nothing.
Prometheus scrapes them from the host as `host.docker.internal`: the job `materializer` on port
9101 and the job `event-writer` on port 9102. Both jobs are DOWN outside of a run.

The embedding materializer (ADR-030) is the exception: it is a Compose service with the profile
`materializer`. Prometheus scrapes it inside the Compose network as the job
`embedding-materializer` on port 9108, and the job is DOWN while the profile is not started. Its
metrics carry `component="materializer"` like those of the command above, and the `topic` label
tells them apart.

```bash
python -m featureforge.streaming.materialize_spec --spec feature_repo/specs/content_play_count_1h.yaml \
  --group-id materializer --metrics-port 9101
```

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `featureforge_stream_records_total` | counter | `component`, `topic`, `outcome` | records by outcome: `written`, `unchanged`, `stale` for the materializer, `appended`, `duplicate` and `rejected_*` for the event writer |
| `featureforge_stream_committed_offset` | gauge | `component`, `topic` | the next offset that was committed |
| `featureforge_stream_consumer_lag_records` | gauge | `component`, `topic` | the end offset that the consumer saw last, minus the next offset to read |
| `featureforge_stream_last_record_timestamp_seconds` | gauge | `component`, `topic` | Unix time at which the command read its last record |
| `featureforge_stream_last_poll_timestamp_seconds` | gauge | `component`, `topic` | Unix time of the last poll of the consumer loop. It stops growing when the loop hangs |
| `featureforge_stream_record_age_seconds` | gauge | `component`, `topic` | age of the last record at its processing, by its Kafka timestamp |

The lag comes from the end offset that the consumer cached with its last fetch, so it costs no
request to the broker. It is set at every commit and at every idle poll. The record age depends on
the timestamp that the producer set. For a replay of historical data it is the age of the data and
not a delay of the pipeline. The server listens on 127.0.0.1 unless `--metrics-host` says otherwise.

## Streaming alerts

| Alert | Severity | Fires when | Runbook |
|---|---|---|---|
| `FlinkTargetDown` | critical | the JobManager or the TaskManager cannot be scraped for 2 minutes | [flink-target-down](runbooks/flink-target-down.md) |
| `StreamCommandNotPolling` | critical | a command has not polled Kafka for more than 2 minutes | [stream-command-stalled](runbooks/stream-command-stalled.md) |
| `StreamBrokerUnreachable` | critical | a command reports no Kafka broker in state UP for 2 minutes | [stream-broker-unreachable](runbooks/stream-broker-unreachable.md) |
| `StreamCommandStopped` | critical | a command could be scraped within the last day and cannot be scraped for 2 minutes | [stream-process-stopped](runbooks/stream-process-stopped.md) |
| `StreamLagNotFalling` | warning | the lag is above 5,000 records and has not fallen for 10 minutes | [stream-command-stalled](runbooks/stream-command-stalled.md) |
| `StreamRecordsRejected` | warning | a streaming command rejects records for 10 minutes | [stream-records-rejected](runbooks/stream-records-rejected.md) |
| `StreamNoRecords` | warning | a materializer polls but has read no record for 30 minutes (the embedding materializer is left out) | [stream-command-stalled](runbooks/stream-command-stalled.md) |
| `FlinkNoRunningJob` | critical | no job runs for 2 minutes and one ran within the last day | [flink-target-down](runbooks/flink-target-down.md) |
| `FlinkJobRestarting` | warning | a job restarts more than 3 times in 10 minutes, for 5 minutes | [flink-target-down](runbooks/flink-target-down.md) |
| `FlinkCheckpointsFailing` | warning | checkpoints have failed in the last 10 minutes, for 10 minutes | [flink-target-down](runbooks/flink-target-down.md) |

The thresholds are starting values, not SLOs. The alerts about the poll time and the lag need a running command. The alert about a stopped
command needs a scrape within the last day, so a command that was never started raises nothing,
and a command that stays down for longer than a day is no longer reported. The dashboard "FeatureForge streaming path"
at [http://127.0.0.1:3000](http://127.0.0.1:3000) shows the targets, the lag, the records by outcome,
the time since the last poll, the age of the last record and the Flink metrics.

The event writer also stops when it finds an event with a known `event_id` and another payload.
`StreamCommandStopped` reports that too, and the cause is in
[event-identity-conflict](runbooks/event-identity-conflict.md).

## Embedding alerts

Five rules read the embedding metrics of the endpoint (`featureforge_embedding_entries_total`, `featureforge_embedding_lookup_duration_seconds` and `featureforge_embedding_search_duration_seconds`). The embedding materializer needs none of its own: its metrics carry `component="materializer"`, so the streaming alerts above cover it, and `StreamCommandStopped` names the job `embedding-materializer`. The threshold of the latency alert comes from the [measurement of the endpoint](benchmarks-embeddings.md#threshold-of-the-latency-alert).

| Alert | Severity | Fires when | Runbook |
|---|---|---|---|
| `EmbeddingServiceBackendErrors` | critical | more than 1 percent of the embedding entries are `backend_error` for 2 minutes | [embedding service](runbooks/embedding-service.md) |
| `EmbeddingServiceStaleEntries` | warning | more than 10 percent of the embedding entries are `stale` for 10 minutes | [embedding service](runbooks/embedding-service.md) |
| `EmbeddingServiceMissingEntries` | warning | more than half of the embedding entries are `missing` for 10 minutes | [embedding service](runbooks/embedding-service.md) |
| `EmbeddingServiceLatencyHigh` | warning | p99 of the embedding lookup duration above 50 ms for 5 minutes | [embedding service](runbooks/embedding-service.md) |
| `EmbeddingSearchLatencyHigh` | warning | p99 of the similarity search duration above 50 ms for 5 minutes | [embedding search](runbooks/embedding-search-slow.md) |

## Maintenance alerts

| Alert | Severity | Fires when | Runbook |
|---|---|---|---|
| `PushgatewayDown` | warning | the Pushgateway could be scraped within the last day and cannot be scraped for 2 minutes | [pushgateway-down](runbooks/pushgateway-down.md) |
| `TableMaintenanceStale` | warning | the last run of the table maintenance that ended without an error is more than 2 days old, for 10 minutes | [table-maintenance-stale](runbooks/table-maintenance-stale.md) |

The metrics come from `--pushgateway` of the table maintenance. The threshold is a starting value,
not an SLO. A table that was never maintained raises nothing, and the Pushgateway keeps the last
value of a table until someone deletes it.

## Dashboard

Five panels: whether the target is up, requests per second by outcome, the
lookup duration (p50, p95, p99), entries per second by status and the share of
entries that are not ok. The variable "Target" selects the scrape job. The event loop lag has no
panel yet. Query it in Prometheus.

## Watching a benchmark

`scripts/benchmark_feature_serving.py` starts its own service on the host
(port 18080). Prometheus scrapes it as the job `feature-service-benchmark`.
Select that target in the dashboard before a run. The target is DOWN outside of
a run, which is expected.

## What the latency panel measures

The histogram measures the time inside `FeatureServer.lookup`: the call to the store and
the assembly of the entries. It does not include HTTP parsing, validation of the
request body or the serialization of the response. For Cassandra it also leaves out the wait for a
thread of the pool. The Redis reader runs on the event loop and has no such wait. The benchmark reports two other numbers. Its service time counts from
the actual send until the response, and its latency counts from the time a
request was due. The three numbers differ by design, and the histogram is the
lowest of them.

| Number | Starts | Ends | Where |
|---|---|---|---|
| Lookup duration | Entry into `FeatureServer.lookup` | The entries are assembled | Histogram of the service |
| Service time | The request is actually sent | The response has arrived | Benchmark report |
| Latency | The request was due | The response has arrived | Benchmark report |

The buckets are 0.5, 1, 2.5, 5, 10, 25, 50, 100 and 250 ms. Prometheus
interpolates a quantile inside a bucket, so a p99 between 2.5 and 5 ms is an
estimate.

## Event loop lag

`featureforge_event_loop_lag_seconds` is a histogram of how late the event loop wakes a task that
sleeps for 20 ms. The service reads Redis on the event loop, so work that keeps the loop busy delays
every request behind it, and the socket timeout of the asynchronous client counts that delay too.
The lag measures the loop and not Redis. The task wakes about 50 times per second. On an idle loop that costs about 85 µs of CPU per wake-up, 0.41 percent of one core. The cost under load is not measured ([benchmarks.md](benchmarks.md), "Cost of the event loop lag watcher"). A lag that stays near zero while requests
fail with a timeout points away from the loop.

The lag depends on how long single requests keep the loop busy, so it follows the work per request
and not only the rate. With Redis and small requests (commit `4dc910e`, 90 s per rate, one uvicorn
process, 1,000,000 users) it stays low up to saturation:

| Offered rate | Achieved | Mean lag | p99 of the lag | Wakeups late by more than 50 ms |
|---|---|---|---|---|
| 1,000 req/s | 1,000 req/s | 0.030 ms | 1.9 ms | 0.00 % |
| 3,000 req/s | 2,999 req/s | 0.015 ms | 1.4 ms | 0.00 % |
| 4,000 req/s | 3,998 req/s | 0.143 ms | 3.0 ms | 0.00 % |
| 4,500 req/s, at saturation | 4,444 req/s | 1.425 ms | 8.1 ms | 0.00 % |
| 5,000 req/s, at saturation | 4,445 req/s | 1.457 ms | 7.5 ms | 0.00 % |

A process that is saturated by small requests therefore does not fire `FeatureServiceEventLoopLate`.
Larger answers do. In the overload drills of the embedding endpoint the p99 of the lag at saturation
was 7.5 ms with 8 numbers per vector, 24.0 ms with 128 and 99.0 ms with 768, and only the last run
fired the alert ([drill report](drills/embedding-endpoint.md)). Read the CPU of the process and the
lookup duration together with the lag, as in the [runbook](runbooks/feature-service-slow.md). No run
contained a timeout burst, so the lag during a burst is not measured. The method, the raw data and
the limits are in [benchmarks.md](benchmarks.md), "Event loop lag by rate".

## Alert rules

`docker/prometheus/alerts.yml` holds 25 rules: the eight for the serving path below, the ten of
[Streaming alerts](#streaming-alerts), the five of [Embedding alerts](#embedding-alerts) and the two of [Maintenance alerts](#maintenance-alerts). Prometheus loads them in the
Compose stack and lists them at [http://127.0.0.1:9090/alerts](http://127.0.0.1:9090/alerts). There
is an Alertmanager that routes each alert to a webhook sink, see [Notification](#notification). The thresholds are starting values, not SLOs.

| Alert | Severity | Fires when | Runbook |
|---|---|---|---|
| `FeatureServiceDown` | critical | the target `feature-service` is down for 1 minute | [down](runbooks/feature-service-down.md) |
| `FeatureServiceBackendErrors` | critical | more than 1 percent of the entries are `backend_error` for 2 minutes | [backend errors](runbooks/feature-service-backend-errors.md) |
| `FeatureServiceRequestsFailing` | critical | requests fail by the fail policy for 2 minutes | [backend errors](runbooks/feature-service-backend-errors.md) |
| `FeatureServiceStaleEntries` | warning | more than 10 percent of the entries are `stale` for 10 minutes | [stale entries](runbooks/feature-service-stale-entries.md) |
| `FeatureServiceMissingEntries` | warning | more than half of the entries are `missing` for 10 minutes | [stale entries](runbooks/feature-service-stale-entries.md) |
| `FeatureServiceInternalErrors` | warning | requests answer 500 for 5 minutes | [backend errors](runbooks/feature-service-backend-errors.md) |
| `FeatureServiceLatencyHigh` | warning | the p99 of the lookup duration is above 25 ms for 5 minutes | [slow](runbooks/feature-service-slow.md) |
| `FeatureServiceEventLoopLate` | warning | the p99 of the event loop lag is above 50 ms for 5 minutes | [slow](runbooks/feature-service-slow.md) |

Two runbooks have no alert of their own: [slow store](runbooks/store-slow.md) for a store that
answers slowly, and [spec rollback](runbooks/spec-rollback.md) for going back to the previous
version of a feature spec.

`docker/prometheus/alerts_test.yml` has a case in which every rule fires and one healthy case in
which none does. Run them with `promtool`:

```bash
docker run --rm --entrypoint promtool -v "$PWD/docker/prometheus:/etc/prometheus:ro" \
  prom/prometheus:v3.16.0 test rules /etc/prometheus/alerts_test.yml
```

How the alerts behaved when a component was really stopped is recorded in the
[recovery drills](drills/README.md).

## Notification

Prometheus sends every firing alert to the Alertmanager (`docker/alertmanager/alertmanager.yml`,
[http://127.0.0.1:9093](http://127.0.0.1:9093)). The Alertmanager groups the alerts by name and posts them to the
alert sink (`docker/alert-sink/alert_sink.py`, port 9095), which keeps the last 200 notifications in memory.
`GET http://127.0.0.1:9095/alerts` lists them. The sink stands in for a real channel: a receiver for
email, chat or a pager needs credentials that do not belong in the repository.

An optional override, `docker/compose.alerts.yml`, adds a Slack incoming webhook. The URL is read from a local
secret that git ignores. A synthetic alert reached Slack as firing after 5.1 s and as resolved after 30.3 s
([alert delivery](alert-delivery.md)). The default stack and CI do not use it.

Measured on one laptop with the Pushgateway stopped (`docker compose stop pushgateway`): the sink
received `PushgatewayDown` after 130 s, which is the 2 minutes of `for` plus one evaluation and the
group wait, and the resolved message 30 s after the restart.
`tests/integration/test_alertmanager.py` checks that Prometheus lists the Alertmanager and that an
alert posted to the Alertmanager reaches the sink. It does not start a real rule.

## Limits

- Without the Slack override the Alertmanager reaches only a webhook sink, so no one is notified. There is no
  on-call rotation and no acknowledgement. A command that was never started raises
  nothing, and the alert for a stopped command ends after one day.
- The Flink job exports only the built-in metrics of the reporter, none of its own, for example for
  late events. The stores export no metrics.
- The 422 for a body that fails validation and the 413 for a large body are not counted,
  because they happen before the handler.
- The Flink job alerts use metric names of the Flink Prometheus reporter. Their rule tests use
  synthetic series; they have not been checked against a running cluster.
- No metrics of Redis or Cassandra themselves.
- The metrics cost about 3 percent of the saturation (see
  [benchmarks.md](benchmarks.md), "Change 3").
- The screenshot was taken during a benchmark run with the stack and a browser
  open, on a laptop. The left curve is an earlier run. Such a run is a
  demonstration and not a measurement: Prometheus, Grafana and the browser
  compete for the same CPU. The tail of the two runs with the stack open was
  worse than in the clean runs at 3000 req/s (p99 6.88 and 20.44 ms against
  5.80 to 9.16 ms, p99.9 21.03 and 115.56 ms against 11.82 to 15.19 ms, see
  [benchmarks.md](benchmarks.md)). These numbers are from the runs of that day, before the
  Redis read moved to the event loop. Stop the stack before a benchmark that is
  meant to be recorded: `docker compose stop prometheus grafana`.

![Dashboard during a benchmark run](images/feature-serving-dashboard.png)

---

<div align="center">

[README](../README.md) · [Architecture](../ARCHITECTURE.md) · [Status](../STATUS.md) · [Benchmarks](benchmarks.md) · [ADR-016](adr/ADR-016-feature-serving.md)

<a href="#top">Back to top</a>

</div>

## Redis pool and garbage collector

The overload drill (embedding endpoint, dim 8, 6000 req/s, 512 connections, 40 pool connections) loses requests to the 50 ms socket timeout in bursts. The pool and GC metrics show where.

- `featureforge_redis_pool_acquire_seconds` is the wait for a free connection. The pool itself does not limit the wait, so the overload queues here. Since the request deadline (`--deadline-ms`) the wait ends with a `TimeoutError`. In the first run the mean was 115 ms and 94 % of the requests waited more than 50 ms, while the 40 connections were held only about half of the time. A larger pool does not help.
- `featureforge_redis_pool_connect_seconds` counts the reconnects. In the first run 127 requests timed out and the pool opened 127 connections, none failed and none took more than 50 ms. A reconnect follows a timeout, it does not cause one.
- `featureforge_redis_pool_hold_seconds` shows the time of the timeouts. 162 holds took more than 50 ms, all of them in the five steps of 5 s with failed requests.
- `featureforge_gc_pause_seconds` showed that a full collection (generation 2) took 21 ms on average and 76 of 1145 took more than 25 ms. A bursts hits all held connections at once, up to 40, the pool size. In the second run 7 of 8 bursts had a collection of more than 25 ms in the same step of 5 s, which happens in 29 % of all steps.

`freeze_startup_heap()` calls `gc.freeze()` before the service serves, so full collections no longer visit the objects of the start.

| Run | Freeze | Failed requests | Bursts | Generation 2, mean | Generation 2, over 25 ms |
|---|---|---|---|---|---|
| 20261222T170002Z | no | 127 | 5 | not measured | not measured |
| 20261222T172633Z | no | 178 | 8 | 21.04 ms | 76 |
| 20261222T174706Z | yes | 0 | 0 | 9.35 ms | 3 |
| 20261222T182120Z | yes | 40 | 1 | 9.44 ms | 0 |

The freeze removed the bursts that coincide with a collection. One burst of all 40 held connections in the last run had no collection of more than 25 ms and no wake-up later than 25 ms, and two earlier bursts were the same. Their cause is open: Redis, the Docker network or the system. In the first run the Redis log shows only the two snapshots of the seeding, so no fork. Generations 0 and 1 take about 9 % of the run time (71 s of 795 s) and the freeze does not change them.
