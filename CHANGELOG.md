# Changelog

All notable changes, by topic. The delivery status and every known limit are in
[STATUS.md](STATUS.md), and single decisions are in [docs/adr](docs/adr/).

## Unreleased

- ML workflow: `python -m featureforge.ml.promotion promote` makes a registered version the alias `champion` only if its log loss is strictly lower than that of the current champion on the test rows of the new version (both models are scored on the same rows). It refuses if the label, a feature version or the dataset differs, or if the champion has a later `test_start`. `rollback` moves `champion` back to `previous`. A dataset or a model that cannot be read is refused, and nothing is written. No service reads `champion` yet ([ADR-018](docs/adr/ADR-018-ml-workflow.md)).
- The generic job has `--close-empty-windows` (off by default): after the last window with events of a key it publishes one record with the empty values, so that serving does not keep the last non-zero value ([ADR-034](docs/adr/ADR-034-empty-windows.md)).
- Spark backfill: a repeated observation no longer multiplies the values. A division by zero in a derived value is null in the reference, the Flink job and the Spark backfill.
- Spec versions: the topic, late topic, consumer group and operator uids of the generic job follow the spec version. Names and records of version 1 are unchanged. A spec of version 2 or later gets new names and uids, and its records carry `spec_version`, so update readers before starting such a job. `published_as_of` reads only the rows of the version it is asked for, and the play-count key prefix of `featureforge-online` follows the spec version by default.
- The feature materializer settles every `--commit-interval-seconds` (default 5) and on `SIGTERM`, waits on an empty topic in continuous mode and skips rejected records. More than `--max-consecutive-rejected` (default 100) in a row stop it.
- Training on a `published_as_of` dataset uses only the rows where every feature was `present` and logs `split_unpublished_rows`. This favours active entities.
- Dependencies: CI and the images install from `uv.lock` (`scripts/ci/install_locked.sh`; Feast 0.69.0, redis-py 5.3.1, PyArrow 24.0.0, MLflow 3.19.0, PySpark 3.5.10). Without a lock the resolution had given Feast 0.58.0 and redis-py 4.6.0. The Flink and MLflow images are pinned (MLflow image tag 3.18.1), and the Kafka connector JAR is checked against a checksum.
- The serving service answers 413 above `--max-body-bytes` (1 MiB) and 422 for over-long entity values or names, invalid Unicode and a `reference_time` outside the range (was 500). Validation errors no longer echo the input.
- A Redis lookup ends at `--deadline-ms` (default: the budget, wait for a connection included) with `backend_error` / `TimeoutError` per entry. Behaviour change: under overload, requests that were answered late now report errors. A Cassandra request that waited for a worker thread longer than the budget does not read any more.
- Probes and `/metrics` no longer wait for worker threads, and more than 32 waiting searches answer 503.
- Backend errors are logged (rate limited) and counted (`featureforge_backend_errors_total`), as are internal errors (`featureforge_internal_errors_total`). Requests of the `fail` policy are in the entry and duration metrics.
- Similarity search scores are correct for very long vectors.
- Seven new alerts (25 in total): `FeatureServiceMissingEntries`, `FeatureServiceInternalErrors`, `EmbeddingServiceMissingEntries`, `FlinkNoRunningJob`, `FlinkJobRestarting`, `FlinkCheckpointsFailing`, `StreamNoRecords`. The Flink job alerts are not checked against a running cluster.
- Long-running Compose services have a restart policy.
- CI requires the online and offline parity test, which now compares every user and content item of the snapshot, runs the quickstart against the service image and builds the images. The failure simulation of the materialization gate now feeds it a bad value. Spark tests need Java 17 and are skipped with a reason without it, except in CI.
- ADR-034 (proposed) describes the values of windows that become empty. Nothing of it is implemented.
- The documents state what their evidence shows: the guarantee table, the cause of the rare Cassandra timeouts (open), the scope of the similarity search measurements, the evidence that is not committed, and the current serving benchmark results at the top of [docs/benchmarks.md](docs/benchmarks.md).
- The embedding benchmark runs against Cassandra. `scripts/benchmark_embedding_serving.py --backend cassandra` seeds its own keyspace `ff_loadtest_embeddings`, flushes it, waits until no compaction is pending and reports the same columns as for Redis. One service process completes 2,393–2,413 req/s with dimension 8, 1,255–1,265 with dimension 128 and 417–497 with dimension 768, and the highest rate with a p99 up to 25 ms is 1,500, 1,000 and 200 req/s (Redis: 4,000, 1,000 and 300). In 8 of 66 runs below saturation 0.017 percent of the requests ended with `OperationTimedOut`, and the overload of dimension 768 fails 14.2–31.2 percent of the entries (Redis: 3.7–6.0) ([benchmarks](docs/benchmarks-embeddings.md#cassandra), [ADR-033](docs/adr/ADR-033-embedding-cassandra-reader.md)).
- `make quickstart-embeddings` starts Redis, writes two demo vectors for `user_embedding` through the Redis store, starts a second `featureforge-serve` with `--embeddings-dir` on port 8081 for the length of the run and asks it about three users: a fresh vector (`ok`), one older than the freshness SLO of 24 h (`stale`, the vector is still returned) and one that was never written (`missing`). The Compose service does not serve embeddings, and the Compose file stays as it is.
- The documents agree with 1.1.0. The blueprint no longer calls the similarity search not built, STATUS counts eighteen alert rules everywhere and lists the limits of embeddings on Cassandra and of the similarity index, and the runbook of the embedding endpoint covers Cassandra.

## 1.1.0

- The embedding endpoint reads from Cassandra. When the feature specs name Cassandra, `--embeddings-dir` serves the embedding specs of the directory through the same session and keyspace, with one query per entity partition and a status per vector as for Redis. `--embeddings-index` is refused with Cassandra, because the index loads its vectors from Redis ([ADR-033](docs/adr/ADR-033-embedding-cassandra-reader.md)). Seven integration tests against Cassandra are part of the Cassandra CI job. The latency of this path is not measured, and the materializer still writes Redis only.
- The similarity index keeps its rows in the ascending order of their entity values, so the position of a row is its rank. It needs no rank table and no dictionary from entity value to position, and it takes `4 x numbers + 4` bytes per vector. A service with 4,000,000 vectors of 8 numbers held 1,110 MB after its start, against 1,411 MB before (one run each), and the latency of the search did not change in the benchmarks ([benchmarks](docs/benchmarks-embeddings.md#similarity-search)).
- The exact similarity search is measured and recorded in ADR-032. `scripts/benchmark_embedding_search.py` runs one size per process and measures the latency, the size of the index and the peak memory, and with `--redis-url` the load of the index from Redis. At 128 numbers per vector the p99 stays under 50 ms up to 4,000,000 vectors and exceeds it at 6,000,000, and Redis memory and the start reach their limits earlier ([benchmarks](docs/benchmarks-embeddings.md#similarity-search)). A search over many equal scores no longer sorts them all: one query over 1,000,000 identical vectors took 134.7 ms before and takes 6.6 ms now. Concurrent searches are measured: up to 4 did not change the p99 of the lookup, and 16 raised it from 5.3 to 13.5 ms ([benchmarks](docs/benchmarks-embeddings.md#concurrent-searches)). `EmbeddingSearchLatencyHigh` reads the duration of the search and has a runbook and a `promtool` test. A drill overloads the search with 16 clients on 4,000,000 vectors and shows the alert pending after 30 s and firing after 330 s ([drill](docs/drills/embedding-search-overload.md)).
- The embedding endpoint can serve a similarity search. With `--embeddings-index` the service
  reads the vectors of every embedding spec from Redis at its start and answers
  `POST /v1/embeddings/search` with the top k by cosine or dot product, exactly and from
  memory, for a vector or for the vector of an entity. `--index-max-vectors` (default
  1,000,000) stops the start instead of cutting the index. The answer states the size and
  the age of the index, and the service exports the duration of a search and the size and
  build time of each index. The index is not refreshed while the service runs, and its
  latency and memory are measured ([benchmarks](docs/benchmarks-embeddings.md#similarity-search)).
- The history join benchmark has `--hot-share PERCENT`, which moves a share of the versions and
  of the observations to one entity. With one entity holding 50 percent of 20 million versions
  the sorted join takes 11.35 s, against about 6.7 s without it. With 20 million versions and
  20 per entity it is 58 to 62 percent slower than the earlier formulation at 100,000
  observations and 15 to 34 percent faster at 5,000,000. A prefilter of the versions was
  tested and not adopted ([benchmarks](docs/benchmarks-history-join.md)).
- The Spark history join (`published_as_of_frame`) sorts the versions and the observations
  of one entity together and takes the last version before each observation, instead of
  pairing every observation with every earlier version. The result equals the earlier one.
  At 50 million versions it takes 9.6 s with 1000 versions per entity instead of 36.5 s,
  and 11.9 s instead of about 8 s with 20 ([benchmarks](docs/benchmarks-history-join.md)).
- The history join benchmark has its query plan read and its numbers measured again.
  `scripts/benchmark_history_join.py` spreads the observation times over the whole span (they
  covered 29 of 168 hours at 1,000,000 observations) and has `--explain` and `--conf`. At 50
  million versions the join takes 10.1 s, 12.6 s and 36.5 s with 20, 200 and 1000 versions per
  entity ([benchmarks](docs/benchmarks-history-join.md)). The numbers in
  `docs/releases/v1.0.0.md` come from the earlier generator.
- The two streaming wrappers (`RedisUserPlayCountStore`, `RedisUserSkipRateStore`) read their spec from `FEATUREFORGE_SPECS_DIR` when it is set, and a missing spec raises a `FileNotFoundError` that names the path and the variable. Without the variable they still read `feature_repo/specs` of the checkout.
- The documents agree with `main` again. They state nine CI jobs, 38 Flink test modules and eleven recovery drills, and they describe the optional Slack channel, the 48-hour soak, the table maintenance, composite keys on the Redis path and the embedding path as delivered, with the open part of each. `test_docs_counts.py` now checks the CI jobs and the Flink modules too, and reads `docs/DESIGN.md`, `docs/demo.md` and the drill graphic. In `hero.svg` the box of the training dataset no longer overlaps the `missing` status.
- The spec validator rejects a `freshness_slo` that is not greater than `lateness.watermark_delay + window.slide`. A window is emitted after the watermark passes its end, so with a SLO of 5 minutes and a watermark delay of 10 minutes the service could never return `ok` for a streaming feature. A 25-minute run of the whole stack returned 269 `ok` and 44,270 `stale` answers. The three shipped specs use 15 minutes now.
- A 48-hour soak of the whole stack (`scripts/soak_full_stack.py`, [result](docs/soak-full-stack.md)) on the default configuration: no restart and no error, the dedupe state grows to 312 MB in 24 hours and stays flat for the next 24 hours, freshness 605 to 666 s against an SLO of 900 s.
- The embedding materializer (ADR-030) runs as a Compose service with the profile `materializer`, a health check, a history volume and the Prometheus job `embedding-materializer`. It settles its history and its offset on an interval and on SIGTERM. At its start it waits for the first record of an empty topic and for the group coordinator, for up to 60 s. `StreamCommandStopped` covers the new job.
- `scripts/smoke_embedding_materializer.py` checks the service on fresh volumes in a Compose project of its own: it waits on an empty topic without a restart, writes the history rows of the six records that the producer sends and resumes at its committed offset after a restart. The CI job `embedding-materializer-smoke` runs it.
- `python -m featureforge.streaming.produce_embedding` writes deterministic embedding records into the topic of an embedding spec: N entities with K updates each, unit-length float32 vectors from one seed, and the last round at `--end`. Every record passes the parser of the materializer before the send, and the exit code is 1 when a delivery fails. The smoke check uses it.
- `EmbeddingServiceBackendErrors` and `EmbeddingServiceStaleEntries` read the embedding metrics of the endpoint (ADR-028) and have a runbook and a `promtool` test each. The documents count eighteen alert rules.
- A drill, `scripts/drill_crash_loop.py`, brings the embedding materializer into a restart loop with one record that the parser refuses. Docker started it 19 times in 10 minutes with pauses of up to 60 s, and `StreamCommandStopped` fired 135 s to 140 s after the fault, as after a stop. The documents count eleven recovery drills.
- The embedding materializer settles its pending evidence and its offset before it raises on a record that the parser refuses. The committed offset then stands on that record, and skipping it with `kafka-consumer-groups --reset-offsets` loses no history row. Before the change a skip lost the 2 rows of the records between the committed offset and the refused one (ADR-030).
- A drill, `scripts/drill_poison_record.py`, skips a refused record with an offset reset and compares the rows of the history. `stream-process-stopped.md` has the steps.
- The embedding materializer counts and skips a record that the parser refuses, with the outcomes
  `rejected_tombstone`, `rejected_invalid_encoding`, `rejected_invalid_json` and
  `rejected_embedding_contract_violation`, and it stops after more than `--max-consecutive-rejected`
  (default 100) of them in a row (ADR-031). `StreamRecordsRejected` covers them.
- The drill `scripts/drill_poison_record.py` now measures this skip. With one refused record the service
  is not restarted, the count in Prometheus is 1, the group has caught up 7.0 s after the last record, no
  history row is missing and no alert is active. With three refused records 20 s apart
  `StreamRecordsRejected` is `pending`. The report keeps the measurement of the offset reset from before
  ADR-031.
- `scripts/benchmark_embedding_serving.py` measures `POST /v1/embeddings/lookup` at fixed request rates with 8, 128 and 768 numbers per vector ([report](docs/benchmarks-embeddings.md)). One process answers 4,000 req/s with 8 numbers, 1,000 with 128 and 300 with 768 at a client p99 up to 25 ms, and it saturates at about 5,700, 2,040 and 470 req/s. Past the limit the service keeps answering with status 200 and fails entries with a `TimeoutError`, 3.7 to 6.0 percent of them at 768 numbers and 500 req/s. `EmbeddingServiceLatencyHigh` fires at a p99 of the lookup duration above 50 ms for 5 minutes, the default budget of the service. The documents count eighteen alert rules.
- A drill, `scripts/drill_embedding_endpoint.py`, runs the embedding endpoint under constant load with a stopped Redis and with an overload ([report](docs/drills/embedding-endpoint.md)). With Redis stopped for 180 s at 1,000 req/s every entry is a `backend_error`, and `EmbeddingServiceBackendErrors` is pending 30.6 to 30.7 s after the stop, fires after 146.4 to 151.3 s and resolves 132.0 to 137.1 s after the start. At 768 numbers and 500 req/s, 4.4 percent of the entries time out and three alerts fire: `EmbeddingServiceBackendErrors` after 180.9 s, `EmbeddingServiceLatencyHigh` after 320.2 s (pending after 15.7 s, then a `for` of 5 minutes) and `FeatureServiceEventLoopLate` after 341.6 s. At 8 numbers and 6,000 req/s the process is at its limit. With at most 128 requests in flight no alert becomes pending, and with up to 600 only `EmbeddingServiceLatencyHigh` fires, after 313.7 s, while 0.007 percent of the entries fail. The documents count ten drills.
- `featureforge-serve` takes `--redis-pool-size` (default 40) for the connections of the embedding endpoint to Redis, and the benchmark and the drill pass it on. At 8 numbers, 6,000 req/s and up to 600 requests in flight a pool of 200 instead of 40 raised the rate reached by 8 to 15 percent (5,449 against 4,732 and 5,031 req/s), left the lookup p99 in the top bucket of 250 ms and more than doubled the failed entries (3,930 against 1,585 and 1,735), so the pool is not where the lookups wait ([drill](docs/drills/embedding-endpoint.md)).
- The embedding drill records the lag of the event loop (mean, p99, share of wake-ups later than 50 ms and wake-ups per second) for the steady part of an overload, for the baseline of an outage and for every minute. At 8 numbers the p99 of the lag is at most 1.7 ms up to 4,000 req/s and 18.2 ms at 6,000 req/s with 600 requests on the wire, below the 50 ms of `FeatureServiceEventLoopLate`. Entries also fail at 1,000 and 4,000 req/s, so the rare timeouts do not come from saturation alone ([drill](docs/drills/embedding-endpoint.md)).
- The lag of the event loop at saturation grows with the work per request. With 128, 128 and 52 requests on the wire the p99 of the lag is 7.5 ms at 8 numbers, 24.0 ms at 128 and 99.0 ms at 768 (mean 1.2, 4.6 and 43.9 ms), and only the last run fires `FeatureServiceEventLoopLate`. For small and medium vectors the latency alert is the one that sees a saturated process ([drill](docs/drills/embedding-endpoint.md)).
- The benchmark of the feature service records the lag of the event loop of each run (`event_loop_lag` in the JSON). A series of six runs from 1,000 to 5,000 req/s has a p99 of the lag of 7.5 to 8.1 ms at saturation, so `FeatureServiceEventLoopLate` does not see a process that is saturated by small requests. The text of the alert, the runbook and the lines about timeout bursts say so ([benchmarks](docs/benchmarks.md)).
- The CPU cost of the event loop lag watcher was measured on an idle loop: about 85 µs per wake-up, 0.41 percent of one core. A script in `scripts/` repeats the measurement ([benchmarks](docs/benchmarks.md)).
- The service exports how long a request waits for a Redis connection, how long it takes to open one and how long a connection is held (`featureforge_redis_pool_*`, one label per pool). The cause of the rare timeouts is still open ([observability](docs/observability.md)).
- The service exports the pauses of the garbage collector (`featureforge_gc_pause_seconds`, by generation).
- The service freezes the objects of its start before it serves. In the overload drill (dim 8, 6000 req/s, 512 connections) two runs without it lost 127 and 178 requests in 5 and 8 bursts, two runs with it lost 0 and 40 in 0 and 1 burst. The cause of the rare remaining burst is open ([observability](docs/observability.md)).

## 1.0.0

- Spec-driven streaming: one generic Flink job, a spec-driven store and materializer, and the
  operators count, sum, avg, min, max, ratio, `last_k` and `approx_distinct`
  (ADR-008, ADR-009, ADR-017).
- Per-partition watermarks and one source subtask per partition in the generic Flink job, so
  `--parallelism` takes effect, and a throughput benchmark at parallelism 1, 2 and 4
  (ADR-019).
- A publish latency benchmark per Flink parallelism (`scripts/benchmark_publish_latency.py`, [benchmarks](docs/benchmarks-streaming.md)) at 10, 40 and 50 events/s on one laptop: parallelism 1 and 2 fall behind at 50 events/s, parallelism 4 keeps up, and its latency varies by about 2.5 s between runs with the cause open.
- Composite entity keys on the streaming path: encoding and decoding of several entity values,
  the record contract, the Flink plan and job, the Redis store, the materializer and serving,
  with a test that compares the Flink output of such a spec with the Spark backfill (ADR-022).
- The Feast batch path stays as a labelled baseline for the comparison. Publishing a backfill
  through the store protocol and bootstrapping a new feature move to v1.1 (ADR-021).
- Time model, publication history and published-as-of retrieval (ADR-010, ADR-011).
- Label specs and training datasets in two modes, with an Arrow batch loader (ADR-012, ADR-014).
- An Iceberg event fact store with an idempotent writer (ADR-015).
- Compaction of the settled days of the Iceberg event table with Spark, with a dry run
  (`python -m featureforge.streaming.table_maintenance`, ADR-020).
- Tags for training datasets: `build-training-dataset` tags the snapshots it pins and names the
  tag in the manifest as `pin_tag`, and `python -m featureforge.streaming.snapshot_tags` lists
  and removes the tags (ADR-020).
- Snapshot expiry for the event table: `table_maintenance --expire` expires the snapshots older
  than two days after the compaction, keeps the newest ten and every tagged snapshot, and
  `--dry-run` lists the candidates (ADR-020).
- `python -m featureforge.streaming.snapshot_tags adopt --manifest PATH` tags the snapshots of a
  dataset that was built before the tags, so that the expiry keeps them (ADR-020).
- Orphan files of the event table: `table_maintenance --orphans list` names the files in the
  table location that no snapshot references and that are older than 72 hours, `--orphans
  delete` removes them, and `--dry-run` lists only (ADR-020).
- `table_maintenance --measure` prints the data files, the data files that any snapshot holds
  and the snapshots of the event table before the first step and after the last (ADR-020).
- Maintenance of one history table: `table_maintenance --history-table NAME` runs the
  compaction, the expiry, the orphan removal and the measurement on that table. The compaction
  groups the history by the day of `published_at`, and a run without the option maintains the
  event table as before (ADR-020).
- A Pushgateway for the maintenance: `table_maintenance --pushgateway` pushes the file counts of
  a run, and the Compose stack runs the Pushgateway that Prometheus scrapes (ADR-020).
- Two alerts for the maintenance, each with a runbook and a `promtool` test:
  `TableMaintenanceStale` fires when the table maintenance stops succeeding and
  `PushgatewayDown` when its Pushgateway cannot be scraped (ADR-020).
- The table maintenance as a Metaflow flow (`flows/table_maintenance.py`, ADR-020).
- The `OnlineStore` protocol with Redis and Cassandra behind one contract suite (ADR-013).
- A feature serving service with a status per entry, metrics, a dashboard and a benchmark tool
  (ADR-016).
- A CPU profile of the feature service per thread and per function
  (`scripts/profile_feature_serving.py`, ADR-016).
- A quickstart, a dev container and a tour notebook.
- An ML workflow: a time split without a label leak, a Metaflow flow, MLflow tracking and a
  registry gate, and a staging stack with S3-compatible storage and PostgreSQL (ADR-018).
- Observability for the streaming path: metrics of the materializer, the event writer and Flink, a
  Grafana dashboard, and eighteen alert rules with a runbook and a `promtool` test each.
- Two runbooks without an alert of their own: a slow store, with the Redis baseline of the dev
  stack, and a spec rollback, which the spec upgrade drill covers with a rollback scenario.
- Eleven recovery drills with a report each: a JobManager loss, a TaskManager loss under load, a Kafka
  broker restart and outage, Redis and Cassandra stopped under load, and an online store stopped
  under the materializer, and a spec upgrade with two versions side by side, with a rollback scenario.
- A 30 h soak of the generic Flink job at a constant rate with deliberate redeliveries: the window
  sums were exact, nothing restarted, and the state stopped growing at the 24 h dedupe TTL
  (311.8 MB) (`scripts/soak_stream_job.py`, [report](docs/benchmarks/soak-stream-job.md)).
- A reconnection delay for the Cassandra connection: the serving entries are `ok` again 16 to 18 s
  after Cassandra starts, before 55 to 257 s.
- Eight CI jobs, with an ML staging job, a Prometheus rules job and a test that fails when an
  integration test module is in no CI list.
- A profile of the sliding-window cost and the effect of the state cache (#210 to #212).
- A limit `opentelemetry-api<1.46` in `pyproject.toml`. Version 1.46.0 breaks the native
  telemetry of FastAPI 0.142 and later, and every request fails in `get_logger()`. Remove the
  limit when FastAPI or OpenTelemetry fixes it.
- CI starts the integration jobs without waiting for the baseline job, runs the Flink job in three
  shards, restarts the TaskManager only before modules that use Flink, and retries the Flink image
  downloads with a longer delay (#213).
- An Alertmanager and a webhook sink in the Compose stack: Prometheus sends its alerts to the
  Alertmanager, which posts them to the sink, with an integration test and an `amtool` check in CI
  ([observability](docs/observability.md#notification)).
- A read-only catalog over the feature specs and the label specs (`featureforge catalog`,
  ADR-023).
- A benchmark of the Spark history join and the Spark backfill up to 50 million rows on one laptop
  (`scripts/benchmark_history_join.py`, [benchmarks](docs/benchmarks-history-join.md)).

## 0.1.0

The feature store foundation: deterministic data, a canonical offline store, correctness and
freshness gates, Feast retrieval and Redis materialization.
