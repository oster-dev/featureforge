<a id="top"></a>

<div align="center">
  <img src="images/header-design.svg" alt="FeatureForge design: how the parts fit together and why" width="100%">
</div>

# FeatureForge design

<div align="center">

[Problem](#1-problem-and-scope) · [Spec](#2-one-spec-drives-everything) · [Time model](#3-time-model) · [Write path](#4-online-correction-and-the-write-path) · [Stores and serving](#5-store-contract-and-serving) · [History and facts](#6-history-and-the-event-fact-store) · [Datasets](#7-training-datasets) · [Operations](#8-operations) · [Limits](#9-known-limits) · [Comparison](#10-comparison-with-feast-chronon-and-axion)

</div>

Last updated 2026-12-30.

> [!NOTE]
> This document explains how the parts fit together and why they were built this way.
> Implemented behavior is described in [ARCHITECTURE.md](../ARCHITECTURE.md), delivery status and
> every known limit in [STATUS.md](../STATUS.md), and single decisions in the [ADRs](adr).

## 1. Problem and scope

A feature value has to be the same whether a model trains on it or serves it. Training-serving skew
comes from a few places: two code paths that compute the "same" feature, different notions of time,
late and duplicate events, and values that serving held at a moment that a later recomputation does
not reproduce.

FeatureForge is a local reference implementation. It runs on Docker Compose with synthetic data and
makes no claim about production scale. Its value is in the explicit contracts and the evidence behind
them. These rules hold throughout:

- Event time, never ingestion time.
- Explicit time boundaries.
- Executable data contracts.
- Deterministic output paths.
- Fail before bad data reaches consumers.
- Commit offsets only after successful writes.
- Store policies are declared in the feature spec and each one is tested.
- Every guarantee links to a test, a measurement or a drill report. What is not proven is listed in
  [STATUS.md](../STATUS.md).

## 2. One spec drives everything

A feature is a YAML spec ([ADR-008](adr/ADR-008-feature-spec-design.md)). It declares the entity key,
the source, aggregations, derived values, the window, allowed lateness, deduplication, the online
policy, the offline target and a freshness SLO. Expressions use a small side-effect-free subset and
are evaluated without `eval`.

The spec model rejects inconsistent specs before anything runs:

- a slide that does not divide the window,
- a dedupe TTL shorter than window plus allowed lateness,
- an online TTL shorter than the window,
- `append_only` with anything but one count, `componentwise_monotonic` with operators other than count, sum, min and max,
- expressions outside the safe subset and fields that are not in the event contract.

```mermaid
flowchart LR
    SPEC["YAML spec"] --> MODEL["Spec model<br/>rejects inconsistent specs"]
    MODEL --> REF["Exact reference<br/>the oracle"]
    MODEL --> IMPL
    subgraph IMPL["Implementations of the same semantics"]
        direction TB
        FLINK["Generic Flink job"]
        SPARK["Spark backfill"]
        STORE["Spec-driven store<br/>Redis or Cassandra"]
    end
    REF -. "compared on golden fixtures<br/>and randomized boundaries" .-> IMPL
```

The language is bounded on purpose. It is not a general SQL or streaming compiler. The Flink job and the Spark backfill support every aggregation of the spec language and one
entity key ([ADR-017](adr/ADR-017-operators-beyond-count.md)). Other operators fail with an explicit error instead of being computed
wrongly.

The same semantics exist in several implementations: an exact **spec reference**, the generic Flink
job, the Spark backfill and the spec-driven store. The reference is the oracle. The others are
compared with it on hand-calculated golden fixtures and on randomized inputs at window boundaries. A
parity test needs an answer that does not come from the code under test, and this is where it comes
from.

## 3. Time model

Details: [ADR-010](adr/ADR-010-time-and-availability-model.md).

**Event time.** Windows are right-closed, `(t - size, t]`. A late event corrects a window that was
already emitted, and an event that is too late for every window goes to a late topic. Event identity
is `event_id`. `ingested_at` is never part of the identity, and identities are checked across the whole
input before any filtering. A missing value is never a zero: `avg`, `min` and `max` over no events are
missing.

**Availability.** Event time says what a value should be. It does not say when serving could first
return it. For that, every accepted online update gets a `published_at`, read from the UTC clock by the
materializer after the store reports `written`. The order is fixed: store write, evidence append, Kafka
offset commit. After a crash between the first two steps, the replay appends the evidence with a later
`published_at`. So `published_at` is an upper bound of the real publication, never an earlier time.
`computed_at` was rejected as a retrieval axis, because a replay under at-least-once delivery would
produce a different value for the same update.

```mermaid
sequenceDiagram
    participant K as Feature topic
    participant M as Materializer
    participant S as Online store
    participant H as Publication history
    K->>M: accepted update
    M->>S: guarded write
    S-->>M: written
    M->>H: append evidence with published_at
    M->>K: commit offset
    Note over M,H: A crash between write and append gives a later<br/>published_at on replay, never an earlier one
```

**Two retrieval modes that never substitute each other.**

- `event_time` reconstructs a value from the events over `(t - size, t]`, including events that arrived
  after `t`.
- `published_as_of` returns what serving held at `t`: the latest version with `published_at` at or
  before `t`, and missing once `t` reaches `published_at + online.ttl`. Never zero.

| Mode | Answers | Sees a late event |
|---|---|---|
| `event_time` | What the value should have been at `t` | Yes |
| `published_as_of` | What serving held at `t` | Only once it was published |

A dataset names its mode in the call and in its manifest.

<div align="right"><a href="#top">Back to top</a></div>

## 4. Online correction and the write path

Details: [ADR-009](adr/ADR-009-spec-driven-online-stores.md).

The generic Flink job emits an updated count vector for a window whenever late events change it. The
store then has to decide what to do with an arriving vector. One decision function compares it with the
stored one under the update policy of the spec:

- `append_only`: exactly one count aggregation, ordered by window and count.
- `componentwise_monotonic`: several counts, compared per component. An incomparable vector raises and
  leaves the stored value unchanged.
- `window_replace` (for `last_k` and `approx_distinct`) orders a window by the events seen. The online stores, the history and the serving implement it for `last_k`, and the Redis path is proven end to end for `approx_distinct`.

```mermaid
flowchart LR
    IN["Arriving count vector"] --> CMP{"Compare with the<br/>stored vector under<br/>the update policy"}
    CMP -->|"newer window, or same window<br/>and no count smaller"| W["written<br/>sets the expiry"]
    CMP -->|"same window,<br/>same counts"| U["unchanged<br/>expiry untouched"]
    CMP -->|"older window, or same window<br/>and no count larger"| S["stale<br/>expiry untouched"]
    CMP -->|"incomparable"| X["raises<br/>stored value kept"]
```

The outcome is `written`, `unchanged` or `stale`. Only `written` sets the expiry `online.ttl`,
so a replayed or stale write cannot extend the life of a key. The write is guarded and retried at most
16 times. A concurrent newer write that lands during a retry is preserved.

The sinks are at-least-once. Correctness comes from deduplication in the job and from guarded, idempotent
writes, not from exactly-once delivery. Kafka, the online store and Iceberg do not share a transaction, and the
design never claims an atomic publication across them.

## 5. Store contract and serving

Details: [ADR-013](adr/ADR-013-online-store-protocol.md) and
[ADR-016](adr/ADR-016-feature-serving.md).

**One contract, two backends.** `OnlineStore` is a protocol with two methods: read an entity value, and
write a record with an outcome. Validation, the decision function and the outcomes are shared. A backend
supplies only the read, the guarded write and the expiry. One contract test module runs against both
backends, and the stored payload is identical.

| | Redis | Cassandra |
|---|---|---|
| Guarded write | `WATCH`/`MULTI`, at most 16 attempts | `INSERT ... IF NOT EXISTS`, `UPDATE ... IF payload = <value read>` (lightweight transaction), at most 16 attempts |
| Expiry | `SET ... EX online.ttl` | `USING TTL` |
| Consistency | single node | `LOCAL_SERIAL` for the Paxos phase, `LOCAL_QUORUM` for commit and reads |
| Layout | one key per spec, version and entity | one table, partition `(entity_key, entity_value)`, clustering column `feature` |
| Read in the service | one `MGET` per request | one partition read per entity, run concurrently |

A replacement in Cassandra costs a read at serial consistency and a Paxos round. The write path is not
measured yet.

**The serving service.** A FastAPI process reads through a `ServingReader`, chosen by `online.store`.
One request names several entities and features (at most 100 and 50) and gets one entry per pair. Each
entry has a status:

| Status | Meaning |
|---|---|
| `ok` | Present and fresh |
| `missing` | No key, unknown entity or expired key |
| `stale` | Present but older than the freshness SLO, or from the future. The value is kept |
| `backend_error` | A timeout, a connection error or a record that fails validation |

A value is never replaced by a silent zero. A reader raises when its backend fails and never returns a
partial result, so the service marks every entry of that request. The per-feature fallback policy is
`omit`, `default_value` or `fail`, and `fail` answers 503. There are no retries in the request path,
because a retry hides tail latency inside the budget. The budget is 50 ms per request, enforced as a
socket timeout per operation. A Redis lookup also has a read deadline that includes the wait for a pool
connection. Neither is a deadline over the whole request. The response states that it is not an atomic snapshot.

**Measured numbers** (one laptop, one service process, details and limits in
[docs/benchmarks.md](benchmarks.md)):

| Serving backend | Highest measured rate with p99 at most 25 ms | p99 at that rate | Saturation of one process | CPU per request |
|---|---|---|---|---|
| Redis 7.4 | 4,000 req/s | 5.1 to 7.3 ms | 4,600 to 4,900 req/s | 0.19 to 0.29 ms |
| Cassandra 5.0, one node | 1,500 req/s | 14.2 to 14.8 ms | about 2,100 req/s | 0.46 to 0.51 ms |

Five entities and two features per request, 1,000,000 users, three runs of 30 s per rate. The 25 ms
are a target for these runs and not an SLO.

At saturation the limit is the service process (about 0.92 cores with Redis, 0.97 to 0.98 cores with
Cassandra), not the database. Why Cassandra needs more than twice the CPU per request at saturation (0.46 against 0.19 ms) is
explained by a [profile](benchmarks.md): about 70 percent of the CPU of the Cassandra service
runs in the threads of the pool, and the reader and the driver take the largest blocks. The
conversion of rows costs about the same as with Redis.

**One measured design change.** The Redis reader first ran in the thread pool, like the Cassandra
reader. Reading Redis with `redis.asyncio` on the event loop raised the saturation of one process by
21 percent (about 4,030 to about 4,880 req/s) and lowered the CPU per request at saturation from 0.31 to 0.19 ms.
A change counts only when it is at least 10 percent and the ranges of the repeats do not overlap.
The Cassandra reader still runs in the thread pool.

<div align="right"><a href="#top">Back to top</a></div>

## 6. History and the event fact store

Details: [ADR-011](adr/ADR-011-history-table-layout.md) and
[ADR-015](adr/ADR-015-iceberg-event-fact-store.md).

**Publication history.** Every spec has one Iceberg table with the evidence of its accepted updates:
`update_id` (SHA-256 of the identity fields), the entity, the observation time, the counts and
`published_at`, partitioned by the day of `published_at`. The append is idempotent: the first row of an
update identity wins. PyIceberg writes, Spark reads, through a SQLite or a PostgreSQL catalog. The check
and the append are not atomic, so there is one appender per table. A schema derived from the spec that
differs from the table fails loudly.

**Event fact store.** Validated events are kept as immutable facts in `facts.interaction_events`,
partitioned by the day of `event_time` and with `ingested_at`. A separate writer reads the raw topic in
its own consumer group, before the Flink job drops `ingested_at`. It validates, appends and only then
commits the offset. A repeated `event_id` is dropped, and the same id with another payload fails and
writes nothing. A dataset built from the table records the snapshot id in its manifest, so the same
snapshot gives the same rows.

**Maintenance.** The writer appends one file per flush, and the append reads the data files to look up
the event ids. `python -m featureforge.streaming.table_maintenance` rewrites the small files of every
day before today (UTC) with Spark and removes no snapshot unless `--expire` is given, so a pinned dataset stays
readable. `--dry-run` lists what each step would do. The command is manual. `flows/table_maintenance.py` is a Metaflow flow that runs it with
`--measure` on the event table and on the history tables it is given, one after the other,
without `--expire` and without `--orphans`. A scheduler that starts the flow is not built. `--measure` prints the data files, the files that any snapshot holds and
the snapshots before and after a run, and `--pushgateway HOST:PORT` pushes them with the duration
and the time of the success to a Pushgateway. A dry run pushes nothing. `build-training-dataset` tags the
snapshots it pins before it builds, and `python -m featureforge.streaming.snapshot_tags` lists and
removes the tags, and its `adopt` command tags the snapshots of a dataset built before the
tags. `--expire` expires the snapshots of the event table and keeps the tagged ones, and
`--orphans list` or `--orphans delete` lists or removes the files that no snapshot
references. `--history-table NAME` runs the compaction, the expiry, the orphan removal and `--measure`
on one history table, and `build-training-dataset` tags the snapshots of the history tables
that it pins. The decisions are in [ADR-020](adr/ADR-020-iceberg-table-maintenance.md).

The writer and the Flink job read the topic independently. An event can be online before it is in the
table, or the other way round, so a dataset from a snapshot can miss an event that serving used. The
writer lag is not observable yet.

## 7. Training datasets

Details: [ADR-012](adr/ADR-012-label-specs.md) and
[ADR-014](adr/ADR-014-training-datasets.md).

A label is a spec of its own, because a feature window ends at the observation time and a label window
starts after it. The label window is `(t, t + horizon]`. A window that is not complete by `data_end` is
excluded and counted, and a label is never null.

<div align="center">
  <img src="images/time-model.svg" alt="The feature window (t - size, t] and the label window (t, t + horizon] meet at t and never overlap" width="100%">
</div>

The leakage rule holds in both modes: features use only information up to `t` and the label only events
strictly after `t`. An event at `t` belongs to the features. In `published_as_of` mode, an observation
before the latest history start has no evidence either way, so it is excluded and counted, not filled
with null.

The dataset is Parquet partitioned by the UTC day of the observation, written by Spark, never
overwritten, with a `_manifest.json` written last. The manifest holds the mode, the spec versions,
`data_end`, the counts, every partition with its rows and, where it applies, the snapshot ids and the
history start. A directory without a manifest is not a dataset. The Arrow loader reads datasets about
twice as fast as `pandas.read_parquet` and adds six to nine times less peak memory (see ADR-014 for the
setup).

### ML workflow

A Metaflow flow trains a model from a training dataset that `build-training-dataset` wrote ([ADR-018](adr/ADR-018-ml-workflow.md)). The split is by time and has no label leak. MLflow tracks every run with the lineage of the dataset. A gate sits before the registry: a model is registered only if it beats a constant predictor, and the registry holds it under the alias `candidate`. The flow runs locally and on a staging stack with S3-compatible storage, PostgreSQL and an MLflow server, and a CI job runs it and fails on a skipped test. The events are simulated, so the numbers prove the workflow and say nothing about the quality of a model on real data. A command promotes a version to the alias `champion` if it beats the current champion on the same test rows, and a second command rolls back. No service reads `champion` yet. [ADR-035](adr/ADR-035-champion-service.md) decides on one.

## 8. Operations

- **Metrics.** The service exports a lookup duration histogram, the entries by status, the requests
  by outcome and the event loop lag, the same three for embeddings, and the times of the Redis pool and of
  the garbage collector, and Prometheus and a provisioned Grafana dashboard run in the Compose stack
  ([docs/observability.md](observability.md)). The histogram measures the time inside the lookup, not the
  HTTP layer. The materializer, the event writer and Flink export metrics as well, and a second dashboard shows the streaming path.
- **Benchmarks.** One command runs the benchmark against a backend (`make bench-record`) with safety
  checks: a clean tree and only the services of that backend. A compare script reduces repeats to medians
  and marks a change only when it is at least 10 percent and the ranges of the repeats do not overlap.
  The threshold comes from the difference between two runs of the same code.
- **Clean-clone start.** `make quickstart` builds the service, writes demo values through the spec
  store and reads them back through the service. It runs locally and in a dev container. A tour
  notebook walks from a spec to the serving contract and the measurements.
- **CI.** Nine jobs: a baseline job (Ruff, mypy, tests without infrastructure), a compatibility job for Python 3.11 and 3.12, a serving integration job (Redis, Feast, history and datasets), a Cassandra job, a streaming integration job (Kafka, Flink, Redis, Cassandra) in three shards, an ML staging job against S3-compatible storage, PostgreSQL and an MLflow server, a job for the Prometheus alert rules (`promtool`), a smoke run of the benchmark against Redis, and a smoke check of the embedding materializer as a Compose service. The serving, the Cassandra and the ML staging job fail on a skipped test, and a unit test fails when an integration test module is in no CI list. A nightly run, concurrency and timeouts. A module that runs a Flink job starts from a fresh TaskManager, the others run without a restart.
- **Runbooks** for stale features, a failed backfill, a failed materialization and every alert
  rule are in [docs/runbooks](runbooks).

Alert rules cover the serving path, the streaming path, the embedding endpoint and the table maintenance, and each has a runbook. An Alertmanager routes
each alert to a webhook sink, and an optional override adds a Slack channel ([alert delivery](alert-delivery.md)). Eleven recovery drills have a report ([docs/drills](drills/README.md)): a JobManager loss, the loss of the TaskManager under load, a Kafka broker restart and outage, a Redis and a Cassandra stopped under load, an online store stopped under the materializer, a spec upgrade with a second version beside the first, the embedding materializer in a restart loop, a refused embedding record, and the embedding endpoint with a stopped Redis and under overload. Each ran on one laptop with one small setup. A 48 h soak of the whole stack passed at 10 events per second ([report](soak-full-stack.md)). Commands compact the Iceberg tables, expire their snapshots and list or delete orphan files ([ADR-020](adr/ADR-020-iceberg-table-maintenance.md)). There is no scheduler for them, and maintenance under load is not shown.

## 9. Known limits

The full list is in [STATUS.md](../STATUS.md). The ones that shape the design:

- Recovery is shown for a TaskManager crash, also under a constant load, a planned stop with a savepoint, a JobManager loss and a restart of the Kafka broker. After a JobManager loss the job has to be submitted again from a retained checkpoint, because the stack has no HA service.
- Topics have one partition, except for the input of the generic Flink job, which scales over
  partitions with one watermark per partition and was measured at 1.60 times the throughput at
  parallelism 2 and 2.56 times at parallelism 4 on one laptop with one TaskManager
  ([ADR-019](adr/ADR-019-per-partition-watermarks-and-source-parallelism.md)). The materializer, the
  event writer, the validation job and the feature topic read one partition.
- The Flink job and the Spark backfill support every aggregation of the spec language. `published_as_of` needs one entity key.
- A `last_k` is stored under `window_replace` and served as a JSON array, and `approx_distinct` is computed by the Flink job and the Spark backfill, and its estimate is parsed and stored as a plain integer. `sum`, `min` and `max`, and `avg` as a derived value, are served with `componentwise_monotonic`.
- A window that becomes empty publishes no record, so serving keeps the last value until `online.ttl` expires, while training in `event_time` mode computes the empty value unless the job runs with `--close-empty-windows`, which is off by default ([ADR-034](adr/ADR-034-empty-windows.md)).
- The event table has one writer and no retention. Its append slows down with the number of
  data files (about 4 ms per file). A manual Spark command merges the files of the settled days
  ([ADR-020](adr/ADR-020-iceberg-table-maintenance.md)). Snapshot expiry is a manual command
  as well (`--expire`) and keeps the snapshots that a dataset has tagged.
- Serving is measured on one machine and one process. Single runs show short bursts of `backend_error`
  with both backends (3 of 42 Redis runs, 3 of 15 Cassandra runs). The cause is open. A longer warm-up
  does not explain them, and the event loop was late by 1 to 2 ms at saturation in a run without a burst
  ([docs/benchmarks.md](benchmarks.md)).
- Only the Redis reader runs on the event loop. The Cassandra reader runs in the thread pool, and the
  local Cassandra is one node, so replication is not shown.
- The Feast-based batch path still exists next to the spec path and is not yet defined as specs ([ADR-021](adr/ADR-021-feast-batch-path-as-baseline.md)).
- Composite entity keys run on the generic Flink job, the Spark backfill, the record contract and the Redis store (opt-in `composite_keys=True`). Cassandra and the `published_as_of` mode still reject them. The design is in [ADR-022](adr/ADR-022-composite-entity-keys.md).
- The catalog (`featureforge catalog`, [ADR-023](adr/ADR-023-spec-catalog.md)) is read-only and derived from the specs. It cannot tell which labels or datasets use a feature, because no spec names another, and it shows no live freshness per spec.
- Embeddings are their own spec kind ([ADR-024](adr/ADR-024-embedding-specs.md)). A vector has no window and no aggregation, so it does not use `FeatureSpec` or `FeatureRecord`. The spec and the record parser exist. The Redis store orders writes by observation time alone ([ADR-025](adr/ADR-025-embedding-redis-store.md)). The Cassandra store applies the same rule in the table of ADR-013 ([ADR-026](adr/ADR-026-embedding-cassandra-store.md)). `EmbeddingServer` answers a lookup with the four statuses of a feature and never fills a missing vector ([ADR-027](adr/ADR-027-embedding-serving.md)). `POST /v1/embeddings/lookup` serves them over HTTP from Redis ([ADR-028](adr/ADR-028-embedding-endpoint.md)) or, when the feature specs name it, from Cassandra ([ADR-033](adr/ADR-033-embedding-cassandra-reader.md)). An Iceberg history table keeps every published vector and answers "as of" reads ([ADR-029](adr/ADR-029-embedding-history.md)). A materializer reads the topic, writes Redis, appends the history and then commits the offset ([ADR-030](adr/ADR-030-embedding-materializer.md)), shown by an integration test against Kafka, Redis and the history table. It counts and skips a record that the parser refuses and stops after a run of them ([ADR-031](adr/ADR-031-embedding-rejected-records.md)). `POST /v1/embeddings/search` serves an exact similarity search over a snapshot of the vectors that the service loads from Redis at its start ([ADR-032](adr/ADR-032-embedding-similarity-search.md)). On one laptop its p99 stays under 50 ms up to 4,000,000 vectors ([benchmarks](benchmarks-embeddings.md#similarity-search)). A Cassandra target of the materializer, a producer that reads a model and an approximate index are not built yet.

<div align="right"><a href="#top">Back to top</a></div>

## 10. Comparison with Feast, Chronon and Axion

> [!NOTE]
> This comparison uses the public documentation of the other systems (links below). FeatureForge has not
> been benchmarked against any of them, and it is a much smaller system.

| | Feast | Chronon | FeatureForge |
|---|---|---|---|
| Definition | Feature views over a data source | `GroupBy` and `Join` in Python, with windows and aggregations | A YAML spec with a bounded language |
| Online and offline | Offline store and online store, linked by materialization | Same declarative definition for batch training data and real-time serving | One spec drives Flink, Spark, store, history and datasets, compared with an exact reference |
| Point in time | `get_historical_features` joins the latest value at or before the row's event timestamp | `TEMPORAL` accuracy: computed in real time for serving and point-in-time correct for backfills; `SNAPSHOT` is midnight accuracy | Two modes: `event_time` reconstruction and `published_as_of`, which uses what serving held at the time |
| Streaming | Push API writes into the online (and offline) store | Streaming updates to the online key-value store | Flink job, guarded materializer, publication history |
| Online store | The online store holds only the latest values | Key-value store | Redis or Cassandra behind one contract and a contract test suite |

What is different on purpose: FeatureForge records when serving published a value, so a training
dataset can state what serving held and not only what event time implies. It also keeps raw facts in
Iceberg, so datasets are rebuilt from a pinned snapshot. This is the pattern of the Axion fact store at
Netflix (facts in Iceberg, shared feature encoders for online and offline, temporally accurate
regeneration), as an inspiration and not a copy. The encoder here is the spec engine, whose references,
Flink job and Spark backfill agree on golden fixtures.

What is smaller: the engines support count, sum, avg, min, max, ratio, `last_k` and `approx_distinct` features, composite entity keys run on the Redis path only, there is no sawtooth window
(ADR-008 names it as the alternative if state growth becomes the bottleneck), and everything runs locally
on synthetic data.

### References

- [Feast: feature retrieval](https://docs.feast.dev/getting-started/concepts/feature-retrieval) and
  [overview](https://docs.feast.dev/getting-started/components/overview)
- [Chronon: GroupBy](https://chronon.ai/authoring_features/GroupBy.html) and
  [Airbnb Engineering: Chronon](https://airbnb.tech/opensource/chronon/)
- [Netflix: Evolution of ML Fact Store](https://netflixtechblog.com/evolution-of-ml-fact-store-5941d3231762)

---

<div align="center">

[README](../README.md) · [Architecture](../ARCHITECTURE.md) · [Status](../STATUS.md) · [Platform blueprint](PLATFORM_BLUEPRINT.md) · [Benchmarks](benchmarks.md)

<a href="#top">Back to top</a>

</div>
