<a id="top"></a>

<div align="center">

<img src="docs/images/hero.svg" alt="FeatureForge: one YAML feature spec drives a Flink job, a guarded materializer, an online store on Redis or Cassandra and a serving API with a status for every value. Events and accepted updates are also kept in Iceberg and feed point-in-time training datasets. A Metaflow flow trains from a dataset and registers a model in MLflow. Prometheus and Grafana watch the platform with 25 alert rules, and eleven recovery drills have a report each." width="100%">

[![CI](https://github.com/oster-dev/featureforge/actions/workflows/ci.yml/badge.svg)](https://github.com/oster-dev/featureforge/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/oster-dev/featureforge)](https://github.com/oster-dev/featureforge/releases)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Python 3.11 to 3.13](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-3776AB?logo=python&logoColor=white)](pyproject.toml)
[![Ruff](https://img.shields.io/badge/lint-ruff-D7FF64?logo=ruff&logoColor=black)](pyproject.toml)
[![mypy](https://img.shields.io/badge/types-mypy-2A6DB2)](pyproject.toml)

![Apache Kafka 3.9](https://img.shields.io/badge/Apache%20Kafka-3.9-231F20?logo=apachekafka&logoColor=white)
![Apache Flink 1.20](https://img.shields.io/badge/Apache%20Flink-1.20-E6526F?logo=apacheflink&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-PySpark-E25A1C?logo=apachespark&logoColor=white)
![Apache Iceberg](https://img.shields.io/badge/Apache%20Iceberg-tables-4A9CD6)
![Redis 7.4](https://img.shields.io/badge/Redis-7.4-FF4438?logo=redis&logoColor=white)
![Apache Cassandra 5.0](https://img.shields.io/badge/Apache%20Cassandra-5.0-1287B1?logo=apachecassandra&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-service-009688?logo=fastapi&logoColor=white)
![Prometheus and Grafana](https://img.shields.io/badge/Prometheus%20%2B%20Grafana-metrics-E6522C?logo=prometheus&logoColor=white)

**[See it run](#see-it-run)** · **[Numbers](#measured-numbers)** · **[Architecture](#architecture)** · **[Guarantees](#guarantees-and-the-evidence-behind-them)** · **[Status](STATUS.md)** · **[Design](docs/DESIGN.md)** · **[Tour notebook](notebooks/featureforge-tour.ipynb)**

</div>

---

**A production-inspired ML feature platform that keeps features correct between offline training and online reads, from batch and streaming sources.**

FeatureForge focuses on the parts that make feature platforms trustworthy:
point-in-time correctness, event-time semantics, idempotent writes, and
offline/online consistency. Every claimed guarantee below links to the test
that proves it, and [STATUS.md](STATUS.md) lists what is delivered and every known limit.

> [!IMPORTANT]
> **Scope, stated honestly.** FeatureForge is a local reference implementation.
> It runs on Docker Compose, uses synthetic data, and does not claim production
> scale. Its value is in the explicit contracts and the evidence behind them.

<table>
<tr>
<td width="33%" valign="top">

**One spec, every engine**

A feature is one YAML file. It drives the Flink job, the Spark backfill for every aggregation of the spec language, the Redis or Cassandra store, the publication history and the training datasets. An exact reference is the oracle that each of them is compared with.

[ADR-008](docs/adr/ADR-008-feature-spec-design.md) · [ADR-009](docs/adr/ADR-009-spec-driven-online-stores.md)

</td>
<td width="33%" valign="top">

**Two time modes, never mixed**

`event_time` reconstructs a value from the events. `published_as_of` returns what serving held at that moment, from recorded publication evidence. A dataset names its mode, and one never stands in for the other.

[ADR-010](docs/adr/ADR-010-time-and-availability-model.md) · [ADR-014](docs/adr/ADR-014-training-datasets.md)

</td>
<td width="33%" valign="top">

**A status, never a silent zero**

The serving service answers every entity and feature with `ok`, `missing`, `stale` or `backend_error`. It reads Redis or Cassandra behind one contract, and its latency is measured, not assumed.

[ADR-013](docs/adr/ADR-013-online-store-protocol.md) · [ADR-016](docs/adr/ADR-016-feature-serving.md)

</td>
</tr>
</table>

### Proven today

- **Point-in-time training datasets** in two modes ([ADR-014](docs/adr/ADR-014-training-datasets.md)).
- **Event-time semantics** with late corrections, replay and deduplication ([ADR-010](docs/adr/ADR-010-time-and-availability-model.md)).
- **Idempotent writes** into an Iceberg event fact store ([ADR-015](docs/adr/ADR-015-iceberg-event-fact-store.md)).
- **Online/offline parity** for one entity over two runs ([test](tests/integration/test_materialize_spec_kafka_to_history.py)).
- **Feature serving** from Redis or Cassandra behind one contract, measured on one laptop ([ADR-016](docs/adr/ADR-016-feature-serving.md), [benchmarks](docs/benchmarks.md)).
- **Flink job parallelism** with one watermark per Kafka partition, measured at 1.60 times the throughput at parallelism 2 and 2.56 times at parallelism 4 on one laptop ([ADR-019](docs/adr/ADR-019-per-partition-watermarks-and-source-parallelism.md), [benchmarks](docs/benchmarks-streaming.md)).
- **Recovery drills** with a report each: a JobManager loss, a TaskManager loss under load, a Kafka broker outage, Redis and Cassandra stopped under load, a store stopped under the materializer, a spec upgrade, the embedding materializer in a restart loop, a refused record that is skipped, and the embedding endpoint with a stopped Redis and under overload. 25 alert rules have runbooks and `promtool` tests ([drills](docs/drills/README.md), [observability](docs/observability.md)).
- **An ML workflow** from a training dataset to a registered model: a time split without a label leak, MLflow tracking with the lineage of the dataset, a gate before the registry, a staging stack, and promotion and rollback by alias ([ADR-018](docs/adr/ADR-018-ml-workflow.md)). Simulated events only.
- **Embeddings** as their own spec kind: a materializer writes Redis and an Iceberg history, and an endpoint reads Redis or Cassandra and answers with the same four statuses ([ADR-024](docs/adr/ADR-024-embedding-specs.md) to [ADR-031](docs/adr/ADR-031-embedding-rejected-records.md), [ADR-033](docs/adr/ADR-033-embedding-cassandra-reader.md), [benchmarks](docs/benchmarks-embeddings.md)). An exact similarity search over the vectors, served at `POST /v1/embeddings/search`, is built, with an alert, a runbook and an overload drill. The search itself was measured in process up to 8,000,000 vectors, where the p99 stays under 50 ms up to 4,000,000; through the service it ran with at most 4,000,000 vectors of 8 numbers ([ADR-032](docs/adr/ADR-032-embedding-similarity-search.md), [benchmarks](docs/benchmarks-embeddings.md#similarity-search)).
- **A 48 h soak** of the whole stack at 10 events per second on one laptop, without a restart ([report](docs/soak-full-stack.md)).

The platform is the spec-driven path. The Feast-based batch path is batch path v1. It serves the
original batch features, which are not yet defined as specs ([STATUS.md](STATUS.md)). The design and its
trade-offs are in [DESIGN.md](docs/DESIGN.md).

---

## See it run

<div align="center">
<img src="docs/images/quickstart.svg" alt="Animated terminal: the quickstart writes two demo values, the feature service answers ok, stale and missing, and after Redis is stopped every entry is backend_error and never a zero." width="820">
</div>

Prerequisites: Python 3.11–3.13, Docker, GNU Make.

```bash
git clone https://github.com/oster-dev/featureforge.git
cd featureforge
python3 -m venv .venv && source .venv/bin/activate
python -m pip install -e ".[serve]"
make quickstart
```

`make quickstart` starts Redis and the feature serving service, writes two demo values for
`user_play_count_1h` through the spec store and asks the service about three users: one with a
fresh value (`ok`), one whose value is older than the freshness SLO of 15 minutes (`stale`) and one
that was never written (`missing`). `make quickstart-failure` then stops Redis and asks again:
every entry comes back as `backend_error` and never as a zero. The first run builds the service
image, which took 24 s of the 46 s that the whole command took on an Apple M4 Pro with a warm pip
cache.

<details>
<summary><b>Expected output</b></summary>

```text
wrote demo_user_fresh: written
wrote demo_user_old: written

entity               status         play_count    age_s  note
demo_user_fresh      ok             7                60  fresh
demo_user_old        stale          4              1200  stale
demo_user_unknown    missing        -                 -  -

Stopping Redis and asking again ...

entity               status         play_count    age_s  note
demo_user_fresh      backend_error  -                 -  ConnectionError
demo_user_old        backend_error  -                 -  ConnectionError
demo_user_unknown    backend_error  -                 -  ConnectionError
```

</details>

<details>
<summary><b>Ask the service yourself</b></summary>

```bash
curl -s -X POST http://127.0.0.1:8080/v1/features/lookup \
  -H 'Content-Type: application/json' \
  -d '{"features": [{"name": "user_play_count_1h"}], "entities": [{"user_id": "demo_user_fresh"}]}'
```

The response holds one entry per entity and feature. Shortened, and the times depend on the run:

```json
{
  "atomic": false,
  "entries": [
    {
      "feature": "user_play_count_1h",
      "version": 1,
      "entity": {"user_id": "demo_user_fresh"},
      "status": "ok",
      "values": {"play_count": 7},
      "age_seconds": 61.2,
      "freshness": "fresh",
      "defaulted": false,
      "error_type": null
    }
  ]
}
```

Other endpoints: `GET /healthz`, `GET /readyz` and `GET /metrics`.

</details>

`make quickstart-embeddings` does the same for vectors. It starts Redis, writes two demo vectors for `user_embedding` through the Redis store, starts a second `featureforge-serve` with `--embeddings-dir` on port 8081 for the length of the run and asks it about three users: a fresh vector (`ok`), one older than the freshness SLO of 24 hours (`stale`, the vector is still returned) and one that was never written (`missing`). The Compose service does not serve embeddings, so the script starts the second service itself.

<details>
<summary><b>Expected output of the embedding quickstart</b></summary>

```text
wrote demo_user_fresh: written
wrote demo_user_old: written

entity               status      dim model        age_s  note
demo_user_fresh      ok            8 2026-12         61  fresh
demo_user_old        stale         8 2026-12      90001  stale
demo_user_unknown    missing       - -                -  -
```

</details>

**No local setup:**
[![Open in GitHub Codespaces](https://github.com/codespaces/badge.svg)](https://codespaces.new/oster-dev/featureforge)

In a GitHub Codespace or a VS Code dev container ([.devcontainer](.devcontainer/devcontainer.json)) Python, Docker and `make` are set up for you, and `make quickstart` runs as above.
On a fresh Codespace without a prebuild, the workspace was ready after about 4 minutes 20 seconds and `make quickstart` took about 1 minute 15 seconds including the image pulls (one measurement, 2026-11-24).

> [!TIP]
> Prefer reading to running? The [tour notebook](notebooks/featureforge-tour.ipynb) goes from a spec to a
> measured service and renders on GitHub. It runs without Docker.

---

## Measured numbers

<div align="center">
<img src="docs/images/serving-numbers.svg" alt="Measured on one laptop with one uvicorn process: Redis 7.4 holds 4,000 requests per second with a p99 of 5.1 to 7.3 ms and saturates at 4,600 to 4,900. Cassandra 5.0 on one node holds 1,500 requests per second with a p99 of 14.2 to 14.8 ms and saturates at about 2,100." width="820">
</div>

| Serving backend | Highest measured rate with p99 at most 25 ms | p99 at that rate | Saturation of one process | CPU per request |
|---|---|---|---|---|
| Redis 7.4 | 4,000 req/s | 5.1 to 7.3 ms | 4,600 to 4,900 req/s | 0.19 to 0.29 ms |
| Cassandra 5.0, one node | 1,500 req/s | 14.2 to 14.8 ms | about 2,100 req/s | 0.46 to 0.51 ms |

> [!NOTE]
> **How this was measured.** One laptop (Apple M4 Pro, 14 CPUs, 24 GiB, macOS), client and service on the
> same machine, both databases in Docker Desktop, 1,000,000 users with 2 features each, 5 entities per
> request, one uvicorn process, 3 runs of 30 s per rate, commits `94625c4` and `dca0138` (two runs) for
> Redis and `3a31f56` for Cassandra. These are local measurements and no production numbers, and p99 at
> most 25 ms is a target, not an SLO. Raw data and limits: [benchmarks](docs/benchmarks.md).

Reading Redis on the event loop instead of a worker thread raised the saturation of one process by
21 percent in an A/B of two rounds ([Change 6](docs/benchmarks.md)). A compare script marks a change
only when it is at least 10 percent and the ranges of the repeats do not overlap.

---

## Architecture

```mermaid
flowchart TB
    GEN[Deterministic<br/>synthetic generator]
    EV[(Kafka<br/>interaction-events.v1)]

    subgraph Stream["Streaming path · spec-driven"]
        direction LR
        VAL[Flink validation<br/>and routing] --> FJ[Flink feature job<br/>event time · dedupe · windows] --> MAT[Guarded<br/>materializer]
        VAL -.-> REJ[(Rejected topic)]
        FJ -.-> LATE[(Late topic)]
    end

    subgraph Batch["Batch path v1"]
        direction LR
        PD[Pandas reference<br/>PySpark engine] --> OFF[(Offline store<br/>partitioned Parquet)] --> GATE{Correctness and<br/>freshness gates} --> FEAST[Feast]
    end

    subgraph Online["Online stores and serving"]
        direction LR
        REDIS[(Redis)]
        CASS[(Cassandra)]
        SVC[Feature serving service<br/>status per entry · budget · metrics]
        API[Unified online client<br/>batch path v1]
        REDIS --> SVC
        CASS --> SVC
        REDIS --> API
    end

    subgraph Train["History and training data"]
        direction LR
        WRITER[Event writer<br/>append, then commit offset] --> FACT[(Event fact table<br/>Iceberg · once per event_id)]
        HIST[(Publication history<br/>Iceberg · published_at)]
        DS[Spark dataset builder<br/>event_time · published_as_of]
        DSOUT[(Training dataset<br/>Parquet and manifest)]
        FACT --> DS
        HIST --> DS
        DS --> DSOUT
    end

    subgraph ML["ML workflow"]
        direction LR
        FLOW[Metaflow flow<br/>time split · train · gate] --> REG[(MLflow registry<br/>aliases candidate · champion)]
    end

    subgraph Ops["Operations"]
        direction LR
        PROM[Prometheus and Grafana<br/>25 alert rules · runbooks] --- DRILL[Recovery drills<br/>11 reports]
    end

    GEN --> PD
    EV --> VAL
    EV --> WRITER
    MAT -->|online.store| REDIS
    MAT -->|online.store| CASS
    MAT -->|evidence append| HIST
    FEAST -->|materialization| REDIS
    FEAST -->|historical retrieval| TP[Training pipeline<br/>point-in-time retrieval]
    DSOUT --> FLOW
    SVC -.->|metrics| PROM
    MAT -.->|metrics| PROM
    WRITER -.->|metrics| PROM
    FJ -.->|metrics| PROM
```

| Layer | Technology |
|---|---|
| Batch computation | Pandas (reference), PySpark (parity-tested) |
| Stream processing | Apache Kafka 3.9, Apache Flink 1.20 (PyFlink) |
| Declarative feature specs | YAML, validated by a Pydantic model |
| Online store | Redis 7.4 and Cassandra 5.0 behind one `OnlineStore` protocol (local); DynamoDB profile documented |
| Feature serving | FastAPI on uvicorn, a `ServingReader` per backend, `redis.asyncio` on the event loop |
| Publication history and training datasets | Apache Iceberg (PyIceberg writes, Spark reads) with a SQLite or PostgreSQL catalog; Spark training datasets with a manifest |
| Event fact store | Apache Iceberg table `facts.interaction_events`, idempotent by `event_id` |
| Offline store | Partitioned Parquet (local); S3 profile documented |
| Batch path v1: feature definitions and retrieval | Feast |
| Observability | Prometheus v3.16.0 and Grafana 13.4.0 for the serving path, the streaming commands and Flink, 25 alert rules with runbooks |
| ML workflow | Metaflow, scikit-learn, MLflow tracking and registry; S3-compatible storage and PostgreSQL in the staging stack |
| Contracts | Pydantic |
| Quality | pytest, Ruff, mypy, GitHub Actions with nine jobs |

Full design: [ARCHITECTURE.md](ARCHITECTURE.md) ·
[Design narrative](docs/DESIGN.md) ·
[Platform Blueprint](docs/PLATFORM_BLUEPRINT.md) ·
[ADRs](docs/adr/)

### A feature is one file

This is the complete definition of `user_play_count_1h`
([`feature_repo/specs/user_play_count_1h.yaml`](feature_repo/specs/user_play_count_1h.yaml)).
No job, store or materializer code belongs to it:

```yaml
name: user_play_count_1h
version: 1
owner: personalization-team
description: Number of plays in the last hour
entity: user_id
source: interaction-events.validated.v1
aggregations:
  - {name: play_count, op: count, filter: "event_type == 'play'"}
window: {size: 1h, slide: 1m, boundary: right_closed}
lateness: {watermark_delay: 10m, allowed: 30m}
dedupe: {key: event_id, ttl: 24h}
online: {store: redis, ttl: 2h, update_policy: append_only}
offline: {store: iceberg, table: features.user_play_count_1h}
freshness_slo: 15m
```

Try it on an event file without Docker:

```bash
python -m featureforge.cli test-spec feature_repo/specs/user_play_count_1h.yaml \
  --events fixtures/streaming/user_play_count_1h_v1.jsonl \
  --entity user_id=user_000001 --at 2026-01-01T11:30:00+00:00 \
  --expect play_count=3
```

`offline.store` is declarative only today: no Iceberg offline feature store exists yet
([STATUS.md](STATUS.md)).

---

## Guarantees and the evidence behind them

Every row links to its evidence: a test, or for some recovery rows a drill script and its report. Open a
group to see its rows.

| Area | Guarantees | In short |
|---|---|---|
| [Offline and training data](#offline-and-training-data) | 6 | No label leakage, Spark and Pandas parity, idempotent backfills, gates before the online store |
| [Streaming](#streaming) | 11 | Event-time windows, late corrections, replay, identity conflicts, savepoint and crash recovery |
| [Declarative feature specs](#declarative-feature-specs) | 9 | Validation before execution, one exact reference, a YAML-only feature from events to Redis |
| [Training datasets and history](#training-datasets-and-history) | 15 | Two explicit modes, the leakage rule, pinned snapshots, the event fact store |
| [Online stores and feature serving](#online-stores-and-feature-serving) | 9 | One store contract for Redis and Cassandra, a status per entry, fault drills |
| [Online access](#online-access) | 1 | Batch and streaming features through one client |
| [Operations and recovery](#operations-and-recovery) | 7 | Alert rules with runbooks, metrics of every command, eleven recovery drills with a report |

### Offline and training data

<details>
<summary>6 guarantees</summary>

| Guarantee | Evidence |
|---|---|
| Features use only events up to and including the observation time, window `(t − size, t]`, and never later ones (no label leakage) | [`test_features.py`](tests/unit/test_features.py) |
| Spark and Pandas produce identical features | [`test_spark_parquet_features.py`](tests/unit/test_spark_parquet_features.py), [`test_backfill.py`](tests/unit/test_backfill.py) |
| Backfills are idempotent and auditable via run manifests | [`test_backfill.py`](tests/unit/test_backfill.py), [`test_cli_backfill.py`](tests/integration/test_cli_backfill.py) |
| Invalid feature partitions are blocked before they reach the online store | [`test_materialization.py`](tests/unit/test_materialization.py) (a failed report blocks full and incremental runs), [`test_failed_materialization.py`](tests/failure_simulations/test_failed_materialization.py) (a partition with a bad value never reaches Feast) |
| Stale features are detected against an explicit freshness SLO | [`test_stale_features.py`](tests/failure_simulations/test_stale_features.py) |
| Online values match the latest offline snapshot, for every user and content item of the snapshot | [`test_online_serving.py`](tests/integration/test_online_serving.py) |

</details>

### Streaming

<details>
<summary>11 guarantees</summary>

| Guarantee | Evidence |
|---|---|
| Invalid events are routed to a rejected topic without blocking valid events | [`test_streaming_validation_routing.py`](tests/integration/test_streaming_validation_routing.py) |
| Windows are event-time based and right-closed, including exact boundaries | [`test_user_skip_rate_job.py`](tests/integration/test_user_skip_rate_job.py), [`test_streaming_feature_time.py`](tests/unit/test_streaming_feature_time.py) |
| Late events correct already emitted windows; events too late for all windows are routed out | [`test_user_play_count_late_events.py`](tests/integration/test_user_play_count_late_events.py) |
| Replayed and duplicate events do not change results | [`test_user_play_count_replay_idempotency.py`](tests/integration/test_user_play_count_replay_idempotency.py) |
| Conflicting payloads for the same `event_id` fail loudly, for both streaming features | [`test_user_play_count_replay_idempotency.py`](tests/integration/test_user_play_count_replay_idempotency.py), [`test_user_skip_rate_event_identity.py`](tests/integration/test_user_skip_rate_event_identity.py) |
| The generic job resumes from a savepoint with its dedupe and window state intact (shown for play count) | [`test_generic_job_recovery.py`](tests/integration/test_generic_job_recovery.py) |
| The generic job recovers from a TaskManager crash with its dedupe and window state restored from a checkpoint (shown for play count) | [`test_generic_job_checkpoint_recovery.py`](tests/integration/test_generic_job_checkpoint_recovery.py) |
| The generic job is submitted again from a retained checkpoint after the JobManager is lost, with its state restored (shown for play count) | [`test_generic_job_checkpoint_recovery.py`](tests/integration/test_generic_job_checkpoint_recovery.py), [drill report](docs/drills/jobmanager-loss.md) |
| The generic job's dedupe state expires after its TTL: a redelivery inside the TTL is ignored, one after it is counted again (shown for play count with a shortened TTL) | [`test_generic_job_dedupe_ttl.py`](tests/integration/test_generic_job_dedupe_ttl.py) |
| Online writes never regress: stale, older, and conflicting updates are rejected | [`test_streaming_redis_online_store.py`](tests/integration/test_streaming_redis_online_store.py), [`test_skip_rate_update_policy.py`](tests/unit/test_skip_rate_update_policy.py) |
| Concurrent writers are safe (Redis `WATCH`/`MULTI` with bounded retries) | [`test_streaming_redis_online_store_concurrency.py`](tests/integration/test_streaming_redis_online_store_concurrency.py) |
| Full Kafka → Flink → Kafka → Redis path produces the reference result | [`test_user_play_count_kafka_to_redis.py`](tests/integration/test_user_play_count_kafka_to_redis.py), [`test_skip_rate_flink_to_redis.py`](tests/integration/test_skip_rate_flink_to_redis.py) |

</details>

### Declarative feature specs

A feature can be defined as a YAML spec instead of new platform code. The spec
language is bounded on purpose, see [ADR-008](docs/adr/ADR-008-feature-spec-design.md).

<details>
<summary>9 guarantees</summary>

| Guarantee | Evidence |
|---|---|
| Specs are validated before anything runs: bad windows, unsafe expressions, inconsistent dedupe or update policies and unknown event fields are rejected | [`test_spec_model.py`](tests/unit/test_spec_model.py) |
| One exact reference evaluates a spec and matches the Python references on randomized inputs at window boundaries | [`test_spec_reference.py`](tests/unit/test_spec_reference.py) |
| The skip-rate golden fixture has hand-calculated values that the Python reference and the spec reference both reproduce | [`test_streaming_user_skip_rate_golden.py`](tests/unit/test_streaming_user_skip_rate_golden.py), [`test_spec_golden_parity.py`](tests/unit/test_spec_golden_parity.py) |
| A generic Flink job built from a spec reproduces the golden fixtures of both features: every emitted window matches the spec reference and the Python reference | [`test_feature_from_spec_job.py`](tests/integration/test_feature_from_spec_job.py), [`test_spec_flink_plan.py`](tests/unit/test_spec_flink_plan.py) |
| A feature defined only by a YAML spec with another entity key (`content_id`) runs on the generic job and matches hand-calculated windows | [`test_generic_job_content_play_count.py`](tests/integration/test_generic_job_content_play_count.py) |
| A feature defined only by a YAML spec reaches Redis from events without a new Python file: the generic Flink job, the generic materializer and the spec-driven store give hand-calculated windows, ignore a redelivered event, apply the TTL and survive a replay | [`test_content_play_count_end_to_end.py`](tests/integration/test_content_play_count_end_to_end.py), [`test_materialize_spec_kafka_to_redis.py`](tests/integration/test_materialize_spec_kafka_to_redis.py) |
| The spec-driven store orders updates exactly like the hand-written skip-rate policy (compared on 768 combinations), refuses incomparable counts, and enforces `online.ttl` as a Redis expiry that only a written update refreshes | [`test_count_vector_update.py`](tests/unit/test_count_vector_update.py), [`test_spec_store.py`](tests/unit/test_spec_store.py), [`test_spec_store_redis.py`](tests/integration/test_spec_store_redis.py) |
| `validate-spec` and `test-spec` check and try a spec without Docker, with documented exit codes | [`test_cli_validate_spec.py`](tests/unit/test_cli_validate_spec.py), [`test_cli_test_spec.py`](tests/unit/test_cli_test_spec.py) |
| `backfill-spec` computes a spec for many entities and times with Spark, matches the spec reference, writes UTC timestamps and never overwrites an output | [`test_cli_backfill_spec.py`](tests/unit/test_cli_backfill_spec.py), [`test_spec_spark_backfill.py`](tests/unit/test_spec_spark_backfill.py) |

</details>

The generic job is the only implementation of both streaming features. It is
verified on the golden fixtures, late corrections, replay, the Redis path, a
savepoint stop and resume, and recovery from a TaskManager crash. The Redis
stores and materializers of the two original features are thin wrappers over the spec-driven store and materializer, which also serve a YAML-only feature end to end. See
[STATUS.md](STATUS.md) for what is not yet proven.

### Training datasets and history

<div align="center">
<img src="docs/images/time-model.svg" alt="The feature window covers events after t minus size up to and including t. The label window covers events strictly after t up to and including t plus horizon. An event at t is a feature and never the label." width="820">
</div>

A training dataset joins features and one label per observation, in one of two
explicit modes that never replace each other. See
[ADR-010](docs/adr/ADR-010-time-and-availability-model.md),
[ADR-011](docs/adr/ADR-011-history-table-layout.md),
[ADR-012](docs/adr/ADR-012-label-specs.md) and
[ADR-014](docs/adr/ADR-014-training-datasets.md).

<details>
<summary>15 guarantees</summary>

| Guarantee | Evidence |
|---|---|
| Label specs are validated, evaluated by one exact reference and computed with Spark over the window `(t, t + horizon]` | [`test_label_spec.py`](tests/unit/test_label_spec.py), [`test_label_reference.py`](tests/unit/test_label_reference.py), [`test_label_spark.py`](tests/unit/test_label_spark.py) |
| The history table appends publication evidence idempotently, and `published_as_of` answers the rule of ADR-010 from it | [`test_history.py`](tests/unit/test_history.py), [`test_published_as_of.py`](tests/unit/test_published_as_of.py) |
| `materialize_spec` appends evidence next to the Redis write | [`test_materialize_spec_history.py`](tests/unit/test_materialize_spec_history.py), [`test_materialize_spec_kafka_to_history.py`](tests/integration/test_materialize_spec_kafka_to_history.py) |
| Spark reads the history table that PyIceberg wrote, with a SQLite and with a PostgreSQL catalog | [`test_history_spark_read.py`](tests/integration/test_history_spark_read.py), [`test_history_postgres_catalog.py`](tests/integration/test_history_postgres_catalog.py) |
| An event at the observation time is a feature and never the label, and an event just after it is the label | [`test_training_dataset.py`](tests/unit/test_training_dataset.py) |
| An observation whose label window is incomplete is excluded and counted, never written with a null label | [`test_training_dataset.py`](tests/unit/test_training_dataset.py) |
| Every dataset row matches the feature and label references on randomized observations | [`test_training_dataset.py`](tests/unit/test_training_dataset.py) |
| The Spark join of the history returns what `published_as_of` returns, at the publication and TTL boundaries and on randomized histories | [`test_published_spark.py`](tests/integration/test_published_spark.py) |
| In `published_as_of` mode, a feature that is not published or expired has null values and a status, never zero | [`test_published_spark.py`](tests/integration/test_published_spark.py), [`test_training_dataset_published.py`](tests/integration/test_training_dataset_published.py) |
| An observation before the latest history start is excluded and counted, one on the edge stays, and the manifest records the snapshot id and start of each feature | [`test_training_dataset_published.py`](tests/integration/test_training_dataset_published.py) |
| The two modes differ exactly where serving and the events differ, and a dataset run leaves the history unchanged | [`test_training_dataset_published.py`](tests/integration/test_training_dataset_published.py) |
| Redis and `published_as_of` agree on the value of an entity after each of two bounded runs, and `published_as_of` still returns the older version at an earlier time | [`test_materialize_spec_kafka_to_history.py`](tests/integration/test_materialize_spec_kafka_to_history.py) |
| `build-training-dataset` writes a dataset in both modes, pins the history snapshot and records it in the manifest, never creates a history table and never overwrites an output | [`test_cli_build_training_dataset.py`](tests/unit/test_cli_build_training_dataset.py), [`test_cli_training_dataset.py`](tests/integration/test_cli_training_dataset.py) |
| The event writer appends a validated event once per `event_id`, commits the offset only after the append, counts rejections without storing them and stops on an identity conflict | [`test_event_log_append.py`](tests/unit/test_event_log_append.py), [`test_event_writer_loop.py`](tests/unit/test_event_writer_loop.py), [`test_event_writer_kafka.py`](tests/integration/test_event_writer_kafka.py) |
| The compaction of the event table rewrites the small files of the settled days without changing a row, leaves the current day alone, keeps a pinned snapshot readable, lists the days in a dry run without a change, and a writer that loaded the table before the compaction appends afterwards without loss or duplicate | [`test_table_maintenance_statements.py`](tests/unit/test_table_maintenance_statements.py), [`test_table_maintenance.py`](tests/integration/test_table_maintenance.py) |
| The expiry of snapshots, started with `--expire`, keeps a tagged snapshot and its rows, removes the same snapshot without a tag, keeps the newest snapshots it is told to keep, lists its candidates in a dry run without a change, and expires nothing without the flag | [`test_table_maintenance_statements.py`](tests/unit/test_table_maintenance_statements.py), [`test_table_maintenance.py`](tests/integration/test_table_maintenance.py) |
| A dataset built before the tags gets a tag from its manifest, that tag keeps the snapshot and its rows through the expiry, the dry run sets nothing, and a snapshot that does not exist, a manifest that has a tag and a snapshot that two tables hold are refused | [`test_snapshot_adopt.py`](tests/unit/test_snapshot_adopt.py), [`test_table_maintenance.py`](tests/integration/test_table_maintenance.py) |
| The orphan removal lists a stray file in the table location and nothing else, deletes only that file and keeps every other file, the rows and the pinned snapshot, leaves a file younger than the window alone, lists only under `--dry-run`, and looks for nothing without the option | [`test_table_maintenance_statements.py`](tests/unit/test_table_maintenance_statements.py), [`test_table_maintenance.py`](tests/integration/test_table_maintenance.py) |
| The measurement shows fewer data files, one more snapshot and more retained files after the compaction, is the same before and after under `--dry-run`, and is not in the report without the option | [`test_table_maintenance_statements.py`](tests/unit/test_table_maintenance_statements.py), [`test_table_maintenance.py`](tests/integration/test_table_maintenance.py) |
| A dataset tags the snapshots it reads before it is built, names the tag in its manifest, leaves no tag after a failed build, and the tags are listed and removed by command | [`test_snapshot_tags.py`](tests/unit/test_snapshot_tags.py), [`test_cli_training_dataset.py`](tests/integration/test_cli_training_dataset.py) |
| `build-training-dataset --events-root` reads the event table at a pinned snapshot and records it, rebuilds a dataset at the recorded snapshot after the table grew, a dataset from the table equals the dataset from the same JSONL, and a missing or empty table fails and creates nothing | [`test_cli_training_dataset.py`](tests/integration/test_cli_training_dataset.py), [`test_events_spark_read.py`](tests/integration/test_events_spark_read.py) |

</details>

Not yet proven: the parity for several entities and at TTL expiry. Not yet built: a mode that uses only events received by `t`. See [STATUS.md](STATUS.md).

### Online stores and feature serving

Redis and Cassandra sit behind one `OnlineStore` protocol
([ADR-013](docs/adr/ADR-013-online-store-protocol.md)), and the feature serving service reads either one
through a `ServingReader` ([ADR-016](docs/adr/ADR-016-feature-serving.md)).

<details>
<summary>9 guarantees</summary>

| Guarantee | Evidence |
|---|---|
| Redis and Cassandra pass one contract suite: round trip, window and correction policy, incomparable counts, replay, concurrent writers, and an expiry that only a written update restarts | [`test_online_store_contract.py`](tests/integration/test_online_store_contract.py) |
| The materializer writes to the backend that the spec names, shown from Kafka to Cassandra without feature code | [`test_materialize_spec_kafka_to_cassandra.py`](tests/integration/test_materialize_spec_kafka_to_cassandra.py) |
| A request gets one entry per entity and feature with a status: `ok`, `missing`, `stale` or `backend_error`. An unknown entity is missing and never a silent null, and a corrupt record fails only its own entry | [`test_feature_service.py`](tests/unit/test_feature_service.py), [`test_feature_service_redis.py`](tests/integration/test_feature_service_redis.py) |
| A request makes one `MGET` against Redis for all of its keys | [`test_feature_service_redis.py`](tests/integration/test_feature_service_redis.py) |
| A stopped and a slow Redis give `backend_error` within the budget, and the service recovers | [`test_feature_service_faults.py`](tests/integration/test_feature_service_faults.py) |
| The fallback policy is explicit: `omit` is the default, `default_value` fills values but keeps the status, and `fail` answers 503 with the feature name | [`test_feature_service.py`](tests/unit/test_feature_service.py) |
| The read on the event loop returns the same entries as the read in a worker thread, also when the backend fails | [`test_async_serving.py`](tests/unit/test_async_serving.py) |
| The service reads Cassandra through its own reader, and a spec runs from events to the service on Cassandra with only `online.store` changed | [`test_serving_reader_cassandra.py`](tests/integration/test_serving_reader_cassandra.py), [`test_cassandra_end_to_end.py`](tests/integration/test_cassandra_end_to_end.py) |
| The embedding endpoint gives every vector a status from Redis and from Cassandra, and a corrupt payload fails only its own entry | [`test_embedding_serving_redis.py`](tests/integration/test_embedding_serving_redis.py), [`test_embedding_serving_cassandra.py`](tests/integration/test_embedding_serving_cassandra.py) |
| The service counts entries by status and requests by outcome, and a blocked event loop shows up as lag | [`test_service_metrics.py`](tests/unit/test_service_metrics.py), [`test_event_loop_lag.py`](tests/unit/test_event_loop_lag.py) |

</details>

The service answers 413 to a request body above 1 MiB, 422 to over-long names and entity values, and 503
when 32 similarity searches already wait. A Redis lookup also has a read deadline (default: the budget) that
includes the wait for a pool connection, so under overload a request that used to be answered late now reports
`backend_error`. These limits are tested but not benchmarked or drilled.

Not yet built: an asynchronous Cassandra reader, a deadline over the whole request (validation, serialization
and a running Cassandra read are outside the deadline) and more than one
service process. The cause of rare timeout bursts is open. They also occur well below saturation. See [STATUS.md](STATUS.md).

### Online access

<details>
<summary>1 guarantee</summary>

| Guarantee | Evidence |
|---|---|
| Batch and streaming features are read through one client with explicit availability and freshness, and missing values are never silently turned into `0` | [`test_unified_online.py`](tests/integration/test_unified_online.py), [`test_online.py`](tests/unit/test_online.py) |

</details>

### Operations and recovery

Prometheus scrapes the service, the two streaming commands, the embedding materializer and Flink. All 25 alert rules have a
runbook and a `promtool` test, and eleven recovery drills have a report in
[docs/drills/](docs/drills/README.md). A drill runs from a test or a script, and its report records
the setup, the numbers and what it does not show.

<div align="center">
<img src="docs/images/recovery-drills.svg" alt="Eleven recovery drills, each run on one laptop: JobManager loss, resubmitted from a retained checkpoint in 45.7 s. TaskManager loss under 10 events per second, running again after 25.6 to 31.8 s with no event lost or counted twice. Kafka broker restart and 130 s outage, no duplicate. Redis stopped for 180 s under 1,000 requests per second, ok again after 7.3 to 8.3 s. Cassandra stopped under load, ok again after 16 to 18 s with the reconnection fix. Online store stopped under the materializer, exit after 0.2 s and a clean resume. Spec upgrade with two versions side by side, longest gap 0.45 s at the service restart. Embedding materializer in a restart loop, Docker starts it 19 times in 10 minutes and the alert StreamCommandStopped fires 135 to 140 s after the fault. A refused embedding record is counted and skipped: no restart, 0 history rows lost, and a lone record fires no alert. Embedding endpoint under load: with Redis stopped the alert fires 146 to 151 s after the stop, and a process at its limit with 8 numbers fires only the latency alert, and only with many requests in flight." width="820">
</div>

<details>
<summary>7 guarantees</summary>

| Guarantee | Evidence |
|---|---|
| Every alert rule names a runbook and fires in a `promtool` unit test, and a healthy case fires none | [`alerts_test.yml`](docker/prometheus/alerts_test.yml), [`test_alert_rules.py`](tests/unit/test_alert_rules.py), [`test_alert_docs.py`](tests/unit/test_alert_docs.py) |
| The materializer and the event writer serve their lag, the time of their last poll and the number of reachable brokers, and Prometheus scrapes the built-in metrics of Flink | [`test_stream_metrics_scrape.py`](tests/integration/test_stream_metrics_scrape.py), [`test_event_writer_metrics.py`](tests/integration/test_event_writer_metrics.py), [`test_flink_metrics.py`](tests/integration/test_flink_metrics.py) |
| The loss of the TaskManager under a constant 10 events per second loses no event and counts none twice, and the job restores a checkpoint (three kill runs and a control run) | [`drill_taskmanager_loss.py`](scripts/drill_taskmanager_loss.py), [drill report](docs/drills/taskmanager-loss-under-load.md) |
| The event writer and the materializer survive a restart and a 130 s outage of the Kafka broker without a restart of their own, with no event lost or written twice | [`test_stream_broker_restart.py`](tests/integration/test_stream_broker_restart.py), [drill report](docs/drills/kafka-broker-restart.md) |
| A Redis stopped for 180 s under 1,000 requests per second gives only `backend_error`, never `ok` or `missing`, and the entries are `ok` again 7.3 to 8.3 s after the start | [`drill_store_outage.py`](scripts/drill_store_outage.py), [drill report](docs/drills/redis-outage-under-load.md) |
| A Cassandra stopped under load gives only `backend_error`, and with the reconnection delay of 1 s to 5 s the entries are `ok` again 16 to 18 s after the start (before the fix 55 to 257 s) | [`test_cassandra_reconnection.py`](tests/unit/test_cassandra_reconnection.py) (the delay policy), [drill report](docs/drills/cassandra-outage-under-load.md) |
| A materializer whose store stops ends with exit code 1 and commits nothing beyond its last write, and a second run resumes with no key missing | [`test_materializer_store_outage.py`](tests/integration/test_materializer_store_outage.py), [drill report](docs/drills/materializer-store-outage.md) |

</details>

Not yet built: metrics of the stores. A 48 h soak of the whole stack passed ([report](docs/soak-full-stack.md)). An optional Slack channel is delivered ([drill](docs/alert-delivery.md)). A 30 h soak of the generic Flink job
passed ([report](docs/benchmarks/soak-stream-job.md)). See [STATUS.md](STATUS.md).

### Continuous integration

The linked tests run in CI on every pull request and push to `main`, plus a nightly run. The drill scripts
and the measurements behind the drill reports do not: a drill is run by hand on one laptop.

| CI job | What it proves |
|---|---|
| Baseline lint and test | Fresh install, Ruff, mypy, all infrastructure-free tests |
| Python 3.11 and 3.12 compatibility | The infrastructure-free tests on the oldest and a middle supported version |
| Redis and Feast serving integration | Generation → backfill → Feast apply → materialization → online parity; the history table, the published-as-of join and the training datasets; the feature service on a real Redis, with a stopped and a slow Redis behind Toxiproxy; the store contract suite |
| Cassandra schema, store and contract suite | A real Cassandra 5.0 node: the table schema, conditional writes, the store contract suite and the serving reader |
| Flink Kafka-to-Redis integration | Full Docker Compose streaming stack, 38 test modules in three shards, on a fresh TaskManager for each module that runs a Flink job, including the paths to Cassandra |
| ML staging stack | The training flow runs against S3-compatible storage, PostgreSQL and an MLflow server. The job fails on a skipped test |
| Prometheus alert rules | `promtool` checks the configuration and runs the unit tests of the alert rules |
| Benchmark smoke (Redis) | The serving benchmark runs end to end against Redis with a short preset |
| Embedding materializer service smoke | The Compose service starts on an empty topic without a restart, writes the history rows of six records from the producer and resumes at its committed offset after a restart. The job also runs the quickstart and its failure case against the service image, and builds the materializer image and compares its redis-py version |

The serving, the Cassandra and the ML staging job fail on a skipped test, so skipped never looks like proven.
In the serving job this includes the online and offline parity tests, which the job requires to run. CI installs
the versions of `uv.lock`.

---

## Full development setup

```bash
git clone https://github.com/oster-dev/featureforge.git
cd featureforge
python3 -m venv .venv && source .venv/bin/activate
python -m pip install -e ".[dev,feature-store,spark,streaming]"
# The Spark tests need a Java 17 JDK; without one they are skipped locally.
# For the versions that CI uses (uv.lock), run instead:
# scripts/ci/install_locked.sh dev,feature-store,spark,streaming

# Batch path: generate → backfill → validate → materialize → serve
docker compose up -d redis
(cd feature_repo && feast apply)
make demo

# Streaming path: Kafka → Flink → Redis, verified end to end
docker compose up -d --build
pytest -v -m integration tests/integration/test_skip_rate_flink_to_redis.py

# Feature specs: validate the shipped specs
python -m featureforge.cli validate-spec
```

Read a feature through the unified online client:

```bash
python -m featureforge.online \
  --user-id user_000290 \
  --reference-time 2026-03-25T00:00:00+00:00 \
  --batch-max-age-seconds 172800 \
  --stream-max-age-seconds 7200
```

Expected output, troubleshooting, and cleanup: [Demo Guide](docs/demo.md). Setup for contributors:
[CONTRIBUTING.md](CONTRIBUTING.md).

---

## Features

| Feature | Path | Entity | Definition |
|---|---|---|---|
| `user_engagement` (7 values) | Batch | `user_id` | Event, play, watch, search counts, unique content, watch time, recency |
| `content_popularity` (8 values) | Batch | `content_id` | Views, unique viewers, watch time, recency |
| `user_play_count_1h` | Streaming | `user_id` | Play events in `(t − 1h, t]`, sliding |
| `user_skip_rate_24h` | Streaming | `user_id` | `skips / (plays + skips)` in `(t − 24h, t]`, 1-minute slide, explicit zero-denominator behavior |
| `content_play_count_1h` | Streaming (spec only) | `content_id` | Play events of a content item in `(t − 1h, t]`, sliding. Computed by the generic job from a YAML spec alone and served from Redis by the spec-driven store and materializer |

All three streaming features are defined as specs in
[`feature_repo/specs/`](feature_repo/specs/) and computed by one generic Flink job.
All three use the spec-driven store and materializer. The first two keep their typed models and command lines as thin wrappers over it.

---

## Status

FeatureForge 1.1.0 is a complete local reference implementation of the scope described above. It
follows [v1.0.0](https://github.com/oster-dev/featureforge/releases/tag/v1.0.0). Delivered since
[v0.1.0](https://github.com/oster-dev/featureforge/releases/tag/v0.1.0), the feature store
foundation: spec-driven streaming features, label specs, training datasets in
two modes (event time and published-as-of), an Iceberg event fact store, Redis and Cassandra behind
one store contract, a feature serving service with measured latency, metrics, a quickstart and a dev
container, alert rules with runbooks and eleven recovery drills for both paths, an ML workflow from a
training dataset to a registered model on a local staging stack, and a Spark history join and
backfill measured up to 50 million rows.

Added in 1.1.0: embeddings from the spec to the endpoint (Redis and Cassandra stores, a serving
endpoint, an exact similarity search, a history table and a materializer), a 48 h soak of the
whole stack, an optional Slack channel for the alerts, and the query plan of the history join
with corrected numbers of its benchmark. The changes are under 1.1.0 in [CHANGELOG.md](CHANGELOG.md).

Known limits at 1.1.0: the scaling of the CLI backfill (`backfill-spec`) is not measured, Cassandra
and `published_as_of` support one entity key. The latency of the embedding endpoint on Cassandra was
measured after 1.1.0 ([report](docs/benchmarks-embeddings.md#cassandra)), and the cause of its rare timeouts
there is open. Work in progress, planned work and every known limit are in **[STATUS.md](STATUS.md)**,
the single source for the current state.

---

## Documentation

Pick a path by the time you have:

| You have | Start with |
|---|---|
| One minute | `make quickstart`, see [See it run](#see-it-run) |
| Five minutes | [notebooks/featureforge-tour.ipynb](notebooks/featureforge-tour.ipynb), a tour from a spec to a measured service that runs without Docker |
| Fifteen minutes | [docs/DESIGN.md](docs/DESIGN.md), the design narrative with the time model, the store contract and a comparison with Feast and Chronon |
| A critical eye | [STATUS.md](STATUS.md), delivered against in progress against planned, and every known limit |

| Document | Content |
|---|---|
| [STATUS.md](STATUS.md) | Delivered vs. in progress vs. planned, known limitations |
| [ARCHITECTURE.md](ARCHITECTURE.md) | Component design and data flow |
| [docs/DESIGN.md](docs/DESIGN.md) | Design narrative: time model, store contract, serving, known limits, comparison with Feast and Chronon |
| [docs/PLATFORM_BLUEPRINT.md](docs/PLATFORM_BLUEPRINT.md) | Target platform design |
| [docs/adr/](docs/adr/) | Architecture decision records (ADR-001 to ADR-035) |
| [SECURITY.md](SECURITY.md) | Scope and how to report a vulnerability |
| [CHANGELOG.md](CHANGELOG.md) | Changes by release |
| [docs/streaming-migration.md](docs/streaming-migration.md) | Streaming provenance and verification boundaries |
| [docs/demo.md](docs/demo.md) | Reviewer walkthrough |
| [notebooks/featureforge-tour.ipynb](notebooks/featureforge-tour.ipynb) | A tour from a spec to a measured service, runs without Docker |
| [docs/benchmarks.md](docs/benchmarks.md) | Serving benchmarks: method, numbers and limits |
| [docs/benchmarks-streaming.md](docs/benchmarks-streaming.md) | Streaming job benchmarks: method, numbers and limits |
| [docs/benchmarks-history-join.md](docs/benchmarks-history-join.md) | Spark history join and backfill at scale: method, numbers and limits |
| [docs/benchmarks-embeddings.md](docs/benchmarks-embeddings.md) | Embedding endpoint benchmarks: method, numbers and limits |
| [docs/soak-full-stack.md](docs/soak-full-stack.md) | 48 h soak of the whole stack: setup, numbers and open questions |
| [docs/alert-delivery.md](docs/alert-delivery.md) | Alerts in Slack: setup and measured delivery |
| [docs/observability.md](docs/observability.md) | Prometheus and Grafana for the serving and the streaming path, the 25 alert rules |
| [docs/drills/](docs/drills/README.md) | Eleven recovery drills: setup, numbers, what each shows and what it does not |
| [docs/runbooks/](docs/runbooks/) | Batch path: stale features, failed backfill, failed materialization. Feature service: down, backend errors, stale entries, slow lookups, slow store, spec rollback. Embedding endpoint and search. Streaming path: Flink target down, broker unreachable, command stalled, process stopped, records rejected, event identity conflict. Maintenance: table maintenance stale, Pushgateway down |
| [docs/aws-production-profile.md](docs/aws-production-profile.md) | Documented AWS mapping (S3, DynamoDB) |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Local setup and test execution |

---

## License

MIT, see [LICENSE](LICENSE).

<div align="center">
<br>
<sub>Every guarantee links to a test or a drill report. What is not proven is listed in <a href="STATUS.md">STATUS.md</a>.</sub>
<br>
<sub><a href="#top">Back to top</a></sub>
</div>
