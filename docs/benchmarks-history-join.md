# Benchmark: Spark history join and backfill at scale

This report measures the two Spark computations of the training dataset on synthetic data
on one laptop: the `published_as_of` join (`published_as_of_frame`, ADR-010, ADR-014) and
the event-time backfill (`backfill_spec`). The script is `scripts/benchmark_history_join.py`.

## Setup

| Item | Value |
|---|---|
| Machine | macOS 26.6.2, arm64, 14 CPU cores, 24 GB RAM |
| Spark | 3.5.9, `local[*]`, driver memory 12 GB, 200 shuffle partitions, UI off, UTC |
| Spec | `feature_repo/specs/user_skip_rate_24h.yaml` (one entity key, 24h window, TTL 25h) |
| Runs | one run per row, each in its own process, work directory on the local disk |

The CLI sessions (`create_local_session`, `create_history_session`) use Spark's default driver
memory and 4 shuffle partitions. The numbers below do not describe them.

## Data

- **join:** a history of N versions, 20 versions per entity unless stated, spread over 7 days,
  and 1,000,000 observations at uniform times. Every observation gets one result row.
- **backfill:** N events, 140 events per user over 7 days (about 20 in each 24h window),
  and 1,000,000 observations. Every observation gets one result row.
- The generator uses fixed arithmetic, so a run is reproducible. Keys and times are uniform;
  there is no skew.

## What is timed

The time covers the read of the Parquet input, the computation and the write of the Parquet
result. Generating the input is not part of it. The peak memory is the resident memory of the
Python process and the JVM below it, sampled twice a second. It includes heap that the
generation of the data left in the same JVM, so it is an upper bound.

## Results

Scaling of the input, 1,000,000 observations in every run:

| Scenario | 1M | 5M | 10M | 50M |
|---|---:|---:|---:|---:|
| join, seconds | 4.3 | 3.6 | 4.6 | 11.0 |
| join, peak GB | 2.9 | 4.2 | 3.6 | 5.0 |
| backfill, seconds | 4.4 | 6.1 | 7.0 | 23.8 |
| backfill, peak GB | 4.1 | 5.7 | 6.9 | 8.6 |

Versions per entity of the history join, 50,000,000 versions and 1,000,000 observations. The
join pairs an observation with every earlier version of its entity, about 10, 100 and 500
on average here:

| Versions per entity | Entities | Seconds | Peak GB |
|---:|---:|---:|---:|
| 20 | 2,500,000 | 11.0 | 5.0 |
| 200 | 250,000 | 10.2 | 8.7 |
| 1000 | 50,000 | 14.1 | 8.3 |

Up to 10M rows the time is dominated by the 1,000,000 observations, so differences of a few
seconds are not meaningful. Do not read a throughput per input row from the small sizes.

## Limits

- One run per configuration, no repeats, warm file cache. There is no measure of variance.
- The history is a Parquet frame. The Iceberg scan, the catalog and the snapshot pin are not
  measured.
- The backfill reads events as a Spark frame. The CLI `backfill-spec` builds one Python object
  per event from JSONL (`events_to_frame`); that path is not measured here.
- Uniform keys and times. Hot users or bursts would change the shuffle.
- One entity key, no sequence aggregation, update policy `componentwise_monotonic`.
- One machine. Nothing here says how the join behaves on a cluster.
- The script does not check the values. It checks that every observation gets one row.
  The values are covered by the tests of the oracle `published_as_of`.
- Why the time stays flat with more versions per entity was not examined. The query plan was
  not inspected.

## Reproduce

    python scripts/benchmark_history_join.py --scenario join --rows 50000000 --output r.jsonl
    python scripts/benchmark_history_join.py --scenario backfill --rows 50000000 --output r.jsonl
    python scripts/benchmark_history_join.py --scenario join --rows 50000000 --per-entity 200
    python scripts/benchmark_history_join.py --table r.jsonl
