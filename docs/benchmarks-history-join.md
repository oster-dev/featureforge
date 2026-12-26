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
| join, seconds | 3.0 | 3.5 | 4.0 | 11.9 |
| join, peak GB | 3.8 | 4.4 | 6.1 | 7.4 |
| backfill, seconds | 4.3 | 5.6 | 5.8 | 21.8 |
| backfill, peak GB | 4.7 | 6.0 | 7.3 | 8.6 |

Versions per entity of the history join, 50,000,000 versions and 1,000,000 observations. The
join sorts the versions and the observations of one entity together. The 20-version row
is the median of three runs (9.3, 11.9 and 13.5 s), the 11.9 s run is shown:

| Versions per entity | Entities | Seconds | Peak GB |
|---:|---:|---:|---:|
| 20 | 2,500,000 | 11.9 | 7.4 |
| 200 | 250,000 | 9.8 | 7.5 |
| 1000 | 50,000 | 9.6 | 7.6 |
| 5000 | 10,000 | 14.0 | 8.0 |

Up to 10M rows the time is dominated by the 1,000,000 observations, so differences of a few
seconds are not meaningful. Do not read a throughput per input row from the small sizes.

## Query plan of the join

`--explain` prints the physical plan of the run and exits. `--conf KEY=VALUE` sets a Spark SQL
setting before the run. The plan is the initial plan of Spark 3.5.9 with adaptive execution.

The join sorts the versions and the observations of one entity together and takes, for each
observation, the last version before it:

- A `Union` of the versions and the distinct observations, one `Exchange` by the entity key, a
  `Sort` on the reversed ranking order of `published_as_of` and a running `Window` with
  `last(..., ignorenulls)`. There is no join and no pairing of an observation with its earlier
  versions.
- A version at the observation time sorts before the observation, so `published_at <= t` holds.
- On the benchmark data the result equals the earlier formulation: no row is in only one of
  the two results, for 50,000 observations at 20, 200 and 1,000 versions per entity. The tests
  of `published_as_of_frame` pass.

The earlier formulation (commit `294f6fe`) was a `SortMergeJoin LeftOuter` that built every pair
of an observation and an earlier version, about 10, 100 and 500 rows per observation at 20, 200
and 1,000 versions per entity. A `Sort`, a `WindowGroupLimit` and a `Window` followed. Spark 3.5
derives the `WindowGroupLimit` from `row_number() = 1`. It runs after the join and the sort, so
it saved work in the window only. Without it (`--conf
spark.sql.optimizer.excludedRules=org.apache.spark.sql.catalyst.optimizer.InferWindowGroupLimit`)
that formulation took 14.2 s and 51.2 s at 200 and 1,000 versions instead of 12.6 s and 36.5 s.

At 50,000,000 versions and 1,000,000 observations, seconds:

| Versions per entity | Earlier formulation | Current formulation |
|---:|---|---|
| 20 | 10.1, 7.9, 7.3 | 13.5, 11.9, 9.3 |
| 200 | 12.6 | 9.8 |
| 1000 | 36.5 | 9.6 |
| 5000 | not measured | 14.0 |

The time of the earlier formulation grows with the versions per entity, because the join output
grows (50 times the rows from 20 to 1,000 versions, 3.6 times the time). The time of the current
formulation does not. At 20 versions it is slower: 11.9 s against 7.9 s and 9.3 s against 7.3 s
in two runs taken one after the other. It sorts every version by the whole ranking order, the
earlier one only by the entity. This cost was not isolated.

## Observations, skew and a prefilter

The same code varied by up to 40 percent between sessions (the sorted join at 5,000,000
observations took 6.2 to 6.5 s in one session and 8.4 to 9.2 s in the next). Only numbers
from one run are compared below. The first run of a session includes the start of Spark.

**Observations.** 20,000,000 versions, 20 per entity (1,000,000 entities). The two formulations
ran alternately on the same data, seconds. The earlier formulation is the one before #322
(commit `294f6fe`). To reproduce, run the sweep over `--observations` at that commit and at `main`.

| Observations | Sorted join | Earlier join |
|---:|---|---|
| 100,000 | 5.59, 5.86 | 3.44, 3.70 |
| 1,000,000 | 6.93, 5.55, 4.78, 4.31 | 4.67, 4.34, 3.45, 3.75 |
| 5,000,000 | 6.19, 6.53 | 9.40, 7.65 |

The earlier join builds about 10.5 rows per observation at 20 versions per entity, so its time
grows with the observations. The sorted join sorts every version once, so its time stays about
the same, with an extra cost of about 2 s at 20,000,000 versions that does not depend on the
observations. At 100,000 observations it is 58 to 62 percent slower, at 5,000,000 it is 15 to
34 percent faster. At 1,000,000 the difference is within the spread. The two meet between
1,000,000 and 5,000,000 observations. An interpolation gives 2,000,000 to 3,000,000, which was
not measured.

**Skewed keys.** `--hot-share P` moves P percent of the versions and P percent of the
observations to one entity. 20,000,000 versions, 1,000,000 observations, 20 versions per entity
otherwise. Seconds, one run each (0 percent has two runs, the first with the start of Spark):

| Share of the hot entity | Versions of it | Observations of it | Sorted join | Earlier join |
|---:|---:|---:|---|---|
| 0 | - | - | 5.93, 6.72 | 3.80, 3.95 |
| 1 | 200,000 | 10,000 | 7.56 | not run |
| 10 | 2,000,000 | 100,000 | 7.23 | not run |
| 50 | 10,000,000 | 500,000 | 11.35 | not run |

The earlier join was not run with a hot entity at this size. It would build about 1 billion,
100 billion and 2.5 trillion pairs for that entity. In a smaller run (2,000,000 versions,
100,000 observations) with the same method it took 1.79 s without a hot entity, 4.25 s at
1 percent and 45.68 s at 3 percent, while the sorted join took 1.54 s and 1.45 s. Both
formulations gave the same rows in these runs and at 0 percent with 20,000,000 versions
(`exceptAll` in both directions, zero rows). The memory of the partition of the hot entity was
not measured.

**A prefilter, tested and not adopted.** A left semi join of the versions with the distinct
entity keys of the observations before the union drops the versions of entities without an
observation: `history_frame.join(asked.select(entity_key).distinct(), entity_key, "left_semi")`.
20,000,000 versions with 1,000,000 entities, two runs each in one session, seconds:

| Observations | Sorted join | With the prefilter |
|---:|---|---|
| 100,000 (10 percent of the entities) | 6.27, 3.98 | 2.86, 2.58 |
| 1,000,000 | 5.50, 7.22 | 6.98, 7.23 |
| 5,000,000 | 9.17, 8.42 | 11.30, 9.59 |

It helps when the observations cover few entities and costs up to 23 percent when they cover
most of them. Which case is common is not known, so the formulation stays as it is.

## Limits

- Most cells are one run, with a warm file cache. The same code varied by up to 40 percent
  between sessions, so compare only numbers from one run.
- The history is a Parquet frame. The Iceberg scan, the catalog and the snapshot pin are not
  measured.
- The backfill reads events as a Spark frame. The CLI `backfill-spec` builds one Python object
  per event from JSONL (`events_to_frame`); that path is not measured here.
- Uniform keys and times, except in the skew runs with one hot entity. Bursts are not
  measured.
- One entity key, no sequence aggregation, update policy `componentwise_monotonic`.
- One machine. Nothing here says how the join behaves on a cluster.
- The script does not check the values. It checks that every observation gets one row.
  The values are covered by the tests of the oracle `published_as_of`.
- The plan comes from `--explain`, which shows the initial plan. Adaptive execution may change
  it at run time. The two formulations are compared with one run per configuration, except
  at 20 versions per entity (three runs each, two of them paired). The skew runs move up
  to 50 percent of the rows to one entity. The memory of that partition was not measured,
  and on a cluster it has to fit one executor or spill.

## Reproduce

    python scripts/benchmark_history_join.py --scenario join --rows 50000000 --output r.jsonl
    python scripts/benchmark_history_join.py --scenario backfill --rows 50000000 --output r.jsonl
    python scripts/benchmark_history_join.py --scenario join --rows 50000000 --per-entity 200
    python scripts/benchmark_history_join.py --scenario join --rows 50000000 --per-entity 1000
    python scripts/benchmark_history_join.py --scenario join --explain
    python scripts/benchmark_history_join.py --scenario join --rows 20000000 --observations 100000
    python scripts/benchmark_history_join.py --scenario join --rows 20000000 --hot-share 10
    python scripts/benchmark_history_join.py --table r.jsonl
