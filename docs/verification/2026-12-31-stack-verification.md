# Verification of the locked stack, 2026-12-31

Commit: 89334ef (main, in sync with origin/main). Flink 1.20.3 (commit 01e3a6d), one
TaskManager with 4 slots and 6,144 MiB process memory (`docker/compose.scale.yml`), Docker Desktop
VM with 7.75 GiB. Runs between 18:00 and 19:00 CET, in the locked venv.

## Streaming benchmark

`python scripts/benchmark_stream_parallelism.py --events 6000 --repeats 1`, spec
`user_play_count_1h`, 1,000 users. Reference: `docs/benchmarks/stream-parallelism-c7e6f02.json`
(median of three runs).

| Parallelism | Run time s | Events/s | Window updates/s | Reference run time s | Difference |
|---|---|---|---|---|---|
| 1 | 251.43 | 23.9 | 1,431.8 | 252.8 | -0.5% |
| 2 | 157.0 | 38.2 | 2,293.0 | 158.3 | -0.8% |
| 4 | 98.94 | 60.6 | 3,638.6 | 98.7 | +0.2% |

Speedup 1.60 at two and 2.54 at four (reference 1.60 and 2.56). Every run had 79,954 windows,
`play_count_sum` 360,000 (expected 360,000), no duplicate and no late record.

A first smoke run with 20,000 events at parallelism 1 took 742.09 s (27 events/s, 1,617.1 window
updates/s, 86,919 windows, sum 1,200,000, correct). Its levels 2 and 4 were interrupted by hand.
The rate depends on the size of the run (see `docs/benchmarks-streaming.md`), so this run is not
compared with the reference.

## Failed runs

- First run of parallelism 4: the job failed with `Recovery is suppressed by
  NoRestartBackoffTimeStrategy`, cause "TaskManager is no longer reachable". Docker had restarted
  the TaskManager (`RestartCount=1`, `OOMKilled=false`, `ExitCode=0`). The cause of the exit is
  not established. The same level, run again after a clean recreate of the TaskManager, passed.
- One run of parallelism 1 failed while `pytest` ran the integration tests with the stack up.
  `tests/integration/test_generic_job_partitions.py:44` recreates the TaskManager
  (`--force-recreate`). Started at 18:51:32 with `RestartCount=0`. Benchmarks and integration tests
  must not run at the same time.

## Tests

- `pytest tests/unit -q`: 2,234 passed, 3 skipped, 88 s. The skips are in
  `tests/unit/test_dependency_lock.py:45` (an install without the lock).
- An earlier local run of the whole suite without the stack reported 2,245 passed and 3 skipped.
  The difference of 11 tests is not examined.
- CI on `main`: green, nine jobs.

## Flink metrics for the alert rules

All names that the alert rules and dashboards use (`flink_*`) exist in Prometheus while a job runs.
Three further hits of the search (`flink_options`, `flink_side`, `flink_integration`) are JSON keys
of benchmark reports and the name of `scripts/ci/run_flink_integration.sh`, not metrics.

## What this does not show

- One run per level instead of three, so no range of the repeats.
- One machine. The result says nothing about several TaskManagers.
- No cause for the first TaskManager exit.
