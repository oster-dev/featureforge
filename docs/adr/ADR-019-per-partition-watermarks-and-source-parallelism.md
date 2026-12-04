# ADR-019: Per-partition watermarks and source parallelism

Status: Accepted (2026-12-04)

## Context

The generic Flink job builds its watermark after the Kafka source, because the Python timestamp
assigner cannot be passed to `from_source`. With one partition this was correct. With several
partitions a source subtask merged the partitions it read into one watermark, so events of the
partition read later counted as late. A subtask without data never advanced its watermark and
left windows open. The job also called `env.set_parallelism(1)`, which hid both problems because
`flink run --parallelism` had no effect (PR #208).

## Decisions

1. **One source subtask per partition.** `--source-parallelism` sets the parallelism of the Kafka
   source and the watermark generator. It should equal the number of partitions of the input
   topic, so every partition has its own watermark and the operators downstream take the minimum.
   With fewer subtasks than partitions, watermarks of several partitions can still be merged.
2. **Downstream parallelism comes from the caller.** `flink run --parallelism` takes effect.
   The job no longer overrides it. The default of the source parallelism is 1, so existing
   callers behave as before.
3. **Idleness is a choice.** `--idle-timeout-seconds` marks a source subtask without data as idle.
   It is off by default. An event that arrives after the watermark moved on without its
   partition is late and goes to the late topic, so a deployment sets a timeout deliberately.
4. **Evidence.** `tests/integration/test_generic_job_partitions.py` fails before and passes
   after the change for two partitions and for one partition read by two subtasks. The
   measurement in `docs/benchmarks-streaming.md` shows 23.7, 37.9 and 60.8 events per second at
   parallelism 1, 2 and 4 (1.60 and 2.56 times), with the same output at every level.
5. **Out of scope.** The materializer, the event writer and the validation job still read one
   partition. `approx_distinct` under parallelism is not verified for Flink (ADR-017 records
   different sketch merges for Spark). A cluster with several TaskManagers is not measured.
   Where the time goes inside one window update is not measured.

## Consequences

- `--parallelism N` can now raise the throughput, up to the free task slots. The Compose
  TaskManager has two slots. The benchmark uses `docker/compose.scale.yml` with four.
- The operator keeps the source parallelism in step with the number of partitions. A mismatch
  does not fail. It shows as merged watermarks or as idle subtasks.
- At parallelism 1 the operator that holds the windows limits the throughput: about 1,400 to
  1,600 window updates per second on the measured laptop, for 60, 6 and 2 windows per event.
  The cost follows the windows, not the events, so the slide of a spec is a throughput setting.
  Most of the cost of an update is a blocking read of its state from the JVM, and a larger Python
  state cache removes most of these reads: 1.2 to 1.9 times in the measured runs
  (docs/benchmarks-streaming.md).
- Every later change to the watermark or the partitions has a test that fails without it.
