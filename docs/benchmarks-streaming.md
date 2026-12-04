# Streaming job benchmarks

Status: first baseline. Numbers describe one laptop, one TaskManager and the commit named
below. They are measurements, not guarantees.

## Setup

| Item | Value |
|---|---|
| Machine | Apple M4 Pro, 14 logical CPUs, 24 GB, macOS-26.6.2-arm64-arm-64bit-Mach-O |
| Docker Desktop | 14 CPUs, 7.7 GiB |
| Flink | 1.20.3, one TaskManager with 4 slots and 6144 MB (`docker/compose.scale.yml`), a fresh container for every run |
| Commit | c7e6f02faca28a187a54d02d8807083454c76864, clean tree |
| Job | `jobs/feature_from_spec.py` with the spec `user_play_count_1h`: a 1 hour window that slides every minute, so every event updates 60 windows |
| Data | 6,000 play events, 1,000 users, 30 minutes of event time, keyed by user over the partitions of the input topic |
| Parallelism | `--parallelism p` and `--source-parallelism p` on a topic with p partitions |
| Method | the topic is filled first, a bounded job reads it, and the time runs from RUNNING to the end of the job (Flink REST API). 3 runs per level in the order 1, 2, 4, repeated |

The machine was on AC power and kept awake with `caffeinate -dimsu`.

## Results

Report: `docs/benchmarks/stream-parallelism-c7e6f02.json`. Medians of three runs, the range
of the events per second in brackets. A window update is one event added to one window, so it is
60 times the events per second.

| Parallelism | Events/s | Window updates/s | Run time s | Speedup | Efficiency |
|---|---|---|---|---|---|
| 1 | 23.7 (23.7 to 23.8) | 1,424 | 252.8 | 1.00 | 100% |
| 2 | 37.9 (37.8 to 38.0) | 2,274 | 158.3 | 1.60 | 80% |
| 4 | 60.8 (60.5 to 60.8) | 3,648 | 98.7 | 2.56 | 64% |

Every run was checked. The sum of `play_count` over the last value of each window equals 60 times
the number of events (360,000), the output has 79,954 windows at every
level with no duplicate, and the late topic stayed empty.

Findings:

- The throughput grows with the parallelism: 1.60 times at two and 2.56 times at four. There is
  no knee up to four on this machine.
- The rate in events per second is low for a spec where every event updates 60 windows. The
  unit that fits is the window update, about 1,400 per second at parallelism 1. The profile
  below shows which operator limits it.
- The runs of one level differ by less than 1 percent.

Limits:

- One laptop. The 14 CPUs are shared by Flink, Kafka, Redis and the other containers.
- One TaskManager. A cluster with several TaskManagers and a network between them is not
  described.
- The run time contains a fixed part (start of the Python workers, closing the windows at the end
  of the bounded input). It is not separated. A test run with 3,000 events at parallelism 4 (not in
  the report) took 58.2 s, which hints at a fixed part of roughly 15 to 20 s. This is an estimate
  from two points, so the speedup in steady state may be higher than in the table.
- A bounded read of a filled topic. A live producer, a backlog and a recovery are not measured.
- Only the source parallelism equal to the number of partitions was measured, and only this spec.
- Kafka, the materializer and the stores are not part of the measurement.
- The TaskManager (6144 MB), the JobManager (1024 MB) and the other containers ran in a Docker
  VM of 7.7 GiB. The memory pressure of the VM was not measured.

## Profile

Commit dcdd327, report `docs/benchmarks/stream-profile-dcdd327.json`. The same load as
above with 3,000 events, sampled every 5 s with `docker stats` and the Flink REST API while the
job ran (21 samples at parallelism 1, 9 at 4). The sampling costs CPU and the
mean includes the start and the end of a run, so these are not throughput numbers. The operator
columns show busy / backpressured / idle in milliseconds per second, averaged over the subtasks
and the samples. Run it with `python scripts/profile_stream_job.py --record`.

| Parallelism | Samples | TaskManager CPU, mean (max) | Source chain | Dedupe | Windows and sink |
|---|---|---|---|---|---|
| 1 | 21 | 167% (312%) | 527 / 428 / 0 | 12 / 656 / 238 | 976 / 0 / 21 |
| 4 | 9 | 603% (704%) | 999 / 0 / 1 | 0 / 0 / 778 | 924 / 0 / 59 |

Findings:

- At parallelism 1 the operator with the windows and the sink limits the job. It is busy for
  976 ms per second, nothing behind it blocks, and the two operators before it are
  backpressured (428 and 656 ms per second).
- At parallelism 4 the windows and sink operator is still busy for 924 ms per second
  and the source chain for 999. Nothing is backpressured, so two stages are near
  their limit together. Busy time includes the wait for a Python worker, so it is not CPU time.
- The TaskManager used 167% of a CPU at parallelism 1 and 603% at 4, of the
  1400% that the Docker VM has. The machine was not the limit. Per slot the use is about the same
  (167% against 151%).
- Divided by the rate of the benchmark above, that is about 71 ms of CPU per event
  at parallelism 1 and 99 ms at 4. CPU and rate come from different runs, so this
  is approximate. The work per event grows by about 41% at
  parallelism 4, which fits a speedup of 2.56 instead of 4. The cause (exchange between subtasks,
  more workers, uneven partitions) is not measured.
- Kafka averages 10 to 12% of a CPU and peaks at about one CPU. Cassandra and the other
  containers use less.

Not shown: where the time goes inside the windows and sink operator, and whether the window
overlap is the cause. Both need a profile inside the Python worker or a spec with a smaller
overlap.

## Reproduce

Needs a clean tree and four task slots. Docker Desktop had 7.7 GiB in the reported runs.
If the TaskManager is killed for lack of memory, raise it to 16 GB:

    python scripts/benchmark_stream_parallelism.py --smoke
    caffeinate -dimsu python scripts/benchmark_stream_parallelism.py --record

The script starts the TaskManager with `docker/compose.scale.yml` itself. Afterwards
`docker compose up -d --force-recreate --no-deps taskmanager` restores two slots.
