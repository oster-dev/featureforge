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
- The events per second depend on the size of the run, because the output windows do not grow with
  the events. See the section on the window overlap. The factors of the parallelism compare equal
  loads.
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

Not shown: where the time goes inside the windows and sink operator. The next section shows that
the cost follows the number of windows.

## Window overlap

The same job with two variants of the spec: a slide of 10 minutes (6 windows per event) and of 30
minutes (2) instead of 1 minute (60). The specs are `fixtures/specs/user_play_count_1h_slide10m.yaml`
and `..._slide30m.yaml`, for example
`python scripts/benchmark_stream_parallelism.py --spec-file fixtures/specs/user_play_count_1h_slide10m.yaml --levels 1 --events 30000 --record`.
Parallelism 1, two runs per size at commit ed6b0eb. The row with 6,000 events is from the report at
c7e6f02 (three runs). The load keeps 1,000 users and 30 minutes of event time, so the number of
output windows does not grow with the number of events. Every run passed the check of the sum.

| Slide (windows per event) | Events | Output windows | Run time s | Events/s | Window updates/s |
|---|---|---|---|---|---|
| 1 min (60) | 3,000 | 69,648 | 143.6 | 20.9 | 1,253 |
| 1 min (60) | 6,000 | 79,954 | 252.8 | 23.7 | 1,424 |
| 10 min (6) | 10,000 | 7,942 | 41.6 | 240.2 | 1,441 |
| 10 min (6) | 30,000 | 8,017 | 112.7 | 266.3 | 1,598 |
| 30 min (2) | 20,000 | 2,012 | 30.0 | 665.9 | 1,332 |
| 30 min (2) | 60,000 | 2,034 | 84.5 | 710.4 | 1,421 |

Findings:

- At the largest size of each spec the job does 1,424, 1,598
  and 1,421 window updates per second, although the windows per event differ by a
  factor of 30. The cost follows the windows, not the events. The slide of a spec is a throughput
  setting: 266 events per second at 10 minutes and 710 at 30
  minutes, against 23.7 at 1 minute.
- A fit of the run time to the start, the events, the window updates and the output windows gives
  0.6 s, 0.26 ms per event, 0.56 ms per window update and
  0.61 ms per output window, with a largest deviation of 1.1 s over the six
  points. Six points for four parameters leave two degrees of freedom, and the update and the output
  both grow with the number of windows. Only their sum (about 1.2 ms per
  window) is reliable.
- The events per second depend on the size of the run: 20.9 at 3,000 events and
  23.7 at 6,000 for the same spec, because the output windows
  (69,648 and 79,954) hardly grow with the events. The window update is
  the unit that carries over to other loads. The factors of the parallelism above compare equal loads
  and are not affected.
- There is almost no fixed start-up part. What looks like one in a fit of two sizes of one spec is the
  writing of the output windows at the end, which depends on the spec, the users and the minutes.

The next section shows where the time of one window update goes.

## State cache of the Python worker

The window state lives in the JVM, and the Python worker reaches it through a cache. A profile of the
worker (`python.profile.enabled`) for the 10 minute slide with 10,000 events at parallelism 1 shows
that the default cache is too small for this job: 55,206 blocking requests for the state of 60,000
window updates, about 285 µs each. The functions of the job are not the cost: `add` took 0.97 s for
its 60,000 calls in the profile, and the same functions called without Flink take about 2 µs for an
update, 4 µs for an output window and 9 µs for an event.

With `python.state.cache-size=100000` the blocking requests fall to 7,942, the number of output
windows. Reports at the same sizes as above, two runs each (the 6,000 event row of the default is the
report of c7e6f02), with the option set through `--flink-option`:

| Slide (windows per event) | Events | Default s | Cache 100000 s | Factor | Updates/s default | Updates/s cache |
|---|---|---|---|---|---|---|
| 1 min (60) | 3,000 | 143.6 | 84.3 | 1.70 | 1,253 | 2,136 |
| 1 min (60) | 6,000 | 252.8 | 133.9 | 1.89 | 1,424 | 2,689 |
| 10 min (6) | 10,000 | 41.6 | 25.8 | 1.61 | 1,441 | 2,326 |
| 10 min (6) | 30,000 | 112.7 | 65.8 | 1.71 | 1,598 | 2,735 |
| 30 min (2) | 20,000 | 30.0 | 24.6 | 1.22 | 1,332 | 1,624 |
| 30 min (2) | 60,000 | 84.5 | 68.1 | 1.24 | 1,421 | 1,763 |

- The gain is 1.6 to 1.9 times at 60 and 6 windows per event and 1.2 times at 2. With the cache the
  specs with 60 and 6 windows do about the same number of window updates per second, the spec with
  2 windows fewer, probably because the cost of an event and of an output window weighs more there.
- The cost that remains is in state calls too: writing the changed state back at the end of every
  bundle (`commit`, 19.5 s cumulative in the profile, more than before because more state waits in
  the cache until then), the read when a window fires (7,942 requests, about 517 µs each) and the
  timers (120,000 registrations, 2.0 s).

Limits: the cache has to hold the live states, here 1,000 users times up to 60 windows. With many more
entities the requests come back. The memory of the worker is not measured. The profile is one run per
setting and its log is not in the repository. The name and the default of the option are not checked
against the PyFlink documentation, the number of requests shows that it works.

Run it with
`python scripts/benchmark_stream_parallelism.py --flink-option python.state.cache-size=100000 --levels 1 --events 6000 --record`.

## Publish latency per Flink parallelism

Setup: one TaskManager with 4 slots (6144m), Docker VM with 14 CPUs and 7.75 GiB on an
Apple M4 Pro, Flink 1.20.3, spec `user_play_count_1h`, 1000 users, watermark delay 10 s.
"Flink side" is the Kafka record timestamp of the feature minus (observation time + watermark
delay). "End to end" is `published_at` minus the same floor. Medians (p50) in seconds.

| Rate (events/s) | Parallelism | Flink side p50 | End to end p50 | Notes |
|---|---|---|---|---|
| 10 | 1 | 3.17 | 4.27 | `publish-latency-rate10-f49d099.json`, 5 min, 1 run |
| 10 | 2 | 3.19 | 4.09 | same file |
| 10 | 4 | 5.57 | 6.64 | same file, 1 run |
| 10 | 4 | 3.09 | 4.29 | repeat, 6 min, not recorded as a file |
| 40 | 4 | 7.77 / 6.81 | 8.68 / 8.16 | `publish-latency-rate40-3307389.json`, 2 runs |
| 40 | 4 | 5.28 | 6.38 | third run, not recorded as a file |
| 50 | 1 | 135.2 / 142.4 | 136.4 / 193.4 | `publish-latency-rate50-793d2d9.json`, overloaded |
| 50 | 2 | 63.2 / 54.9 | 74.3 / 58.1 | overloaded |
| 50 | 4 | 9.2 / 7.4 | 10.4 / 7.9 | keeps up |

Capacity (bounded job, `stream-parallelism-c7e6f02.json`): 23.7, 37.9 and 60.8 events/s for
parallelism 1, 2 and 4. At 50 events/s parallelism 1 and 2 are below capacity, so the backlog
grows during the load and the latency climbs to about 3 minutes (parallelism 1) and 1.5 to
2 minutes (parallelism 2). Those numbers describe overload, not a steady latency. In the second
run at parallelism 1 the materializer started 167 s after the load, so only 1000 records were
measured.

Reproduce (clean tree, writes `docs/benchmarks/publish-latency-rate<rate>-<commit>.json`):
`python scripts/benchmark_publish_latency.py --record --levels 4 --rate 40 --minutes 6 --repeats 2`.

### What is not established

Parallelism 4 varies by about 2.5 s between runs with the same settings (5.28 to 7.77 s Flink
side at 40 events/s), so it does not meet the 10 % repeatability rule. The first 10 events/s run
showed parallelism 4 about 2.4 s slower than 1 and 2; one repeat did not reproduce it. The
cause of the variation is unknown.

Checked and ruled out or not supported:
- Checkpoint delay: both sinks use `AT_LEAST_ONCE`, so records are not held until a checkpoint.
- Sparse partitions holding back the watermark: at 40 events/s each partition gets about
  10 events/s, as parallelism 1 at 10 events/s, and the latency did not drop. In the repeat at
  10 events/s the median watermark spread between subtasks was 0.0 s and there was no
  backpressure.
- Resource pressure in the Docker VM: one-minute `docker stats` samples during two runs at
  40 events/s show the TaskManager at 3.3 to 3.4 GiB and up to about 700 % CPU of 1400 %.
  Shorter bursts are not visible at that resolution.
- Code change: no difference in `jobs`, `scripts`, `src` or the Docker files between `f49d099`
  and the later runs.

## Reproduce

Needs a clean tree and four task slots. Docker Desktop had 7.7 GiB in the reported runs.
If the TaskManager is killed for lack of memory, raise it to 16 GB:

    python scripts/benchmark_stream_parallelism.py --smoke
    caffeinate -dimsu python scripts/benchmark_stream_parallelism.py --record

The script starts the TaskManager with `docker/compose.scale.yml` itself. Afterwards
`docker compose up -d --force-recreate --no-deps taskmanager` restores two slots.
