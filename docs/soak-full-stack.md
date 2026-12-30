# Whole-Stack Soak: 48 Hours, Default Configuration

This page records the result of the 48-hour soak of the whole stack (`scripts/soak_full_stack.py`). It answers one question: does the pipeline stay stable for two days, including the point where the 24-hour dedupe TTL starts to expire keys?

**Result: `ok`.** 16,870 samples, none outside `RUNNING`, 0 restarts, freshness always below the SLO of 900 s, and a dedupe state that grows linearly for 24 hours and then stays flat.

> [!NOTE]
> The raw data of this run (`output/soak/`, ignored by git) is not committed. The figures on this page cannot be
> checked from the repository.

`ok` means that every check of the script held: it ran to the end and reached the last window, the sum of the
window counts and the number of input records match what was sent, the late topic stayed empty, there were no
delivery errors, restarts, reader errors or job exceptions, the job was always running, the materializer was
alive, at most 0.1 percent of the served entries after the warm-up were neither `ok` nor `stale`, and the service
returned the last window of every user. `stale` counts as good in the serving check.

## Setup

| Item | Value |
|---|---|
| Command | `caffeinate -dimsu python scripts/soak_full_stack.py --minutes 2880 --warmup 20 --wait 3600` |
| Start | 2026-12-15 11:54:50 UTC (run id `20261215T115450Z`) |
| Duration | 48 hours of load, then up to 3600 s of wait for the last windows |
| Configuration | Default Compose stack, without `compose.scale.yml` |
| Spec | `user_play_count_1h`, dedupe TTL of 24 hours from the spec, freshness SLO of 15 minutes |
| Load | 10 events per second (1,728,001 events sent), lookups for `soak_user_0` and `soak_user_1` |
| Phases | Materializer, service query load and Flink checkpoint phases |
| Host | One laptop, Docker with 7.75 GiB of memory |

## Result

Summary of the script over all samples:

| Metric | Median | p99 | Max | Slope, last 4 h |
|---|---:|---:|---:|---:|
| Checkpoint duration | 2231 ms | 2906 ms | 3128 ms | none visible |
| Freshness | 635 s | 665 s | 666 s | none visible |
| Heap | 837 MB | 936 MB | 951 MB | +0.37 MB/h |
| Container memory | 1860 MB | 2085 MB | 2094 MB | +1.4 MB/h |
| Dedupe state | 311.73 MB | 311.84 MB | 311.85 MB | -973 B/h |

`samples` is 16,870, `samples_not_running` is 0 and `max_restarts` is 0.

Hourly samples:

| Hour | State | Checkpoint | Freshness | Heap |
|---:|---:|---:|---:|---:|
| 1 | 24 MB | 2231 ms | 659 s | 525 MB |
| 6 | 86 MB | 2190 ms | 657 s | 732 MB |
| 12 | 162 MB | 2253 ms | 659 s | 514 MB |
| 18 | 237 MB | 2265 ms | 662 s | 746 MB |
| 24 | 312 MB | 2438 ms | 654 s | 853 MB |
| 25 | 312 MB | 1632 ms | 661 s | 905 MB |
| 36 | 312 MB | 2185 ms | 660 s | 902 MB |
| 48 | 312 MB | 2210 ms | 655 s | 845 MB |

## What the Run Shows

**The dedupe TTL works in the running job.** For the first 24 hours no key expires, so the state can only grow: 12 to 13 MB per hour in a straight line. At hour 24 it reaches 312 MB and stays there for the next 24 hours. At 10 events per second the state holds about 864,000 keys, which is roughly 360 bytes per key (derived, not measured). Under a different load the plateau is event rate times TTL times bytes per key.

**The checkpoint duration does not follow the state.** It stays at 1.6 to 2.6 s in hourly samples (3.1 s at most) on both sides of the knee at hour 24, well below the checkpoint interval of 10 s. A flat state with a growing checkpoint duration would have hidden a problem; neither happened.

**The freshness SLO holds.** Freshness moves in a sawtooth between 605 and 666 s, which matches the watermark delay plus the slide. The SLO of 900 s was never reached. This is the check for the spec validation `freshness_slo > lateness.watermark_delay + window.slide` (#269) under real conditions.

**The heap and the container memory do not leak.** The overall slope of the heap after the first hour (+7.2 MB/h) comes from the start of the run; in the last four hours it is +0.37 MB/h. The container memory moves in a band of 1.5 to 2.1 GiB without a trend (-4.0 MB/h overall, +1.4 MB/h in the last four hours). Heap values are spot samples, not values after garbage collection.

## After the Load Stops

When the load ends, the job keeps emitting windows for the wait phase. A lookup at 13:40 UTC returned `status: stale` and `play_count: 1` for both users. The newest observation was from 12:54 UTC and 2805 s old, above the SLO of 900 s, and the window held only the last event. This is the expected behavior: the service reports data it no longer receives as `stale`. At the end, the state fell to 301 MB, `open_windows` to 0, and the materializer lag in `lag.csv` rose from 13,736 to 22,272 in the last samples. The cause of this lag in the drain phase has not been established.

## Limits of This Result

- One run, one host (a laptop), default configuration. `compose.scale.yml` was not tested.
- A constant load of 10 events per second and two lookup entities. Bursts, skew and a larger key space are not covered.
- Heap values are spot samples. A heap after garbage collection would settle the question of a slow leak more firmly.
- `container_mb` is only sampled in some rows of the CSV, so the memory curve is coarser than the other columns.

## Reproduce

```bash
docker compose up -d --build --force-recreate feature-service
caffeinate -dimsu python scripts/soak_full_stack.py --minutes 2880 --warmup 20 --wait 3600 \
  2>&1 | tee output/soak/console-$(date +%Y%m%dT%H%M%S).log | tail -5
```

The script writes its samples to `output/soak/fullstack-<run id>.csv` (columns `t,sent,job_state,restarts,checkpoints,checkpoint_ms,state_bytes,heap_mb,container_mb,lag,freshness_s,open_windows,sample_errors`), the checkpoints to `.ckpt.csv`, the materializer lag to `.lag.csv` and the materializer log to `.materializer.log`. Check at hour 24 after the start: the state must flatten, otherwise the TTL does not apply.
