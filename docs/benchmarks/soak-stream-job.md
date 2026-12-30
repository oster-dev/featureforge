# Soak test: streaming dedupe path (3 h and 30 h)

Date: December 5-6, 2026. Machine: MacBook, Docker VM with 7.75 GiB memory. One run per configuration.
Run B: 11:22 (Dec 5) to 17:23 (Dec 6), exit code 0. Run B used the scale configuration (`docker/compose.scale.yml`) with a 24 h dedupe TTL. Run A is the earlier 3 h run (setup details: see the report file).

## Summary

- Run B passed all checks: no restarts, no exceptions, no late events, no delivery errors.
- Window sums matched exactly although every 50th event was redelivered on purpose.
- With a 24 h TTL the keyed state grew linearly to 311.8 MB and then stayed flat. Heap, container memory and checkpoint duration were flat in the plateau.

## Results

| Metric | Run A (3 h) | Run B (30 h) |
|---|---|---|
| Result | ok | ok |
| All checks passed | True | True |
| Unique events sent | 108,001 | 1,080,001 |
| Redelivered | 2,161 | 21,601 |
| Input records | 110,163 | 1,101,603 |
| Feature records | 238,404 | 1,858,375 |
| Window sum expected | 6,480,060 | 64,800,060 |
| Window sum observed | 6,480,060 | 64,800,060 |
| Late events | 0 | 0 |
| Sample / reader errors | 0 / 0 | 0 / 0 |
| Delivery errors / exceptions | 0 / 0 | 0 / 0 |
| Samples (not running) | 1,055 (0) | 10,544 (0) |
| Max restarts | 0 | 0 |
| Lag median / p99 / max | 68 / 122 / 125 | 64 / 114 / 123 |
| Checkpoint ms median / p99 / max | 1,386 / 2,171 / 2,479 | 1,209 / 1,865 / 2,341 |
| Freshness s median / p99 / max | 633 / 663 / 665 | 632 / 661 / 662 |
| State max (MB) | 30.1 | 311.8 |
| Heap max, sawtooth peak (MB) | 915 | 2,060 |
| Container memory max (MB) | 2,624 | 4,062 |
| Slope last 4 h: state (B/h) | n/a (run shorter than 4 h) | 121 |
| Slope last 4 h: heap (MB/h) | n/a (run shorter than 4 h) | -11.1 |
| Slope last 4 h: container (MB/h) | n/a (run shorter than 4 h) | 5.5 |

Source: the two JSON reports listed under Artifacts. The runs differ in configuration, so differences in checkpoint duration between them are not directly comparable.

## Findings (run B)

1. **State per event.** Growth of 3.4-3.6 kB/s at about 10 unique events/s (1,080,001 events in 30 h) is roughly 350 bytes per unique event.
2. **TTL plateau.** Growth fell to 206 / -166 / 166 B/s at minute 1,440 (24 h). State max was 311.8 MB, predicted ~310 MB.
3. **Heap.** The lower envelope per 10-minute bucket (state in brackets): 253 MB at 120 min (38.3 MB), 502 MB at 600 min (138.5 MB), 809 MB at 1,240 min (272.1 MB), 914 MB at 1,460 min (311.8 MB). Between 139 and 312 MB state that is ~2.4 MB heap per MB state. The sawtooth peaks (max in the table) do not describe the need.
4. **Checkpoints.** Median stayed at ~1.2 s while the state grew from 0.25 to 312 MB. Most checkpoints take 1.1-1.2 s, some take about 0.2 s longer: 15 % of the samples in a normal window (minutes 1,200-1,300), 66 % in the slow periods. Four periods had a 10-minute median above 1,300 ms: Sat Dec 5 21:32 and Sun Dec 6 03:32 (10 minutes each), Sun 09:12-09:52 and Sun 14:52-15:12. The cause is unknown. Ruled out by measurement: GC (young pauses ~8 ms on average, ~0.3 s per 20 minutes, no old collections), the CPU load of the TaskManager (~1.5 % in all windows), task busy time, alignment time (0), start delay (+12 ms of ~170 ms), stalls of the sampler (sample spacing identical), and heap, container memory, lag, freshness and open windows (unchanged). The extra time arises after the barrier reaches the tasks, in the snapshot phase. Checkpoints go to a Docker volume (`flink-savepoints`) inside the Docker VM, not to a bind mount of macOS; I/O of the host through the VM disk is not excluded.
5. **Container memory.** TaskManager 3.5-3.9 GiB in `docker stats`, all containers together about 5.7 GiB of 7.75 GiB at the last check. No growth in the last 4 h.

## Limitations

- One run per configuration, one machine, fixed load of about 10 events/s.
- The heap lower envelope is the minimum of 10 s samples per 10 minute bucket, an upper bound of the live set, not a heap dump.
- The default TaskManager configuration was not run with a 24 h TTL. Any statement about it is an inference from these numbers.
- The cause of the slower checkpoint periods in finding 4 is unknown. The TaskManager logs of the run were lost when the container was recreated, and the times per checkpoint phase (sync, async, alignment per subtask) were not recorded. A future soak should poll them from the Flink REST API.
- The RocksDB state backend was not tested.

## Restore default TaskManager

```bash
docker compose up -d --force-recreate --no-deps taskmanager
```

## Artifacts

The script wrote these files to `output/`, which git ignores. They are not committed.

- `output/soak/soak-20261205T072022Z.json` (run A)
- `output/soak/soak-20261205T102215Z.json` and `.csv` (run B)
