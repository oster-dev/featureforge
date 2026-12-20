# Drill: records that the parser refuses (embedding materializer)

Date: 2026-12-20. Script: [`drill_poison_record.py`](../../scripts/drill_poison_record.py). Tests of its
evaluation: [`test_drill_poison_record.py`](../../tests/unit/test_drill_poison_record.py). Tests of the
behavior: [`test_materialize_embedding.py`](../../tests/unit/test_materialize_embedding.py). Decision:
[ADR-031](../adr/ADR-031-embedding-rejected-records.md). Data of all runs:
[`data/embedding-poison-record/`](data/embedding-poison-record/).

The report measures the service since ADR-031, which counts and skips a refused record. The last section keeps
the measurement from before the ADR, when the service stopped at such a record and an operator had to set the
group behind it. The script of that measurement is the one of commit `1dbab65`; the script in the repository
measures the current behavior.

## Setup

The stack is the one of the [restart loop drill](embedding-crash-loop.md): Kafka, Redis and Prometheus, and the
Compose service `embedding-materializer`, on fresh volumes. The producer sends 3 valid records and the service runs
healthy for 30 s. The script then sends 3 valid records, `--rejected` records that the parser refuses (the
`INVALID_RECORD` of `drill_crash_loop.py`, `--spacing` seconds apart) and 3 valid records behind them.

It reads the log of the service (starts of the process, lines `Record rejected`, lines `Materialization failed`),
the group with `kafka-consumer-groups --describe`, the count `featureforge_stream_records_total` for the outcomes
`rejected_*` and the state of `StreamRecordsRejected` from the API of Prometheus after 45 s, and the rows of the
history table. The script needs Docker and runs about 3 minutes, so CI does not run it.

## Result

| Measure | `--rejected 1` | `--rejected 3 --spacing 20` |
|---|---|---|
| Valid records before / refused / valid behind | 3 / 1 / 3 | 3 / 3 / 3 |
| Offsets of the refused records, from the log | 6 | 6, 7, 8 |
| Reason in the log | `rejected_embedding_contract_violation` | the same, three times |
| Starts of the service | 1 | 1 |
| Lines `Materialization failed` | 0 | 0 |
| Group caught up after the last send | 7.0 s | 7.0 s |
| Offset and lag at the end | 10 of 10, lag 0 | 12 of 12, lag 0 |
| Count of rejected records in Prometheus | 1 | 3 |
| `StreamRecordsRejected` after 45 s | no series | `pending` |
| History rows expected / found | 9 / 9 | 9 / 9 |
| History rows missing | 0 | 0 |

## What it shows

The service keeps running. The log holds one start and no line `Materialization failed`, and the valid records
behind the refused ones reached the history without a restart (9 of 9 rows). Each refused record was logged with
its reason and offset and was counted: the count was 1 and 3 in Prometheus when the group had caught up.

The offset moved past the refused records (10 of 10, 12 of 12, lag 0), 7.0 s after the last record. That fits the
commit interval of 5 s and the poll step of 2 s of the script, but the time was not split further. No manual step
was needed, so the reset of the second part is not part of the way out any more.

The alert follows the rate of the counter. One refused record left no series of the alert after 45 s. Three
refused records 20 s apart put it in the state `pending`. The drill shows this result and not its cause: the run with
one record was not repeated with a counter that starts at 0. The alert needs 10 minutes in `pending` to fire,
and the run did not wait for that. The rule itself is tested with `promtool` in `alerts_test.yml`.

## What it does not show

- One kind of refused record: the record of `drill_crash_loop.py`. A tombstone, invalid JSON and invalid encoding
  are covered by unit tests with a fake consumer, not by this drill.
- The limit `--max-consecutive-rejected`. Its default of 100 is an assumption, and the stop and the restart after it
  are shown by unit tests only.
- The vectors in Redis. The drill compares the rows of the history table.
- The cost of a skipped update for a reader. The record is lost, and the newest-wins rule lets the next update of that
  entity replace it. This was not measured.
- A firing alert, as said above.
- One run per case, on one laptop with synthetic data.

## Before ADR-031

The service stopped at a refused record, and the restart policy started it again at the same offset, so it failed
at each start. The script read the offset from the log, stopped the service, waited until the group was empty, set
the committed offset with `kafka-consumer-groups --reset-offsets --to-offset <offset + 1>` (dry run first), sent 3
valid records behind the refused one, started the service and compared the rows of the history table. With
`--unsettled N` it sent N valid records right before the refused one.

| Measure | 0 before | 3 before, run 1 | 3 before, run 2 | 3 before, after the change of #301 |
|---|---|---|---|---|
| Offset of the refused record, from the log | 3 | 6 | 6 | 6 |
| Committed offset in the loop | 3 | 4 | 4 | 6 |
| Records written but not settled | 0 | 2 | 2 | 0 |
| Group empty after the stop | 0.9 s | 0.9 s | 1.0 s | 1.0 s |
| Reset planned / executed | not read | not read | 7 / 7 | 7 / 7 |
| Service healthy after the start | 6.2 s | 6.2 s | 6.2 s | 6.2 s |
| Committed offset at the end of the log, after the start | 16.7 s | 16.8 s | 16.7 s | 16.7 s |
| History rows expected / found | 6 / 6 | 9 / 7 | 9 / 7 | 9 / 9 |
| History rows missing | 0 | 2 | 2 | 0 |

The way out worked: with the service stopped, `--to-offset` set to the logged offset plus 1 let the service read the
records behind the refused one without lag. Before the change of #301 a skip lost the history rows of the records
between the committed offset and the refused one (2 rows, in both runs), because the failure raised without a
settle. The change settled the records before the refused one first, and the last run lost none. ADR-031 then made
the stop unnecessary for a single refused record.

In the first two runs the script did not read the plan of the reset, because `kafka-consumer-groups` prints the
header and the row on one line, and its field `stop_to_reset_seconds` counted to the end of the run. Both mistakes
were fixed before the last two runs.
