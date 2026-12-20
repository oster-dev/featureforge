# Drill: skipping a record that the parser refuses (embedding materializer)

Date: 2026-12-20. Script: [`drill_poison_record.py`](../../scripts/drill_poison_record.py). Tests of its
evaluation: [`test_drill_poison_record.py`](../../tests/unit/test_drill_poison_record.py). Tests of the change
that the drill led to: [`test_materialize_embedding.py`](../../tests/unit/test_materialize_embedding.py). Data of
the four runs: [`data/embedding-poison-record/`](data/embedding-poison-record/).

## Setup

The stack is the one of the [restart loop drill](embedding-crash-loop.md): Kafka, Redis, Prometheus and the
Compose service `embedding-materializer`, on fresh volumes. The producer sends 3 valid records and the service
runs healthy for 30 s. With `--unsettled N` the script then sends N valid records and one record that the parser
refuses (`{"not": "an embedding record"}`) right after each other, so that the N records are written to Redis
before the failure and may not be settled. The service stops at the refused record and the restart policy starts
it again in a loop for 60 s.

The script reads the failure from the log (`Materialization failed at partition=0 offset=N`) and the committed
offset of the group with `kafka-consumer-groups --describe`. It stops the service, waits until the group is
empty, plans the reset with `--reset-offsets --to-offset N+1 --dry-run` and executes it. Then it sends 3 valid
records behind the refused one, starts the service and measures the time until it is healthy and until the
committed offset stands at the end of the log. At the end it compares the rows of the history table with the
number of valid records that were sent. The script needs Docker and runs about 3 minutes, so CI does not run it.

## Result

| Measure | Before, 0 before | Before, 3 before, run 1 | Before, 3 before, run 2 | After the change, 3 before |
|---|---|---|---|---|
| Valid records right before the refused one | 0 | 3 | 3 | 3 |
| Offset of the refused record, from the log | 3 | 6 | 6 | 6 |
| Committed offset in the loop | 3 | 4 | 4 | 6 |
| Records written but not settled | 0 | 2 | 2 | 0 |
| Group empty after the stop | 0.9 s | 0.9 s | 1.0 s | 1.0 s |
| Reset planned / executed | not read | not read | 7 / 7 | 7 / 7 |
| Service healthy after the start | 6.2 s | 6.2 s | 6.2 s | 6.2 s |
| Committed offset at the end of the log, after the start | 16.7 s | 16.8 s | 16.7 s | 16.7 s |
| Offset and lag at the end | 7 of 7, lag 0 | 10 of 10, lag 0 | 10 of 10, lag 0 | 10 of 10, lag 0 |
| History rows expected / found | 6 / 6 | 9 / 7 | 9 / 7 | 9 / 9 |
| History rows missing | 0 | 2 | 2 | 0 |

The times after the start count from `docker compose up`. About 10 s of the 16.7 s lie between the healthy service
and the commit. The commit interval of the service is 5 s and the script polls every 2 s.

In the first two runs the script did not read the plan of the reset, because `kafka-consumer-groups` prints the
header and the row on one line. The reset worked, as the end offset shows. The field `stop_to_reset_seconds` of the
first two files counts to the end of the run and not to the reset. Both mistakes are fixed in the script, and the
last two runs show the plan and the real time (2.9 s).

## What it shows

The way out works. With the service stopped, `--to-offset` set to the logged offset plus 1 let the service read the
3 later records without lag. A group that is not a member stays empty, so the wait for an empty group took 1 s: in the
restart loop the process is a member only for a fraction of a second.

Before the change the committed offset could stand before the refused record (4 against 6). The 2 records in
between were written to Redis, but their evidence was not yet in the history, and the failure raised without a settle.
A skip to offset 7 left them out for good, so 2 rows were missing, in both runs with 3 records before the refused one.

After the change the service settles its pending evidence and its offset when the parser refuses a record, and then
raises. The committed offset stood on the refused record (6) and no row was missing. A failure of the store or the
history still raises without a settle, and the tests of the change cover both.

## What it does not show

- One kind of refused record: a JSON object with wrong fields. Invalid JSON, a wrong dimension and a tombstone are
  covered by unit tests with a fake consumer, not by this drill.
- The vectors in Redis. The 2 unsettled records were written before the failure, and the drill compares only the rows of
  the history.
- What the skipped update costs a reader. The record is lost, and the newest-wins rule lets the next update of that
  entity replace it. This was not measured.
- A history conflict and a store failure. They still raise without a settle, and no skip is shown for them.
- The alert during this drill. The restart loop drill covers it.
- One run after the change, two before it, on one laptop with synthetic data, 3 records before and 3 after.
