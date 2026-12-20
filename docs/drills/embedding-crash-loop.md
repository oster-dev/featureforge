# Drill: the embedding materializer in a restart loop

Date: 2026-12-20. Script: [`drill_crash_loop.py`](../../scripts/drill_crash_loop.py). Tests of its
evaluation: [`test_drill_crash_loop.py`](../../tests/unit/test_drill_crash_loop.py). Data of the three runs:
[`data/embedding-crash-loop/`](data/embedding-crash-loop/).

## Setup

The script starts Kafka, Redis, Prometheus and the Compose service `embedding-materializer`
(`restart: unless-stopped`) in a Compose project of its own, on fresh volumes. Prometheus scrapes every
5 s and evaluates its rules every 15 s. The producer of ADR-030 sends 6 valid records, the script waits
until Prometheus scrapes the service and lets it run healthy for 30 s more.

Then the script writes one record into the topic that the parser refuses (`{"not": "an embedding record"}`)
with `kafka-console-producer`. The service stops at that record and the restart policy starts it again at
the same offset. The script observes the service for 600 s, records the start and die events of the
container from Docker, and reads the series `up` and the state of the alert `StreamCommandStopped` from
Prometheus. The control run stops the service with `docker compose stop` instead and observes for 300 s.
The script needs Docker and runs about 13 minutes, so CI does not run it.

## Result

| Measure | Control (stop) | Run 1 | Run 2 |
|---|---|---|---|
| Fault | `docker compose stop` | one refused record | one refused record |
| Observation after the fault | 300 s | 600 s | 600 s |
| Container starts after the fault | 0 | not counted | 18 |
| `RestartCount` at the end | 0 | 19 | 19 |
| Exit code | 0 | 1 | 1 |
| State at the end | exited | restarting | restarting |
| Life of one run | none | not counted | 0.58 s to 0.63 s |
| Pause before a restart | none | not counted | 0.2 s, 0.4 s, 0.8 s, 1.6 s, 3.2 s, 6.4 s, 12.8 s, 25.6 s, 51.2 s, then 60.0 s (8 times) |
| `up` samples with value 1 after the fault | 1 of 61 | 1 of 121 | 1 of 121 |
| Longest time with `up` at 0 | 300 s | 600 s | 600 s |
| `StreamCommandStopped` pending, after the fault | 20.0 s | 20.0 s | 15.0 s |
| `StreamCommandStopped` firing, after the fault | 140.0 s | 140.0 s | 135.0 s |

The log shows the same exception at each start, `ValueError: record fields do not match spec
user_embedding`, raised in `materialize_embedding.py` when the parser reads the record.

In run 1 the script read the events of Docker after the run with `docker events --since`. It found 3
starts, but `RestartCount` was 19. The daemon seems to keep only a limited history of events, so the
early ones were gone. The cause was not examined. Run 2 records the events while the run is going. In run 1
only `up` and the alert are valid, and its `starts`, `uptimes` and `delays` in the JSON are incomplete.

## What it shows

Docker started the container again at each exit although it lived about 0.6 s. The policy was in effect,
because the service had run healthy for about a minute before the fault, and the documentation says that a
restart policy takes effect after a container has been up for 10 s. The pause before a restart doubled
from 0.2 s up to 51.2 s and stayed at about 60 s after that. In 600 s the service started 19 times.

Prometheus saw the service as down for the whole observation in both runs. The alert went to pending
after 15 s to 20 s and fired 135 s to 140 s after the fault, as after a plain stop. `StreamCommandStopped`
therefore also reports a service that fails at each start, as long as the process dies before a scrape
reaches it. In both runs no scrape reached one of the live windows of about 0.6 s. Why was not examined.

## What it does not show

- A process that lives longer than the scrape interval before it dies. Each scrape in a live window sets
  `up` to 1 and restarts the 2 minutes of the rule, so the alert may stay silent. The service waits up to 60 s
  for the group coordinator at its start (ADR-030). That case was not run.
- Two runs and about 36 live windows are not an estimate of the chance that a scrape hits one. Another run
  can differ.
- A way out. The drill ends with the record still in the topic. How an operator skips or removes it, and
  what the committed offset is during the loop, was not measured or written down.
- Other causes of a loop: a conflict of the history table (ADR-029), a store that is down, or a process
  that is killed.
- `StreamLagNotFalling` and `StreamCommandNotPolling` during the loop. Their series are absent while the
  process is down, and this was not examined.
- The version of Docker and a second machine. All runs are local, on one laptop, with synthetic data.
