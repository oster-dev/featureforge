# Drill: the materializer when the online store is stopped

Date: 2026-12-03. Test: [`test_materializer_store_outage.py`](../../tests/integration/test_materializer_store_outage.py),
once for Redis and once for Cassandra.

## Setup

The materializer runs as a process on the host with `--commit-every 100`, reads one Kafka partition and writes to
the online store that the spec names. After 650 records the test stops the store with `docker compose stop`
(`redis` or `cassandra` with its profile), produces 400 more records and waits for the process. Then it starts the
store and runs a second, bounded materializer with the same consumer group.

## Result

| Measure | Redis | Cassandra |
|---|---|---|
| The materializer ended after the stop | 0.2 s | 0.2 s |
| Exit code, error | 1, `ConnectionError` | 1, `NoHostAvailable` |
| The store answered again after | 6.1 s | 11.1 s |
| Second run: records written, replayed unchanged | 400, 50 | 400, 50 |
| Keys missing in the store | 0 | 0 |

The 50 replayed records are the ones between the last commit (offset 600) and the stop (650). They were written
before, and the store reports them as unchanged.

## What it shows

The materializer does not hide a lost store. It ends with a non-zero exit code at its first failed write, it does not
retry and it commits no offset beyond the last successful write. A second run resumes at the committed offset,
writes every missing record and finds nothing missing. The replay is harmless because the writes are idempotent.

## Alert `StreamCommandStopped`

With `FEATUREFORGE_DRILL_ALERT=1` the test runs the materializer on the scrape port 9101 and polls Prometheus. With
Redis stopped, the alert was `pending` 16.3 s after the stop and `firing` 150.8 s after the stop (one run). That
fits the scrape interval of 5 s, the evaluation interval of 15 s and `for: 2m`. The rule depends on the process and
not on the backend, so Cassandra was not measured. The alert stays active for one day after the last successful
scrape, because the expression requires `max_over_time(up[1d]) == 1`, and the test leaves it firing.

The first attempt did not fire at all. The running Prometheus container had a stale `alerts.yml` with four of the five
streaming rules and no `StreamCommandStopped`. After `docker compose restart prometheus` the rule loaded and fired.

## What it does not show

- A supervisor. Nothing starts the materializer again. It stays down until someone does, and the alert is the only
  signal.
- A store that fails in the middle of a longer write, a partial failure of a Cassandra cluster with several nodes or
  an outage of several minutes. The stop lasts a few seconds, because the test starts the store right after the process ended.
- The alert for Cassandra, and more than one measurement of the alert.
