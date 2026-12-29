# Drill: the similarity search under an overload, and the alert that reports it

Date: 2026-12-28. Script: [`drill_embedding_search.py`](../../scripts/drill_embedding_search.py). Tests of its
evaluation: [`test_drill_embedding_search.py`](../../tests/unit/test_drill_embedding_search.py). Alert:
`EmbeddingSearchLatencyHigh` in [`alerts.yml`](../../docker/prometheus/alerts.yml) and the runbook
[embedding-search-slow.md](../runbooks/embedding-search-slow.md). Limits of the search:
[benchmarks-embeddings.md](../benchmarks-embeddings.md). Data of the run:
[`data/embedding-search-overload/`](data/embedding-search-overload/).

The drill asks one question: does the alert of the search stay silent in normal use, go pending and firing
under an overload, and resolve afterwards? The alert had passed its `promtool` unit tests and had not fired
against a live service before this run.

## Setup

The service is the one that the benchmarks start on the host (one uvicorn process, port 18080, budget 50 ms)
with `--embeddings-index`, over 4,000,000 users with different vectors of 8 numbers in Redis database 6. The
seed took 37 s and the service was ready after 41.3 s with 1,411 MB resident. A search asks for the 10 nearest
vectors by cosine. Prometheus scrapes the service as the job `feature-service-benchmark` every 5 s and
evaluates the rules every 15 s. The script asks Prometheus every 5 s for the state of the alert, which fires
when the p99 of the search duration over 5 minutes is above 50 ms for 5 minutes.

The load has three phases. The baseline runs 90 s with one search client. The load runs 720 s with 16
clients, and the first client keeps running. The recovery runs with one client until the alert has been
inactive for 30 s. A search client sends its next search when the last one is answered. No lookups ran. The
machine is an Apple M4 Pro laptop with 14 CPUs and 24 GiB, and the clients, the service, Prometheus and Redis share it. Redis 7.4.12 runs with the append-only file on, and the run used commit `7228100` with a clean tree.

## Result

| Measure | Baseline (1 client) | Load (16 clients) | Recovery (1 client) |
|---|---|---|---|
| Searches per second | 39 | 275 | 38 |
| Client p50 (ms) | 26.5 | 56.8 | 26.7 to 27.7 |
| Client p99 (ms) | 35.7 | 100.7 to 102.8 | 36.1 to 37.5 |
| p99 from the histogram (ms) | 49.5 | 99.4 | 49.6 |
| Cores of the service | 1.13 | 12.6 | 1.13 |
| State of the alert | inactive | pending, then firing | firing, then inactive |

| Time of the alert | Seconds |
|---|---|
| Inactive during the baseline | yes |
| Pending, after the start of the load | 30.1 |
| Firing, after the start of the load | 330.5 |
| Inactive, after the end of the load | 316.6 |

The five checks of the script hold: the alert is inactive before the load, the p99 from the histogram is above
50 ms in a minute of the load, and the alert is pending and firing during the load and inactive after it.

| Minute | Phase | Searches per s | Client p50 (ms) | Client p99 (ms) | p99 histogram (ms) | Cores | Alert |
|---:|---|---:|---:|---:|---:|---:|---|
| 1 | baseline | 39.3 | 26.5 | 35.7 | 49.5 | 1.13 | inactive |
| 2 | mixed | 137.3 | 53.8 | 101.0 | 99.2 | 5.91 | inactive |
| 3 | load | 274.2 | 56.9 | 102.8 | 99.4 | 12.56 | pending |
| 7 | load | 275.5 | 56.8 | 101.0 | 99.3 | 12.63 | pending |
| 8 | load | 274.6 | 56.8 | 102.4 | 99.5 | 12.60 | firing |
| 13 | load | 274.8 | 56.8 | 101.8 | 99.4 | 12.60 | firing |
| 14 | mixed | 175.4 | 54.6 | 103.1 | 99.5 | 7.83 | firing |
| 15 | recovery | 37.5 | 27.7 | 37.5 | 49.6 | 1.13 | firing |
| 18 | recovery | 38.9 | 26.7 | 36.1 | 49.6 | 1.13 | firing |
| 19 | recovery | 38.8 | 26.7 | 36.4 | 49.6 | 1.13 | inactive |

## What it shows

- The alert stays silent in normal use, goes pending 30 s after the overload starts and fires 300 s later,
  which is its `for: 5m`. It resolves 317 s after the load ends.
- The search is back to its normal latency in the first minute after the load (client p99 37.5 ms), and the
  alert still fires for five more minutes. The rate over 5 minutes keeps the slow searches in the window until
  they leave it. The runbook names this time.
- The p99 from the histogram is an interpolation inside a bucket (25 to 50 ms and 50 to 100 ms), so it shows
  49.5 ms in the baseline where the client measures 35.7 ms. This does not change the decision of the alert:
  50 ms is a bucket edge, so the alert fires exactly when more than 1 percent of the searches take longer
  than 50 ms. The client p99 is the true figure.
- 16 clients on 4,000,000 vectors reach 275 searches per second and use 12.6 of the 14 cores. The client p50
  doubles from 26.5 to 56.8 ms. One search used about 29 ms of CPU alone (1.13 cores at 39 searches per
  second) and about 46 ms under 16 clients (12.6 cores at 275 per second). The cause was not examined.
- The service held 1,411 MB after the start with 4,000,000 vectors of 8 numbers. The index itself is 160 MB
  (`4 × dimension + 8` bytes per vector in the layout of this run), and 399 MB were resident with 1,000,000 vectors. Where the rest
  goes was not examined in this run. A later measurement found it in the entity values, which the size of
  the index does not count (about 280 MB), and in a dictionary from entity value to position that the
  index held. The change that removed the dictionary lowered the service by 301 MB to 1,110 MB after its
  start (77 MB without the index). About half of that is probably memory that the load frees and that stays
  resident on this laptop. It was not measured on Linux.

## What it does not show

- One run, no repeat, on one laptop that also runs the clients, Prometheus and Redis. The search clients are
  threads of the script process and their CPU is not counted.
- No lookups ran, so the drill does not show the effect on the lookup. That is in
  [benchmarks-embeddings.md](../benchmarks-embeddings.md#concurrent-searches).
- Only 8 numbers per vector and 4,000,000 vectors. Larger vectors and larger indexes are not run.
- The state of the alert comes from Prometheus. The delivery to the Alertmanager is covered by the
  [alert channel drill](../alert-delivery.md) and was not repeated here.
- The threshold of 50 ms is a starting value and not an SLO.
