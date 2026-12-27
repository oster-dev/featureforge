# Embedding endpoint benchmarks

Measured on 2026-12-20. This report measures `POST /v1/embeddings/lookup`
([ADR-028](adr/ADR-028-embedding-endpoint.md)) at fixed request rates with
[`scripts/benchmark_embedding_serving.py`](../scripts/benchmark_embedding_serving.py). The load generator
is the one of the [feature serving benchmark](benchmarks.md), so the method and the columns are the same.
The numbers describe one laptop with one Redis container, not a network and not production.

## Setup

| Item | Value |
|---|---|
| Machine | Apple M4 Pro, 14 logical CPUs, 24 GiB |
| Platform | macOS-26.6.2-arm64-arm-64bit-Mach-O, Python 3.13.9 |
| Packages | fastapi 0.141.1, uvicorn 0.53.0, starlette 1.6.0, redis 5.3.1 |
| Redis | 7.4.12 in a container on the same machine, append-only file on |
| Data | 100,000 users, one float32 unit vector per user, the same vector for every user |
| Requests | the vector of 5 users per request, users Zipf-like with an exponent of about 1, one embedding |
| Load | open, 4 client processes, 10 s warm-up, 3 runs of 30 s per rate |
| Service | one uvicorn process, access log off, budget 50 ms |

The dimension of the spec is rewritten for each run (8, 128 and 768 numbers). The first request of each run
is a probe that checks that every entry is `ok` and has a vector of the dimension.

## Reading the columns

- Client p50 and p99 run from the due time of a request until its response is complete. The generator holds
  at most as many requests in flight as it has connections (the rate per worker divided by 10, at most 32
  per worker). At saturation the rest waits in the generator, and the client latency counts that wait.
- Histogram p99 is the p99 of `featureforge_embedding_lookup_duration_seconds`, read before and after each
  run and computed the way Prometheus does. It measures the time inside the lookup, without HTTP handling.
- Failed entries are entries with a status other than `ok`.

Each cell shows the range of the three runs.

## Results

### Dimension 8

| Target req/s | Achieved req/s | Client p50 ms | Client p99 ms | Histogram p99 ms | Failed entries | Server CPU cores |
|---|---|---|---|---|---|---|
| 100 | 100 | 3.35–3.91 | 8.38–8.97 | 4.99–5.91 | 0 | 0.07–0.08 |
| 250 | 250 | 2.99–3.57 | 5.85–6.43 | 4.65–4.88 | 0 | 0.14–0.16 |
| 500 | 500 | 2.81–3.19 | 7.01–9.58 | 4.79–4.96 | 0 | 0.26–0.28 |
| 1,000 | 1,000 | 1.56–1.87 | 4.98–9.85 | 3.87–6.96 | 0 | 0.43–0.48 |
| 2,000 | 2,000 | 0.80–1.10 | 3.71–7.10 | 2.49–5.49 | 0 | 0.41–0.54 |
| 3,000 | 2,999 | 0.72–0.97 | 2.50–7.73 | 2.30–6.11 | 0 | 0.59–0.64 |
| 4,000 | 3,998 | 0.98–1.04 | 4.25–4.89 | 3.08–3.49 | 0 | 0.76–0.79 |
| 6,000 | 5,711–5,771 | 653.1–800.1 | 1,224–1,541 | 48.1–48.2 | 0 | 0.91–0.92 |

### Dimension 128

| Target req/s | Achieved req/s | Client p50 ms | Client p99 ms | Histogram p99 ms | Failed entries | Server CPU cores |
|---|---|---|---|---|---|---|
| 100 | 100 | 5.45–7.72 | 13.3–16.0 | 9.8–15.2 | 0 | 0.14–0.15 |
| 250 | 250 | 4.83–5.04 | 9.1–13.0 | 9.4–10.6 | 0 | 0.30–0.33 |
| 500 | 500 | 3.22–4.08 | 11.1–13.0 | 7.8–11.5 | 0 | 0.41–0.43 |
| 1,000 | 1,000 | 1.77–1.96 | 12.5–12.7 | 9.47–9.65 | 0 | 0.58–0.59 |
| 2,000 | 1,999–2,000 | 7.35–9.37 | 24.3–26.0 | 23.2–23.7 | 0 | 0.89–0.91 |
| 3,000 | 2,031–2,048 | 6,911–7,203 | 13,841–14,170 | 110.5–115.8 | 0 | 0.95 |

### Dimension 768

| Target req/s | Achieved req/s | Client p50 ms | Client p99 ms | Histogram p99 ms | Failed entries | Server CPU cores |
|---|---|---|---|---|---|---|
| 50 | 50 | 15.4–16.9 | 27.0–29.8 | 24.7–34.4 | 0 | 0.23 |
| 100 | 100 | 8.9–10.1 | 21.9–23.4 | 22.7–24.4 | 0 | 0.30 |
| 200 | 200 | 7.52–8.57 | 20.2–20.8 | 22.4–23.2 | 0 | 0.47 |
| 300 | 300 | 7.50–7.69 | 19.2–19.5 | 22.4–22.5 | 0 | 0.62 |
| 500 | 464–476 | 720–1,208 | 1,543–2,410 | 243.6–244.1 | 2,760–4,470 | 0.94–0.95 |
| 750 | 472–473 | 8,646–8,841 | 17,426–17,483 | 250.0 | 4,715–5,095 | 0.95 |
| 1,000 | 468–471 | 16,751–17,005 | 33,384–33,805 | 250.0 | 5,770–7,050 | 0.95 |

## Limit of one process

| Dimension | Response bytes | Highest rate with a p99 up to 25 ms | Saturation, achieved req/s | CPU per request ms |
|---|---|---|---|---|
| 8 | 2,009 | 4,000 req/s | 5,711–5,771 | 0.19–0.20 |
| 128 | 14,529 | 1,000 req/s | 2,031–2,048 | 0.58–0.59 |
| 768 | 82,219 | 300 req/s | 464–476 | 2.08 |

The limit falls with the size of the response. CPU per request is the CPU of the service divided by the
requests per second at the highest rate with a p99 up to 25 ms, with five entries per request. A rate counts
as saturated when the service completes less than 99 percent of it.

## Overload

Past the limit the service keeps answering with status 200 and fails single entries:

- Dimension 768 at 500 req/s: 2,760–4,470 of 75,000 entries failed (3.7–6.0 percent), error type `TimeoutError`, 0 HTTP errors.
- Dimension 768 at 750 req/s: 4,715–5,095 of 112,500 entries failed (4.2–4.5 percent), error type `TimeoutError`, 0 HTTP errors.
- Dimension 768 at 1,000 req/s: 5,770–7,050 of 150,000 entries failed (3.8–4.7 percent), error type `TimeoutError`, 0 HTTP errors.

A caller sees the failed entries only in the status of each entry, not in the HTTP status.

## The histogram

The buckets are 0.5, 1, 2.5, 5, 10, 25, 50, 100 and 250 ms. A p99 above 250 ms is reported as 250 ms.
Inside a bucket Prometheus interpolates linearly, so a p99 between 10 and 25 ms is an estimate. In
11 of 48 runs without saturation the histogram p99 is above the client p99 of the same
run, which a measurement of the same requests inside the lookup cannot be. A threshold therefore sits on a
bucket edge. At saturation the histogram also counts the wait for the event loop: the mean lookup of
dimension 128 at 3,000 req/s is 54 ms.

## Threshold of the latency alert

The rule reads the p99 of the histogram over five minutes and compares it with 0.05 s. 50 ms is the default
budget (`--budget-ms`), the socket timeout of the Redis read, and 0.05 is a bucket edge.

| Case | Histogram p99 ms |
|---|---|
| Not saturated and all entries ok, every run of the three dimensions up to their limit | at most 34.4 (dimension 768, 50 req/s) |
| Saturated, no failed entries: dimension 8 at 6,000 req/s | 48.1–48.2 |
| Saturated, no failed entries: dimension 128 at 3,000 req/s | 110.5–115.8 |
| Failed entries: dimension 768 at 500 req/s | 243.6–244.1 |
| Failed entries: dimension 768 at 750 req/s | 250.0 |
| Failed entries: dimension 768 at 1,000 req/s | 250.0 |

The rule does not see a saturated process whose lookups still end within the budget. Dimension 8 at 6,000
req/s has a histogram p99 of 48.1–48.2 ms and no failed entries. The [drill](drills/embedding-endpoint.md) measured it: `FeatureServiceEventLoopLate` did not become pending either. With up to 600 requests in flight the lookups took longer than the budget and `EmbeddingServiceLatencyHigh` fired.

## Similarity search

The exact search of [ADR-032](adr/ADR-032-embedding-similarity-search.md) over the vectors of one
embedding version, measured in the process without the service around it.
`scripts/benchmark_embedding_search.py` runs one size per process, so that the peak memory belongs
to that size. Cosine, k = 10, random vectors of unit length, 200 queries one after the other after
20 for warm-up, from a clean tree, one laptop (a MacBook Pro with an Apple M4 Pro, 14 CPUs, macOS 26.6.2), NumPy 2.5.3.
Milliseconds per query:

| Numbers per vector | Vectors | p50 | p99 | Maximum | Index (MB) | Peak memory (MB) |
|---:|---:|---:|---:|---:|---:|---:|
| 8 | 10,000 | 0.100 | 0.132 | 0.134 | 0.34 | 38 |
| 8 | 100,000 | 0.818 | 1.838 | 2.804 | 3.4 | 62 |
| 8 | 1,000,000 | 6.722 | 8.883 | 9.072 | 34 | 276 |
| 8 | 4,000,000 | 27.019 | 36.644 | 38.128 | 137 | 992 |
| 8 | 8,000,000 | 53.664 | 69.632 | 70.749 | 275 | 1,949 |
| 128 | 10,000 | 0.099 | 0.124 | 0.127 | 4.9 | 53 |
| 128 | 100,000 | 0.880 | 1.163 | 1.187 | 49 | 215 |
| 128 | 1,000,000 | 8.359 | 10.719 | 11.485 | 492 | 1,803 |
| 128 | 2,000,000 | 16.243 | 20.343 | 20.917 | 984 | 3,571 |
| 128 | 4,000,000 | 33.498 | 44.741 | 79.615 | 1,968 | 6,619 |
| 128 | 6,000,000 | 47.393 | 61.243 | 69.842 | 2,953 | 9,009 |

- The time grows linearly with the number of vectors: at p50 about 6.7 ms per million vectors with
  8 numbers and about 8.2 ms with 128 numbers. Sixteen times more numbers per vector cost about
  24 percent more time. The passes over the scores probably cost more than reading the matrix,
  which these runs do not isolate.
- Against the 50 ms of the lookup budget, the p99 stays under it up to 4,000,000 vectors and
  exceeds it at 6,000,000 vectors with 128 numbers and at 8,000,000 with 8 numbers. The maximum of
  79.6 ms at 4,000,000 vectors with 128 numbers is one query of 200.
- From 1,000,000 vectors on, the peak memory is 3.0 to 3.7 times the index with 128 numbers: the generated matrix, a
  temporary of the same size for the norms and the copy that the index holds. With 8 numbers the
  entity values and their dictionary dominate: 1,949 MB at 8,000,000 vectors for an index of
  275 MB.

The load of the index from Redis, run with `--redis-url` (Redis 7.4 in Docker, database 5, the
vectors seeded as JSON, the keys removed afterwards):

| Numbers per vector | Vectors | Redis memory (MB) | Seed (s) | Load (s) | Per vector (microseconds) | Skipped | p50 (ms) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 128 | 10,000 | 30.3 | 0.56 | 0.52 | 52 | 0 | 0.107 |
| 128 | 100,000 | 303.1 | 6.88 | 5.06 | 51 | 0 | 0.880 |
| 8 | 1,000,000 | 465.7 | 9.70 | 9.10 | 9 | 0 | 6.910 |

- Redis holds a vector with 128 numbers as about 3.0 KB of JSON, six times the 512 bytes of
  float32, and a vector with 8 numbers as 466 bytes. The load takes about 20,000 vectors per
  second with 128 numbers and 110,000 with 8.
- Extrapolated and not measured: 5,000,000 vectors with 128 numbers would take about 15 GB in
  Redis and about 4 minutes to load. Redis and the start reach their limits before the search.
- In every run the index held as many vectors as were seeded, and the nearest vector of the first
  one was itself. The peak memory of these runs includes the seeding in the same process.

Limits of this section:

- One run per size and 200 queries, so the p99 rests on the two slowest.
- One query at a time. Concurrent searches, their effect on the lookup endpoint and on the event
  loop, and the service with the flag are not measured.
- Cosine and k = 10 only. Random vectors do not change the cost of an exact search.
- The load from Redis was run up to 1,000,000 vectors with 8 numbers and 100,000 with 128.

Reproduce:

    python scripts/benchmark_embedding_search.py --dim 128 --vectors 1000000 --output r.jsonl
    python scripts/benchmark_embedding_search.py --dim 128 --vectors 100000 --redis-url redis://127.0.0.1:6379/5

## Limits

- One laptop, one Redis container. Client and service share the CPUs, and the client used at most
  0.45 cores.
- Every user holds the same vector. The values are not varied, and the cost of encoding a float can depend on
  its digits.
- Latency is higher at low rates than at medium rates. Dimension 8 has a client p50 of 3.35–3.91 ms at 100 req/s and 0.72–0.97 ms at 3,000 req/s. Dimension 768 has a client p99 of 27.0–29.8 ms at 50 req/s, with
  0.23 cores used by the service. The cause is open.
- The reports of dimension 8 and 128 were written before the script was committed, so they carry the commit
  of the code of the service and `dirty: true`. The later two carry `dirty: true` because their own output
  files were not tracked yet when the report was written.

| Report | Commit | Dirty |
|---|---|---|
| [`embedding-serving-dim8-bed59a5.json`](benchmarks/embedding-serving-dim8-bed59a5.json) | `bed59a5` | True |
| [`embedding-serving-dim8-high-692b966.json`](benchmarks/embedding-serving-dim8-high-692b966.json) | `692b966` | True |
| [`embedding-serving-dim128-bed59a5.json`](benchmarks/embedding-serving-dim128-bed59a5.json) | `bed59a5` | True |
| [`embedding-serving-dim768-692b966.json`](benchmarks/embedding-serving-dim768-692b966.json) | `692b966` | True |

- Not measured: a Cassandra reader (not built), more than one process, a network between client and service,
  other numbers of entries per request, and clients that open more connections than the generator.

## Reproduce

```bash
caffeinate -dims python scripts/benchmark_embedding_serving.py --dim 128
caffeinate -dims python scripts/benchmark_embedding_serving.py --dim 768 --rates 50,100,200,300,500,750,1000
caffeinate -dims python scripts/benchmark_embedding_serving.py --dim 8 --rates 4000,6000
```
