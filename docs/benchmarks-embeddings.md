# Embedding endpoint benchmarks

Measured on 2026-12-20. This report measures `POST /v1/embeddings/lookup`
([ADR-028](adr/ADR-028-embedding-endpoint.md)) at fixed request rates with
[`scripts/benchmark_embedding_serving.py`](../scripts/benchmark_embedding_serving.py). The load generator
is the one of the [feature serving benchmark](benchmarks.md), so the method and the columns are the same.
The numbers describe one laptop with one Redis container, not a network and not production.
The section [Cassandra](#cassandra) repeats the measurement against the Cassandra reader of
[ADR-033](adr/ADR-033-embedding-cassandra-reader.md).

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

## Cassandra

Measured on 2026-12-29 with commit `5aed42f` and `dirty: false`. The same script and the same load run
against the Cassandra reader of [ADR-033](adr/ADR-033-embedding-cassandra-reader.md) with `--backend cassandra`.
The Redis numbers above are from 2026-12-20 and from other commits, so the comparison is between two sessions
on the same laptop and not within one session. Server CPU cores is the CPU of the service process, as above.
The CPU of the Cassandra container is not part of it.

| Item | Value |
|---|---|
| Cassandra | 5.0.9, one node in a container on the same machine, keyspace `ff_loadtest_embeddings`, the only container of the compose project that ran |
| Data | 100,000 users as above, seeded before each dimension, then a flush and a wait until no compaction is pending |
| Runs | dimension 8: two series of 3 runs (6 runs per rate, the second series a rerun on the same data); dimensions 128 and 768: one series of 3 runs |
| Warning | Cassandra warns that `vm.max_map_count` is 262144 and below the recommended 1048575. It was not changed. |

Each cell shows the range of all runs of the rate, including runs with failed entries.

### Dimension 8 on Cassandra

| Target req/s | Achieved req/s | Client p50 ms | Client p99 ms | Histogram p99 ms | Failed entries | Server CPU cores |
|---|---|---|---|---|---|---|
| 100 | 100 | 8.48–9.63 | 13.5–39.5 | 9.98–18.6 | 0–20 | 0.17–0.19 |
| 250 | 250 | 6.45–8.63 | 11.9–53.0 | 9.87–18.9 | 0–155 | 0.34 |
| 500 | 500 | 3.69–5.28 | 6.62–8.68 | 5.16–9.08 | 0 | 0.44–0.50 |
| 1,000 | 1,000 | 2.44–2.95 | 6.39–10.1 | 4.96–7.27 | 0–155 | 0.61–0.64 |
| 1,500 | 1,500 | 2.51–3.02 | 6.89–9.30 | 4.94–6.61 | 0 | 0.74–0.80 |
| 2,000 | 1,999–2,000 | 5.31–6.88 | 21.2–37.1 | 17.8–22.3 | 0–110 | 0.99–1.03 |
| 3,000 | 2,393–2,413 | 3,587–3,948 | 7,252–7,542 | 24.9–25.0 | 0 | 0.98–0.99 |

### Dimension 128 on Cassandra

| Target req/s | Achieved req/s | Client p50 ms | Client p99 ms | Histogram p99 ms | Failed entries | Server CPU cores |
|---|---|---|---|---|---|---|
| 100 | 100 | 11.0–13.0 | 16.6–18.4 | 20.3–23.5 | 0 | 0.25 |
| 250 | 250 | 6.59–7.51 | 11.3–14.2 | 9.88–10.0 | 0 | 0.36–0.37 |
| 500 | 500 | 4.92–5.34 | 13.1–13.6 | 9.60–9.93 | 0 | 0.52 |
| 750 | 750 | 3.71–4.44 | 15.4–17.2 | 12.4–18.5 | 0–480 | 0.65–0.67 |
| 1,000 | 1,000 | 4.43–5.80 | 17.8–21.9 | 14.6–19.9 | 0 | 0.80–0.83 |
| 1,500 | 1,255–1,265 | 2,825–2,960 | 5,525–5,814 | 49.1 | 0 | 0.97 |

### Dimension 768 on Cassandra

| Target req/s | Achieved req/s | Client p50 ms | Client p99 ms | Histogram p99 ms | Failed entries | Server CPU cores |
|---|---|---|---|---|---|---|
| 50 | 50 | 21.4–22.4 | 32.9–34.4 | 25.0–26.6 | 0 | 0.25 |
| 100 | 100 | 15.1–16.4 | 26.2–27.4 | 24.6–24.7 | 0 | 0.34 |
| 150 | 150 | 14.0–14.9 | 25.4–26.4 | 24.3–24.4 | 0 | 0.44 |
| 200 | 200 | 11.9–12.7 | 23.9 | 23.7–23.8 | 0 | 0.54 |
| 300 | 300 | 10.9–11.4 | 22.6–31.8 | 22.5–23.7 | 0–40 | 0.73–0.74 |
| 500 | 417–497 | 2,240–3,280 | 4,356–6,142 | 99.5–99.9 | 10,635–23,430 | 0.93–0.95 |

### Limit of one process on Cassandra

| Dimension | Response bytes | Highest rate with a p99 up to 25 ms | Redis | Saturation, achieved req/s | CPU per request ms | Redis |
|---|---|---|---|---|---|---|
| 8 | 2,009 | 1,500 req/s | 4,000 req/s | 2,393–2,413 | 0.49–0.53 | 0.19–0.20 |
| 128 | 14,529 | 1,000 req/s | 1,000 req/s | 1,255–1,265 | 0.80–0.83 | 0.58–0.59 |
| 768 | 82,219 | 200 req/s | 300 req/s | 417–497 | 2.70 | 2.08 |

A rate counts only if the p99 of every run is up to 25 ms. Dimension 8 at 2,000 req/s has 21.2–37.1 ms and
dimension 768 at 300 req/s has 22.6–31.8 ms. The saturation of dimension 768 is a range and not a limit, see
below. Latency is higher at low rates than at medium rates, as on Redis: dimension 8 has a client p50 of
8.48–9.63 ms at 100 req/s and 2.44–2.95 ms at 1,000 req/s.

### Timeouts below saturation

In 8 of 66 runs below saturation some entries failed, all with the error type `OperationTimedOut`, which is
a query that did not end within the budget of 50 ms. These are 216 requests of about 1.27 million (0.017
percent). A failed query fails all five entries of its request, so the failed entries are always a multiple of
five. The worst run is dimension 128 at 750 req/s with 96 of 22,500 requests (0.43 percent).

The failures do not cluster. They appear at 100, 250, 300, 750, 1,000 and 2,000 req/s, in the first series of
dimension 8 and in the rerun on warm data (4 of 18 runs, then 2 of 18).
**The cause is open.** Short stalls of the Docker Desktop VM on the benchmark laptop are one hypothesis. A stall
detector (a loop that sleeps 10 ms and reports every pause above 45 ms) ran in the Cassandra container and in a
second container without Cassandra. In about two hours the first container reported seven pauses of up to
201 ms. Three of them hit both containers in the same second, also while no benchmark ran. A detector on the
Mac (threshold 40 ms) stayed silent.

In a controlled series (dimension 8, 100, 250, 1,000 and 2,000 req/s, five runs each) the only failing run,
1,000 req/s run 2, had a pause of 67 ms about six seconds after its start. No other pause fell into a run. In a
second series of 20 runs at 1,000 req/s no run failed and no pause was reported. The longest GC pause was 21 ms
and 4 ms in the two series, and `reconnects` is 0 in all 78 runs of the four reports below.

What speaks against stalls of the VM as the explanation of the 8 runs:

- The measured time of the 66 runs adds up to 33 minutes. At seven pauses in two hours about two pauses would
  fall into it, if the rate was the same then.
- Four of the seven pauses were seen in the Cassandra container only, which does not point to the VM.
- In three of the failing runs (first series of dimension 8: 100 req/s run 2, 250 req/s runs 1 and 2) the event
  loop of the service, which runs on the Mac and not in the VM, woke more than 50 ms late once or twice, and the
  longest service time was 173 to 213 ms. A run without failures (250 req/s run 3) had such late wake-ups too,
  and the other five failing runs had none. So a stall on the host or in the process is not ruled out.
- Only one failing run was timed against a pause, and the controlled series failed in 1 of 20 runs.
- The [Redis reports](#reports) have no failed entry in 48 runs below saturation with the same budget of 50 ms.
  They were taken on another day at other commits, so this is no controlled comparison.

The detector script, its pause log, the reports of the controlled series and the GC figures are not committed,
so the figures from them cannot be checked from the repository. To find the cause, a run has to record the time
of every failed request and watch the host, the VM and the service process together, with Redis as a control,
best on a Linux host.

### Overload on Cassandra

- Dimension 8 at 3,000 req/s and dimension 128 at 1,500 req/s: no failed entries. The client p50 is 3,587–3,948 ms
  and 2,825–2,960 ms, the service completes 2,393–2,413 and 1,255–1,265 req/s.
- Dimension 768 at 500 req/s: 10,635–23,430 of 75,000 entries failed (14.2–31.2 percent), 0 HTTP errors. All
  three runs have `OperationTimedOut`. In run 2, 13,795 of the 23,430 entries have `NoHostAvailable`. This run
  has the highest achieved rate of the three (497 req/s), so failing requests are counted as completed.

On Redis the same overload fails 3.7–6.0 percent of the entries (dimension 768 at 500 req/s).

### Threshold of the latency alert on Cassandra

| Case | Histogram p99 ms |
|---|---|
| Not saturated and all entries ok, every run of the three dimensions | at most 26.6 (dimension 768, 50 req/s) |
| Not saturated with failed entries, the 8 runs of the timeouts above | 7.3–23.7 |
| Saturated, no failed entries: dimension 8 at 3,000 req/s | 24.9–25.0 |
| Saturated, no failed entries: dimension 128 at 1,500 req/s | 49.1 |
| Failed entries: dimension 768 at 500 req/s | 99.5–99.9 |

The rule compares the p99 with 0.05 s. It does not see the single timeouts, because a few requests do not move
a p99. It does not see a saturated process of dimension 8 and sees one of dimension 128 only by 0.9 ms. It
fires for dimension 768 at 500 req/s.

### Reports

| Report | Commit | Dirty |
|---|---|---|
| [`embedding-serving-cassandra-dim8-series1-5aed42f.json`](benchmarks/embedding-serving-cassandra-dim8-series1-5aed42f.json) | `5aed42f` | False |
| [`embedding-serving-cassandra-dim8-series2-5aed42f.json`](benchmarks/embedding-serving-cassandra-dim8-series2-5aed42f.json) | `5aed42f` | False |
| [`embedding-serving-cassandra-dim128-5aed42f.json`](benchmarks/embedding-serving-cassandra-dim128-5aed42f.json) | `5aed42f` | False |
| [`embedding-serving-cassandra-dim768-5aed42f.json`](benchmarks/embedding-serving-cassandra-dim768-5aed42f.json) | `5aed42f` | False |

## Similarity search

The exact search of [ADR-032](adr/ADR-032-embedding-similarity-search.md) over the vectors of one
embedding version, measured in the process without the service around it.
`scripts/benchmark_embedding_search.py` runs one size per process, so that the peak memory belongs
to that size. Cosine, k = 10, random vectors of unit length, 200 queries one after the other after
20 for warm-up, from a clean tree, one laptop (a MacBook Pro with an Apple M4 Pro, 14 CPUs,
macOS 26.6.2), NumPy 2.5.3. Milliseconds per query:

| Numbers per vector | Vectors | p50 | p99 | Maximum | Index (MB) | Peak memory (MB) |
|---:|---:|---:|---:|---:|---:|---:|
| 8 | 10,000 | 0.101 | 0.126 | 0.134 | 0.34 | 38 |
| 8 | 100,000 | 0.824 | 1.165 | 3.271 | 3.4 | 60 |
| 8 | 1,000,000 | 6.642 | 8.882 | 9.123 | 34 | 259 |
| 8 | 4,000,000 | 26.770 | 35.035 | 38.531 | 137 | 953 |
| 8 | 8,000,000 | 53.332 | 69.102 | 69.334 | 275 | 1,868 |
| 128 | 10,000 | 0.101 | 0.127 | 0.145 | 4.9 | 53 |
| 128 | 100,000 | 0.887 | 1.130 | 1.168 | 49.2 | 212 |
| 128 | 1,000,000 | 8.302 | 10.317 | 10.473 | 492 | 1,800 |
| 128 | 2,000,000 | 16.430 | 21.007 | 27.234 | 984 | 3,578 |
| 128 | 4,000,000 | 32.315 | 41.886 | 44.745 | 1,968 | 6,313 |
| 128 | 6,000,000 | 48.123 | 61.706 | 77.848 | 2,953 | 7,915 |

- The time grows linearly with the number of vectors: at p50 about 6.7 ms per million vectors with
  8 numbers and about 8.1 ms with 128 numbers. Sixteen times more numbers per vector cost 21 to 25
  percent more time. The passes over the scores probably cost more than reading the matrix, which
  these runs do not isolate.
- Against the 50 ms of the lookup budget, the p99 stays under it up to 4,000,000 vectors (35.0 ms
  with 8 numbers, 41.9 ms with 128) and exceeds it at 6,000,000 vectors with 128 numbers (61.7 ms)
  and at 8,000,000 with 8 numbers (69.1 ms).
- The index holds `4 x numbers + 4` bytes per vector: the matrix and the norm. The rows lie in the
  order of the entity values, so the position of a row is its rank and no rank table is needed.
  The entity values themselves are not counted, about 70 bytes each as Python strings.
- From 1,000,000 vectors on, the peak memory is 2.7 to 3.7 times the index with 128 numbers: the
  generated matrix, a temporary of the same size for the norms and the copy that the index holds.
  With 8 numbers the entity values, which the size of the index does not count, add to the peak:
  1,868 MB at 8,000,000 vectors for an index of 275 MB. The first layout of the index held a
  dictionary from entity value to position as well and peaked at 2,255 MB for 305 MB.

### Equal scores

The first version of the search took every vector at the score of the k-th place into a Python list
and sorted it. With identical vectors, so that all vectors tie for first place, one query took
1.5 ms at 10,000 vectors, 14.9 ms at 100,000 and 134.7 ms at 1,000,000 (128 numbers, one query
each, from a one-off script). That is about 16 times the time for random vectors, and the cost grew
with the number of tied vectors, about 135 nanoseconds for each. A group of that size can occur when
many entities share one default vector.

The index now keeps its rows in the ascending order of their entity values, so the position of a
row is its rank. A search takes the vectors above the score of the k-th place, picks the missing
ones among the vectors at that score by position and sorts only k hits. The answer is the same
as before, and a test compares it with a reference on many equal scores. With identical vectors
and 128 numbers, 200 queries each:

| Vectors | p50 (ms) | p99 (ms) | Maximum (ms) | Build (s) |
|---:|---:|---:|---:|---:|
| 10,000 | 0.084 | 0.129 | 0.412 | 0.00 |
| 100,000 | 0.678 | 0.763 | 0.770 | 0.02 |
| 1,000,000 | 6.062 | 6.601 | 6.784 | 0.19 |
| 4,000,000 | 24.720 | 29.877 | 31.600 | 1.17 |

The identical case is no slower than random vectors. The first layout, with a separate rank table,
measured 0.088, 0.759, 6.617 and 25.764 ms at p50 for these four sizes. Sorting the entity values
costs time when the index is built. With 8 numbers per vector and the sort included, the build
takes:

| Entity values | 1,000,000 vectors | 4,000,000 vectors |
|---|---:|---:|
| ascending | 0.12 s | 0.54 s |
| shuffled | 0.58 s | 2.69 s |
| random 32-character ids | 0.46 s | 2.34 s |

The grid above builds with ascending values, the best case. `SCAN` returns the keys in no order.

### Concurrent searches

Does a running search slow the lookup? `scripts/benchmark_embedding_search_concurrency.py` starts
the service with `--embeddings-index` over 1,000,000 users with different vectors of 8 numbers (one
uvicorn process, Redis database 6; the service was ready after 10.1 s and held 399 MB), sends
lookups of 5 users at a fixed rate with the load generator of the serving benchmark and runs a
number of search clients at the same time. A search client sends its next search when the last one
is answered (cosine, k = 10). Each scenario ran 3 times for 30 s, interleaved, after a warm-up of
10 s, on the laptop of the tables above with the client and the service on the same machine. The
tables show the median of the 3 runs.

Lookups at 1,000 requests per second, latency from the due time of each request:

| Search clients | Searches per second | Lookup p50 (ms) | Lookup p99 (ms, range) | p99.9 (ms) | Maximum (ms) | Event loop lag p99 (ms) | Cores of the service |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 | - | 1.60 | 5.29 (4.78 to 6.14) | 14.65 | 19.95 | 1.09 | 0.45 |
| 1 | 139 | 1.11 | 3.36 (3.35 to 6.76) | 12.10 | 16.15 | 0.50 | 1.29 |
| 4 | 443 | 1.33 | 4.53 (4.17 to 6.60) | 12.17 | 16.51 | 0.50 | 4.46 |
| 16 | 898 | 5.00 | 13.47 (12.59 to 14.12) | 20.73 | 33.38 | 4.39 | 10.44 |

The searches in the same runs and with the lookups nearly idle (10 per second), milliseconds:

| Search clients | Lookups per second | Searches per second | Search p50 | Search p99 | In the service p50 | In the service p99 |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 10 | 140 | 7.34 | 9.97 | 7.04 | 9.68 |
| 1 | 1,000 | 139 | 7.36 | 10.10 | 7.03 | 9.70 |
| 4 | 1,000 | 443 | 9.08 | 13.54 | 8.67 | 13.01 |
| 16 | 10 | 1,042 | 14.86 | 28.13 | 12.54 | 24.81 |
| 16 | 1,000 | 898 | 17.52 | 28.71 | 13.56 | 23.63 |

- Up to 4 searches at the same time do not change the p99 of the lookup measurably: its ranges
  overlap with the run without searches. 16 searches use 10.4 of the 14 cores, and the lookup p50
  rises from 1.60 to 5.00 ms and the p99 from 5.29 to 13.47 ms. That is under the 25 ms of the
  serving target and the 50 ms budget. No request failed in any run.
- The event loop does not block: its lag stays at 4.4 ms at p99 or less, and the share of lag over
  50 ms is zero in all 18 runs. The search runs in the thread pool, and the lookup slows only when
  the searches use most of the cores.
- One search uses about one core and takes about 7 ms with 1,000,000 vectors of 8 numbers. Four
  clients do 443 searches per second, and 16 clients 1,042 when the lookups are idle, the limit of
  the cores. Under 16 clients a search takes 17.5 ms at p50 instead of 7.4 ms.
- Lookups with one search client were faster at p50 than without (1.11 against 1.60 ms). The cause
  was not examined, so differences of about 1 ms at p50 are not read.
- In one run (1 search client, third run) 45 of 150,000 entries, from 9 requests, came back as
  `backend_error` with `TimeoutError`, and the maximum was 52.2 ms against a budget of 50 ms. The
  17 other runs, all six with 16 searches among them, had none. STATUS.md names rare timeout bursts
  of the serving as an open cause. This run does not show whether the search had a part.

Limits of the concurrent runs:

- 1,000,000 vectors with 8 numbers and one service process. 128 numbers, a larger index and more
  than one process are not measured, and the lookups return 8 numbers, which makes them cheaper
  than with 128.
- 3 runs per scenario. The window of the search figures is the last 30 s of each call and is
  approximate. The search clients are threads of the benchmark process, whose CPU is not counted.
- The service sets no limit on concurrent searches, and none was needed up to 16.

### Load from Redis

The load of the index, run with `--redis-url` (Redis 7.4 in Docker, database 5, the vectors seeded
as JSON, the keys removed afterwards). These runs predate the sort of the entity values, which
adds the build times above to the load:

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
- The sizes up to 8,000,000 were measured in process. Through the service the search ran with 1,000,000
  and, in the [overload drill](drills/embedding-search-overload.md), 4,000,000 vectors of 8 numbers.
- The tables before "Concurrent searches" take one query at a time. The concurrent runs use
  1,000,000 vectors with 8 numbers and one service process.
- Cosine and k = 10 only. Random vectors do not change the cost of an exact search. Equal scores
  are measured in the extreme case that every vector ties, not for groups of mixed size.
- The load from Redis was run up to 1,000,000 vectors with 8 numbers and 100,000 with 128.

Reproduce:

    python scripts/benchmark_embedding_search.py --dim 128 --vectors 1000000 --output r.jsonl
    python scripts/benchmark_embedding_search.py --dim 128 --vectors 1000000 --identical
    python scripts/benchmark_embedding_search.py --dim 128 --vectors 100000 --redis-url redis://127.0.0.1:6379/5
    python scripts/benchmark_embedding_search_concurrency.py --output concurrency.json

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

- Not measured: more than one process, a network between client and service,
  other numbers of entries per request, and clients that open more connections than the generator.

## Reproduce

```bash
caffeinate -dims python scripts/benchmark_embedding_serving.py --dim 128
caffeinate -dims python scripts/benchmark_embedding_serving.py --dim 768 --rates 50,100,200,300,500,750,1000
caffeinate -dims python scripts/benchmark_embedding_serving.py --dim 8 --rates 4000,6000
docker compose --profile cassandra up -d --wait cassandra
caffeinate -dims python scripts/benchmark_embedding_serving.py --backend cassandra --dim 8 --rates 100,250,500,1000,1500,2000,3000
caffeinate -dims python scripts/benchmark_embedding_serving.py --backend cassandra --dim 128 --rates 100,250,500,750,1000,1500
caffeinate -dims python scripts/benchmark_embedding_serving.py --backend cassandra --dim 768 --rates 50,100,150,200,300,500
```
