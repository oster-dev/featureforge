# Recovery drills

<div align="center">
<img src="../images/recovery-drills.svg" alt="Eleven recovery drills with their main number: JobManager loss 45.7 s, TaskManager loss under load 25.6 to 31.8 s, Kafka broker restart and outage with 0 duplicates, Redis stopped under load 7.3 to 8.3 s, Cassandra stopped under load 16 to 18 s after the fix, store stopped under the materializer 0.2 s to exit code 1, spec upgrade with a longest gap of 0.45 s at the service restart, embedding materializer in a restart loop 135 to 140 s from the fault to the alert, refused record counted and skipped without a restart, 0 history rows lost, a lone one fires no alert. Embedding endpoint under load: with Redis stopped the alert fires 146 to 151 s after the stop, and a process at its limit with 8 numbers fires only the latency alert, and only with many requests in flight." width="820">
</div>

Every report names the setup, the result, what it shows and what it does not show. All runs are local, on one laptop, with synthetic data. A result is a measurement of that run, not a guarantee.

Raw data is committed only for the drills under [`data/`](data/): the Redis and Cassandra outages and the
embedding drills. For the JobManager loss, the TaskManager loss, the Kafka broker restart, the spec upgrade and
the materializer store outage the report is the only record in the repository.

| Report | What is stopped | Where it is measured |
|---|---|---|
| [jobmanager-loss.md](jobmanager-loss.md) | The Flink JobManager | Generic job, resubmitted from a retained checkpoint |
| [taskmanager-loss-under-load.md](taskmanager-loss-under-load.md) | The Flink TaskManager | Generic job under constant Kafka load, restored from a checkpoint |
| [kafka-broker-restart.md](kafka-broker-restart.md) | The Kafka broker | Job and materializer, outage of 130 seconds |
| [redis-outage-under-load.md](redis-outage-under-load.md) | Redis | Feature service under constant load |
| [cassandra-outage-under-load.md](cassandra-outage-under-load.md) | Cassandra | Feature service under load, before and after the reconnect fix |
| [materializer-store-outage.md](materializer-store-outage.md) | Redis or Cassandra | Materializer and the alert `StreamCommandStopped` |
| [spec-upgrade.md](spec-upgrade.md) | Nothing; a second spec version runs beside the first | Feature service restart under constant load, old version leaves through its TTL, and a rollback to version 1 |
| [embedding-crash-loop.md](embedding-crash-loop.md) | Nothing; one record that the parser refuses makes the embedding materializer fail at each start | Compose service in a restart loop and the alert `StreamCommandStopped` |
| [embedding-poison-record.md](embedding-poison-record.md) | Records that the parser refuses: one is counted and skipped without a restart, three in a row put the alert in `pending` | Embedding materializer, the count and the alert in Prometheus, and the rows of the history table |
| [embedding-endpoint.md](embedding-endpoint.md) | Redis, and nothing: a rate above the limit of one process | Embedding endpoint under constant load and the alerts `EmbeddingServiceBackendErrors`, `EmbeddingServiceLatencyHigh` and `FeatureServiceEventLoopLate` |
| [embedding-search-overload.md](embedding-search-overload.md) | Nothing; 16 search clients overload the similarity search | Similarity search over 4,000,000 vectors and the alert `EmbeddingSearchLatencyHigh`: pending after 30 s, firing after 330 s, inactive 317 s after the load |
