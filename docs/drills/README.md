# Recovery drills

Every report names the setup, the result, what it shows and what it does not show. All runs are local, on one laptop, with synthetic data. A result is a measurement of that run, not a guarantee.

| Report | What is stopped | Where it is measured |
|---|---|---|
| [jobmanager-loss.md](jobmanager-loss.md) | The Flink JobManager | Generic job, resubmitted from a retained checkpoint |
| [taskmanager-loss-under-load.md](taskmanager-loss-under-load.md) | The Flink TaskManager | Generic job under constant Kafka load, restored from a checkpoint |
| [kafka-broker-restart.md](kafka-broker-restart.md) | The Kafka broker | Job and materializer, outage of 130 seconds |
| [redis-outage-under-load.md](redis-outage-under-load.md) | Redis | Feature service under constant load |
| [cassandra-outage-under-load.md](cassandra-outage-under-load.md) | Cassandra | Feature service under load, before and after the reconnect fix |
| [materializer-store-outage.md](materializer-store-outage.md) | Redis or Cassandra | Materializer and the alert `StreamCommandStopped` |
