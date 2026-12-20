# ADR-030: The embedding materializer

Status: Accepted

## Context

ADR-025 gave embeddings a guarded Redis store and ADR-029 a history table. Nothing connects them
to Kafka. The spec-driven materializer of ADR-009 and ADR-011 does this for features, but it is
bound to `FeatureSpec`, `FeatureRecord` and the `OnlineStore` protocol.

## Decision

- **Module.** `featureforge.streaming.materialize_embedding` reads the topic of an embedding spec,
  parses each record with the parser of ADR-024, writes the Redis store and commits the offset.
  It is a second module and not a generalised loop. It reuses `commit_offset` and the metrics of
  the feature materializer and copies the Kafka loop, so the tests of the feature path stay as
  they are.
- **Order.** The Redis write comes first, then the evidence append, then the offset commit
  (ADR-010, ADR-011). A failed append commits no offset.
- **Evidence.** With `--history-root` every record whose write outcome is not `stale` becomes
  evidence with the wall-clock time of the write as `published_at`. The append is idempotent
  (ADR-029), so a redelivery adds no row. Without the option no evidence is recorded.
- **Topic.** The default is `source` of the spec. The topic must have one partition.
- **Store.** Redis only. A spec that names Cassandra is refused with a clear error.
- **Failures.** An invalid record, a store conflict or a history conflict stops the run. Nothing
  beyond the last settled write is committed. (Changed 2026-12-20.) A record that the parser
  refuses, a tombstone included, changes nothing, so the run settles its pending evidence and
  its offset first and then raises. The committed offset then stands on the refused record and
  no history row of an earlier record is lost. A failure of the store or of the history still
  raises without a settle. (Changed by ADR-031: a record that the parser refuses is counted
  and skipped, and the run stops only after more than `--max-consecutive-rejected` of them in a
  row.)
- **Settling.** (Added 2026-12-19.) The pending evidence is appended and the offset is committed
  after `--commit-every` records, after `--commit-interval-seconds` (default 5) also when no
  record arrives, and when the command receives `SIGTERM` or `SIGINT`. The first version
  settled only after `--commit-every` records and at the end of a bounded run, so a service with
  little traffic kept its history and offset open without limit and lost both on `SIGTERM`.
  A failure of the store or of the history still raises without a settle.

## Consequences

- The Kafka loop exists twice, about 100 lines. A shared loop is a later refactor with the tests
  of both paths as a safety net.
- The order is shown with a fake consumer, a fake store and a fake history, and the idempotence
  with the real history table on a local catalog. An integration test (`test_materialize_embedding_kafka_to_history.py`) runs the command
  against Kafka, Redis and the history table and checks the end state, not the order of the
  three steps.
- A producer command writes deterministic records into the topic
  (`featureforge.streaming.produce_embedding`, added 2026-12-19) and no Compose service runs it.
  The materializer runs as the Compose service
  `embedding-materializer` (profile `materializer`, added 2026-12-19). It is one instance
  only, because the history append is not atomic (ADR-029).
- At its start the unbounded service waits for the first record of an empty topic, and it retries
  the committed offset for up to 60 s while the group coordinator is not ready. A bounded run
  still refuses an empty topic, and a missing topic still stops the command.
- A history conflict stops the run after Redis took the write. The next start repeats the same
  conflict until an operator resolves it, as with an identity conflict of features.
- A crash between the Redis write and the settle can leave a version out of the history. The
  replay finds an older record `stale` against a newer one that Redis already holds and appends
  no evidence for it, so `published_as_of` does not know a version that the service answered
  with. A stop by `SIGTERM` settles first and does not cause this.
- Not built: a Cassandra target, an alert rule for the latency of the endpoint, a producer that reads a model
  and similarity search.
