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
  beyond the last settled write is committed.

## Consequences

- The Kafka loop exists twice, about 100 lines. A shared loop is a later refactor with the tests
  of both paths as a safety net.
- The order is shown with a fake consumer, a fake store and a fake history, and the idempotence
  with the real history table on a local catalog. An integration test (`test_materialize_embedding_kafka_to_history.py`) runs the command
  against Kafka, Redis and the history table and checks the end state, not the order of the
  three steps.
- The Compose stack has no producer for the topic and no service for this command.
- A history conflict stops the run after Redis took the write. The next start repeats the same
  conflict until an operator resolves it, as with an identity conflict of features.
- Not built: a producer, a Cassandra target, a Compose service, an alert
  rule for embeddings and similarity search.
