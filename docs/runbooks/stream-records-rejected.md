# Runbook: a streaming command rejects records

Alert: `StreamRecordsRejected` (warning).

## Symptom

The event writer, the feature materializer or the embedding materializer counted rejected payloads for ten minutes.

## What it means

A payload is rejected as `rejected_invalid_json`, `rejected_invalid_encoding`,
`rejected_event_contract_violation` or `rejected_tombstone`. Rejected payloads are counted and not
stored, because they are not facts, and the offset moves past them. A sustained rejection points to a
producer that breaks the event contract.

The embedding materializer counts the same way (ADR-031). A record that breaks the contract of its
parser is `rejected_embedding_contract_violation`, and it stops only when more than
`--max-consecutive-rejected` records in a row (default 100) are rejected. The label `component` of
`featureforge_stream_records_total` tells the commands apart.

The feature materializer (`materialize_spec` and its wrappers) behaves like the embedding materializer. A
record that does not match the spec is `rejected_feature_contract_violation`. It is counted, logged, skipped
and committed, and more than `--max-consecutive-rejected` rejected records in a row (default 100) stop the
command. The contract is `RecordDecoder` in `src/featureforge/streaming/contracts/feature_record.py`.

## First checks

Which reason dominates?

```bash
curl -s http://127.0.0.1:9102/metrics | grep rejected
```

The payloads stay in the topic until its retention ends. Read a few to see what the producer sends.

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic <topic> --from-beginning --max-messages 20
```

The contract is `InteractionEventV1` in `src/featureforge/streaming/contracts/events.py`, and the
routing with the reason codes is in `contracts/routing.py`.

## What to do

1. Find the producer and fix what it sends.
2. Decide whether the rejected events matter. They can be read from the topic only until its
   retention ends.

## What not to do

Do not loosen the contract to make the alert disappear. Do not write rejected payloads into the event
table by hand.

## See also

[feature-service-stale-entries.md](feature-service-stale-entries.md)
