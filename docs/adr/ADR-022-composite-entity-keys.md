# ADR-022: Composite entity keys on the streaming path

Status: Accepted (2026-12-10)

## Context

A spec can name several entity keys (`entity` is a string or a list). The reference implementation
and the Spark backfill accept them. The generic Flink job, the record contract and the Redis store
reject them: `build_flink_plan` and `record_fields` allow exactly one key. ADR-008, ADR-009 and
ADR-013 left composite keys open, and ADR-017 named them a separate step. The pattern that needs
them is user x content, for example `user_content_affinity_7d`.

## Decisions

1. **Scope.** The generic Flink job, the record contract, the Redis store and the Redis serving
   reader accept composite keys. The Cassandra store and reader, and the `published_as_of`
   training mode (ADR-014), keep one key and keep rejecting composite specs.
2. **Order.** The keys have the order of `entity` in the spec.
3. **Entity value.** For one key the entity value is the raw value, so existing Redis keys do not
   change (ADR-009). For several keys it is the key values as text, each percent-encoded with
   no safe characters, joined with `:`. The encoding is reversible, because `:` inside a value is
   encoded. Every part follows the rule of a single key: non-empty and without whitespace.
4. **Record.** Every key field is a field of the record. The entity value is derived from them.
   The check of the stored entity value against the requested one stays. The Flink key stays a string, the encoded entity
   value, and the job decodes it to write the key fields.
5. **Redis key.** The format stays `<prefix>:<entity value>`. A spec has one or several keys, and
   name and version are part of the prefix, so the two forms cannot collide.
6. **Serving.** The feature service builds the entity value of a request from every key field
   of the spec and answers with the entity as a mapping of all key fields. The Redis reader
   receives the entity value, so its logic is unchanged; the Flink plan and the spec store
   accept a composite spec only with the opt-in `composite_keys=True`. One module holds the encoding and its
   inverse, and the Flink plan, the record decoder and the service use it.
7. **Order is part of the version.** Changing the order or the set of keys changes the Redis keys,
   so it needs a new spec version.
8. **Tests.** The tests that assert the rejection become acceptance tests for the Redis path. The
   Cassandra tests stay. An end-to-end test compares the Flink output of a composite spec with
   the Spark backfill.

## Consequences

- Positive: user x content features run end to end on the generic job.
- Negative: `published_as_of` cannot join features with composite keys, and Cassandra cannot serve
  them.
- Negative: a reordered key list is a new version and leaves the old keys in Redis until they expire.
