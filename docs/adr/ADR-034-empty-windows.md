# ADR-034: Values for windows that become empty

Status: Proposed (2026-12-30). Nothing is implemented.

## Context

A sliding window in the generic Flink job emits a record only when the window holds events. When the
last event of an entity leaves the window, no record with zero is published. Serving then keeps the
last non-zero value until `online.ttl` expires (2 h for `user_play_count_1h`, 25 h for
`user_skip_rate_24h`), while event-time training computes 0, and a ratio follows the zero-denominator rule of its spec for the same time.
`published_as_of` reports the old value as `present`, so it matches serving but not the definition of
the feature.

## Options

1. Read side: the record carries `observation_time`; a reader treats a value older than the window
   size plus the watermark delay and the allowed lateness as the empty value. No job change and no new
   records, but every reader (Redis, Cassandra, feature service, `published_as_of`, Spark join) has to
   apply the same rule, and a stalled job would look like zero activity.
2. Job side: a keyed process function with an event-time timer emits one closing record with the empty
   value per key. Readers stay unchanged. It needs new state and a new operator, so savepoint
   compatibility has to be checked, and an idle topic advances no watermark, so the closing record can
   be late or missing. A late event after the closing record must still win.
3. Keep the behaviour, document it and offer the age of the value to the model.

## Proposed decision

Option 2, as its own change with a Flink integration test for expiry, late events, idle topics and
restore from a savepoint. It can not be proven without a running cluster, so it is not part of the
current fixes.

## Consequences until then

Online values and event-time training differ for entities that went quiet. Train with
`published_as_of` when the model has to see what serving returns.

## Refinement (2027-01-01)

The status stays Proposed until the operator lands.

- Scope: specs without events_seen (append_only and componentwise_monotonic). The decoder of a
  window_replace spec refuses an empty window (events_seen is at least 1), so these specs need
  their own decision.
- Closing record: the record of the first window without an event, at the observation time of the
  last record plus the slide. Counters are 0, min and max are null, and a ratio follows the
  zero-denominator rule of its spec (0.0 for user_skip_rate_24h). closing_record in
  spec/flink_plan.py builds it and the decoder validates it.
- Store: the closing record is a newer window and replaces the last record. A late event in the
  empty window writes the same observation time with a higher counter and wins by the
  componentwise order.
- Job option: --close-empty-windows, off by default, so the topology, the window set of the
  existing tests and the streaming benchmark stay as they are. While the option is off, D5
  remains in the default operation.
- Operator: a keyed process function after the window operator keeps the end of the last record
  per key and fires an event-time timer at that end plus the slide. It emits only if no newer
  record arrived. The side output of late data stays on the window operator.
- Savepoint: the Kafka source and the sink have no explicit uid today. They get none in this
  change, because a uid that is new in the later version does not match the generated id in an
  older savepoint. A restore test from a savepoint of the previous image decides.
- Tests: tests/unit/test_closing_record.py (builder, decoder, store rule) and
  test_a_window_that_becomes_empty_gets_a_closing_record (Flink, strict xfail until the operator
  lands).
