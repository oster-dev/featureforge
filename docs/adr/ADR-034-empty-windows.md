# ADR-034: Values for windows that become empty

Status: Proposed (2026-12-30). Nothing is implemented.

## Context

A sliding window in the generic Flink job emits a record only when the window holds events. When the
last event of an entity leaves the window, no record with zero is published. Serving then keeps the
last non-zero value until `online.ttl` expires (2 h for `user_play_count_1h`, 25 h for
`user_skip_rate_24h`), while event-time training computes 0 (or null for a ratio) for the same time.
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
