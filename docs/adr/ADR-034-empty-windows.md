# ADR-034: Values for windows that become empty

Status: Accepted (2027-01-01). Option 2 is implemented behind --close-empty-windows, off by default.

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

## Decision

Option 2, as its own change with Flink integration tests. They cover one window that empties and
two bursts with a gap and a late firing after a closing record. A late event in the empty window
itself is covered by the store rule in a unit test, not by a Flink test. Switching the option on
through a savepoint is tested (see below). Idle topics and a savepoint of a previous image are
not tested.

## Consequences while the option is off

Online values and event-time training differ for entities that went quiet. Train with
`published_as_of` when the model has to see what serving returns.

## Refinement (2027-01-01)

How option 2 is built.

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
  record arrived. A record that follows a gap of more than one slide first emits the closing
  record of its predecessor, so that a jump of the watermark does not hide the empty windows
  between two bursts. After a closing record the operator remembers the closing time until the
  allowed lateness has passed, so that a late firing of an older window does not open a second
  burst and close the key at the wrong time. The side output of late data stays on the window
  operator.
- Savepoint: the Kafka source and the sinks have no explicit uid, because a uid that is new in a
  later version does not match the generated id in an older savepoint. See "Enabling the option
  on a running job".
- Tests: tests/unit/test_closing_record.py (builder, decoder, store rule),
  the closing-record tests in tests/integration/test_generic_job_partitions.py (Flink, one
  window that empties, two bursts with a gap and a late firing after a closing record) and
  tests/integration/test_generic_job_recovery.py (Flink, the option switched on from a
  savepoint).

## Enabling the option on a running job

`--close-empty-windows` adds an operator between the window and the feature sink. Flink derives the ids of operators without a `uid` from their place in the job graph, so the ids of the Kafka sinks change when the option is switched on. A restore from a savepoint of a job without the option then fails with "Cannot map checkpoint/savepoint state for operator ... to the new program".

The dedupe, window and closing operators have a `uid`. To switch the option on, start the job from the savepoint with `--allowNonRestoredState`. In the restore test Flink skipped the state of three operators without a `uid`. Both sinks use `AT_LEAST_ONCE` and write their open records at the savepoint, so we expect that nothing is lost. The test does not show what that state holds. The test does show that the dedupe and the window state survive: a redelivered event does not count again, and the window of an event before the savepoint is corrected after it.

A `uid` on the sinks should remove the need for the flag in later switches, which is not tested. Every existing savepoint would then need the flag once, so this decision is not taken here. Switching the option off again from a savepoint of a job with it is not tested.

A key that fires no window after the restore is unknown to the new operator and gets no closing record. The test pins this: a key whose windows all fired before the savepoint gets none, and a key that fires windows afterwards is closed at the first empty window.
