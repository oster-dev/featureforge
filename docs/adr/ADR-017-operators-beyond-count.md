# ADR-017 Operators beyond count in the engines and the stores

- Status: Accepted
- Date: 2026-11-26
- Scope: Flink job, Spark backfill, spec model and the online store policies
- Refines: ADR-008 (update policy rules), ADR-009

## Context

The spec model and the reference support `count`, `sum`, `avg`, `min`, `max`, `last_k` and
`approx_distinct` (ADR-008). The generic Flink job and the Spark backfill support `count` only, and
the model rejects the monotone update policies for every other operator, because ADR-008 says that
only counts are monotone under added events.

Event identity conflicts fail the job, so events are only ever added to a window and never taken
away. This ADR decides how each further operator behaves under late events, which state it needs
and which store policy it uses.

## Decision

1. **Aggregators.** The Flink plan holds a list of aggregations with an operator and a field, not a
   list of counters. Each operator defines its zero value, its add step and its merge step. An
   operator that is not delivered yet keeps failing with `UnsupportedSpecError` in Flink and with
   `NotImplementedError` in Spark. It is never computed approximately.
2. **Monotone policies.** Added events can only grow `count`, `sum` over a non-negative field and
   `max`, and can only lower `min`. These may use `componentwise_monotonic`, with one direction per
   component. The model checks that a summed field cannot be negative in the event contract.
3. **avg.** `avg` is expressed as a derived value over a `sum` and a `count`, like the skip rate.
   It is never stored as a component.
4. **window_replace for last_k and approx_distinct.** Their value is not monotone. A record carries
   an events-seen count. A newer window replaces an older one. In the same window a higher count
   replaces, an equal count must be identical, and a lower count is stale. This replaces the
   "identical or conflict" rule of ADR-008 for this policy, which would reject a legitimate late
   correction.
5. **approx_distinct.** The reference stays exact. The engines use a sketch, and the accepted error
   bound is chosen in the pull request that adds the operator.
6. **Order of delivery.** `sum` and `avg`, then `min` and `max`, then `last_k`, then
   `approx_distinct`. Each step brings a hand-calculated golden fixture, parity with the reference
   at every window boundary in Flink and in Spark, and a store contract test on Redis and on
   Cassandra.

## Alternatives considered

- All non-count operators on `window_replace`: simpler, but it still needs the events-seen count
  and it throws away the ordering that `sum`, `min` and `max` can keep.
- No late corrections for non-count operators: hides data, rejected.

## Consequences

- Practitioners get `sum` and `avg` features from a YAML spec alone.
- The model rule of ADR-008 loosens, and the count-vector decision function becomes typed with a
  direction per component.
- `last_k` and `approx_distinct` need the new `window_replace` store policy first.
- Composite keys are a separate step and are not decided here.

## Answers to the first questions

- The summed field is guaranteed non-negative. `play_seconds` is a strict integer with `ge=0` in
  the event contract, so `sum` over it is a non-negative integer and monotone under added events.
- A derived expression may return a missing value for an empty window. The spec model accepts
  `play_seconds_sum / play_count if play_count > 0 else None`, and the reference returns `None` for
  an empty window and `90.0` for the fixture (`tests/unit/test_spec_sum_avg_golden.py`).
- The feature record parser and both stores accept a missing derived value only where the
  spec expression gives none for the components of the record. The record carries `null`,
  the history stores `null`, and a serving entry stays `ok` with a `null` value. A missing
  value is never replaced by zero or by a fallback default (ADR-003).
- A missing extreme is the state before the first matching event. In the decision it is behind
  every value in both directions, so a first event is a correction and a vector with a missing
  extreme against a stored value is stale. A minimum is more advanced when it is smaller.

## Open questions

- Float components (min and max over a non-integer field, a sum over a float field). The loader
  rejects them under `componentwise_monotonic` until a decision exists.

## Delivery

- `sum` and `avg` (as a derived value over a `sum` and a `count`): the Flink job, the Spark
  backfill, the spec model with `componentwise_monotonic`, the record parser, the Redis and the
  Cassandra store, the history table and the serving entry. A summed field must be a non-negative
  integer in the event contract, the loader rejects any other field under this policy.
- `min` and `max`: the Spark backfill, the Flink job and the online path with a direction per
  component, a missing extreme as `null`, the history table and the version ranking of
  published-as-of. A minimum or maximum field must be an integer in the event contract.
- `last_k`: the Spark backfill and the Flink job. The value is an integer array, oldest
  first, ordered by (event_time, event_id), empty for an empty window, and the spec model
  bounds `k` at 100. The Flink job keeps a buffer of the last k entries in a pickled
  state, and a `window_replace` spec gets the field `events_seen` in every record: the
  events of the window after deduplication, counted whatever the filters say.
- `window_replace`, the contract: the spec model reserves `events_seen`, and the loader
  requires an integer field for a `last_k` under this policy. The record parser reads the
  list and `events_seen` (a count cannot exceed it, a list cannot be longer than it or than
  `k`, and a sum may be negative), and `decide_window_replace_update` orders two records of
  a window by `events_seen`.
- `window_replace`, the stores: Redis and Cassandra decide with `decide_record_update`, and
  the shared contract tests run on both backends.
- `window_replace`, the history: a `last_k` is a `list<long>` column and `events_seen` a
  long column, the update identity contains the list and the events seen (and no other
  identity changes), and `published_as_of` ranks by `published_at`, the window, the
  events seen and then the numeric components, in Python and in the Spark join.
- `window_replace`, the serving: a serving entry holds the list of a `last_k`, and the HTTP
  answer carries it as a JSON array under the name of the aggregation. The events seen are
  a version and are not served. A `default_value` fallback cannot name a `last_k`, because
  a default is a number.
- `approx_distinct`, the function: `featureforge.spec.kmv` holds the sketch (the hash, `add`,
  `merge` and the integer estimate) and checks it as properties.
- `approx_distinct`, the Spark backfill: it collects the exact set of the values of a window
  and applies `distinct_estimate` in a Python UDF, so the training value equals what Flink
  will serve. The field of an `approx_distinct` must be a string or an integer in the event
  contract.
- `approx_distinct`, the Flink job: a slot of the plan holds the sketch, `merge` merges the
  sketches, the value is the integer estimate, and the accumulator is pickled like that of
  a `last_k`. The window of a spec with `approx_distinct` costs state: with a full sketch
  (K = 1024 hashes, 10.8 KB per window and key pickled) a key needs 0.6 MB at 1 h / 1 min,
  14.8 MB at 24 h / 1 min and 3.0 MB at 24 h / 5 min, against 0.2 MB at 24 h / 1 min for
  10 distinct values. Prefer a slide of 5 min or more for a 24 h window. An `add` into a
  full sketch took 1.2 microseconds for a value above the largest hash (Python, one
  machine; an `add` that changes the sketch was not measured).
- `approx_distinct`, the online path: the record parser accepts the estimate as a
  non-negative integer and does not compare it with the events seen, because the estimate
  may exceed them by the error of the sketch. The Redis store needed no change, and an
  end-to-end test (events, the Flink job, the materializer, the store) shows the stored
  value equal to the reference. The history and the serving were not changed, and their tests show that they carry the
  estimate unchanged, also above the events seen.
- Not delivered: a list as the default of a fallback.

## Addendum: the shape of last_k and the window_replace store (2026-11-28)

This answers the open question on last_k and fixes what step 4 delivers.

7. **Value of last_k.** The value is a JSON array of integers: the column values of the matching
   events, oldest first, ordered by (event_time, event_id) like in the reference, at most k long.
   A window with fewer matching events gives a shorter array, a window without any gives an empty
   array. An empty array is a value, not a missing value. Like min and max, last_k takes an
   integer field only.
8. **k is bounded.** The model rejects k above 100. Every event enters every window it falls into
   (1,440 windows for a 24 h window with a 1 min slide, ADR-008), and each window of each key
   holds up to k values per aggregation, so k bounds the state.
9. **events_seen.** For a spec with the policy window_replace, the Flink job adds one integer
   field, events_seen, to every record: the number of events in the window after deduplication,
   counted for every event whatever the filters say. Events are only added to a window, so it only
   grows. The name is reserved, an aggregation or a derived value cannot use it, and records of
   the other policies do not have it.
10. **The store decision.** A newer window replaces an older one. In the same window a record with
    a higher events_seen is written, a record with the same events_seen and the same values is
    unchanged, one with the same events_seen and other values raises UpdateConflictError, and a
    lower events_seen is stale.
11. **History and ranking.** The history stores last_k as a list column and events_seen as an
    integer column. The update identity contains events_seen and the values, and events_seen ranks
    versions with the same publication time and window.
12. **Order of the pull requests.** The Spark backfill computes last_k, the Flink job computes
    last_k and emits events_seen, then the online path (parser, store, history, serving) follows.
    approx_distinct comes after, with its own decision on the error bound.

Consequence for the Flink job: the accumulator of a spec with last_k cannot stay a tuple of
integers, because it holds the buffer of the last k events with their time and identity.

## Addendum: approx_distinct (2026-11-29)

This fixes the sketch, the error bound and the order of delivery for step 5.

13. **No HyperLogLog.** An experiment with the HLL sketch of Apache DataSketches (lg_k = 12) on
    5,000 distinct strings, each twice, gave 5018 and 5010 for the same values in two orders,
    because the estimate of a sketch that was updated in sequence depends on the order. Spark gave
    5018 with one partition and 4950 with two or eight, because merged partial sketches use
    another estimator. The store needs the same value for the same events, and a feature must not
    change with the cluster, so an estimate that depends on order or partitioning cannot be used.
    The hash was the same in Java and Python: Spark with one partition equalled Python.
14. **A k-minimum-values sketch.** The sketch keeps the K smallest distinct 64-bit hashes of the
    values, with K = 1024. It is a set, so it does not depend on order, and two sketches merge by
    taking the K smallest hashes of their union. While there are fewer than K hashes the estimate
    is their number, so a small set is exact. Otherwise it is (K - 1) * 2^64 // h, where h is the
    largest of the K hashes. It uses integers only, so every engine computes the same number. The
    relative standard error is about 1 / sqrt(K - 2), 3.1 % for K = 1024.
15. **The hash.** The first 8 bytes of BLAKE2b over a type tag and the canonical form of the
    value: "s:" and the UTF-8 text of a string, "i:" and the decimal digits of an integer. A
    string "1" and an integer 1 differ, as in the exact count. Only a string or an integer field
    is allowed, and a boolean is not.
16. **One function in every engine.** Flink keeps the sketch in its state, as a sorted tuple of
    hashes. Spark collects the exact set of the values of a window and applies the same function.
    The Spark backfill is a batch, so it may hold the set, and the training value equals the
    served value exactly, instead of an exact count offline and an estimate online.
17. **The record.** The value is the integer estimate, a plain number in the record, the history
    and the serving entry. The policy is window_replace. The estimate may exceed the events seen
    by the error of the sketch, so the parser does not compare them.
18. **Tests.** The reference stays exact. Below K the engines equal the reference. Above K a test
    pins the estimate on a fixed data set and checks it against the exact count within three
    standard errors (9.4 %). Order and merge are checked as properties.
19. **State.** A sketch holds up to K hashes per window and key, and an event falls into every
    window of its slide. Measure the state before a 24 h window with a 1 min slide uses it. K is
    a constant and not a spec field until a use case asks for another one.
20. **Order of the pull requests.** The function and its tests, the Spark backfill, the Flink job,
    then the online path. The parser, the history and the serving need almost nothing, because the
    value is a number.
