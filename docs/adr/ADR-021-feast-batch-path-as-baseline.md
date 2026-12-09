# ADR-021: The Feast batch path stays as a labelled baseline

Status: Accepted (2026-12-09)

## Context

The repository has two ways to produce features. The spec path is the platform: a YAML spec drives
the Flink job, the stores, the history tables and the training datasets, with `validate-spec`,
`test-spec`, `backfill-spec` and `build-training-dataset` as its commands. The Feast path is the
earlier batch path. The README calls it batch path v1, and `docs/DESIGN.md` states that it still
exists next to the spec path and is not yet defined as specs.

The Feast path is tested (online serving through Feast materialization into Redis), documented in
`STATUS.md` and shown in the demo. The design document compares the platform with Feast and Chronon.

Two open questions follow. Should the Feast path be removed, and what does the spec path still lack
before it could replace the Feast path completely? Today a backfill does not publish into the online
store, a new feature has no handover from backfill to stream, the features of the batch path are not
written as specs, and no report compares the values of the online store, the backfill and the
event-time retrieval.

## Decisions

1. **The spec path is the platform.** Documents describe it as the way to define, test, backfill,
   serve and train a feature. Nothing in a description of the spec path depends on Feast.
2. **The Feast path stays as batch path v1 and as the comparison baseline.** README and STATUS name it as such, and the demo shows it as
   Demo A. It is not removed in v1.0.0.
3. **Four pieces of work move to v1.1:** publishing a backfill through the store protocol,
   bootstrapping a new feature with a handover to the stream, the features of the batch path as
   specs, and the report that compares online, backfill and event-time values.
4. **Removal has conditions.** The Feast path goes only when its features exist as specs and match
   the pandas reference. The commit before the removal gets the tag `feast-batch-final`.

## Alternatives

- **Remove the Feast path now.** It costs the specs for the batch features, the parity checks and
  changes to documents and CI. It also drops the baseline that the comparison with Feast rests on.
- **Keep both paths without a label.** A reader then sees two architectures and cannot tell which
  one the platform is.

## Consequences

- Positive: One path is the platform, the other is labelled, and the comparison with Feast stays
  reproducible in the demo and in the tests.
- Negative: Two architectures remain in the repository. No report yet measures the difference
  between the values of the two paths, and a backfill cannot yet write into the online store.
