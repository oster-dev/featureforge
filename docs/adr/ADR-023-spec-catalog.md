# ADR-023: A read-only catalog over the specs

Status: Proposed (2026-12-11)

## Context

Feature specs (`feature_repo/specs`) and label specs (`feature_repo/labels`) already carry name,
version, owner, description, entity and source. A feature spec also names its online store, its
offline table and its freshness SLO. Nobody can list them or ask what one of them reads and writes
without opening the YAML files. A label spec holds no reference to a feature spec, and
`check-freshness` checks the offline store as a whole, not one spec.

## Decisions

1. **Source of truth.** The specs. The catalog is derived on every call and has no store, no
   service and no cache.
2. **Commands.** `featureforge catalog list` and `featureforge catalog describe <name>`, both with
   `--format table|json`. `--specs-dir` and `--labels-dir` default to the directories above.
3. **Entries.** One entry kind per spec kind, `feature` and `label`, with the fields the spec
   model already has. `list` shows kind, name, version, owner, entity, source and, for a feature
   spec, online store, offline table and freshness SLO.
4. **Lineage.** `describe` shows the edges that the specs state: source -> spec, and for a feature
   spec spec -> online store and spec -> offline table. Two specs are shown as joinable when
   source and entity match. That is a statement about the keys, not about use: no spec names
   another.
5. **Validation.** Entries are loaded with the existing loaders. A name that appears in two files
   is an error. A file that fails validation is reported and makes the command exit non-zero.
6. **Not in scope.** Live freshness per spec (`check-freshness` has no per-spec view), usage
   edges between labels, datasets and features, and embeddings.

## Consequences

The catalog cannot drift from the specs. It also cannot say who consumes a feature; that needs
either a reference in the label spec or a record written by `build-training-dataset`, and
would be a new ADR.
