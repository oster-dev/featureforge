# Changelog

All notable changes, by topic. The delivery status and every known limit are in
[STATUS.md](STATUS.md), and single decisions are in [docs/adr](docs/adr/).

## Unreleased

- Spec-driven streaming: one generic Flink job, a spec-driven store and materializer, and the
  operators count, sum, avg, min, max, ratio, `last_k` and `approx_distinct`
  (ADR-008, ADR-009, ADR-017).
- Time model, publication history and published-as-of retrieval (ADR-010, ADR-011).
- Label specs and training datasets in two modes, with an Arrow batch loader (ADR-012, ADR-014).
- An Iceberg event fact store with an idempotent writer (ADR-015).
- The `OnlineStore` protocol with Redis and Cassandra behind one contract suite (ADR-013).
- A feature serving service with a status per entry, metrics, a dashboard and a benchmark tool
  (ADR-016).
- A quickstart, a dev container and a tour notebook.
- An ML workflow: a time split without a label leak, a Metaflow flow, MLflow tracking and a
  registry gate, and a staging stack with S3-compatible storage and PostgreSQL (ADR-018).

## 0.1.0

The feature store foundation: deterministic data, a canonical offline store, correctness and
freshness gates, Feast retrieval and Redis materialization.
