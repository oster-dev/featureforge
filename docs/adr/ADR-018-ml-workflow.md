# ADR-018: An ML workflow on training datasets

Status: Accepted (2026-11-30)

## Context

ADR-014 writes training datasets with a manifest, and ADR-010 and ADR-012 fix when a feature
and a label are known. Nothing consumes such a dataset yet, so nothing shows that a model can
be trained from it without a leak and traced back to its data.

## Decisions

1. **Input.** The workflow reads a finished dataset through `load_training_dataset`, which
   checks the files against the manifest. It builds no features itself, so training and
   serving use the values that the platform computed.
2. **Split by time, without a label leak.** The last `test_days` UTC days of the observations
   are the test period, and `test_start` is the start of the first of them. The training rows
   are the observations before `test_start` whose label was already known at `test_start`
   (`label__<name>__observable_at <= test_start`). An observation before `test_start` whose
   label becomes known later is neither trained on nor tested on. It is excluded and counted.
   A split by observation time alone would leave rows in the training set whose label is only
   known during the test period.
3. **Model and metrics.** Standardization and a logistic regression of scikit-learn with a
   fixed seed. The features are the columns named `<spec>__<component>`, never a label column.
   A missing value is refused and never imputed. The metrics are the ROC AUC, the log loss and
   the Brier score, and the log loss of a constant predictor (the positive rate of the
   training rows) next to them, so a number always has its baseline.
4. **Data.** The first dataset comes from a deterministic simulator of interaction events on
   the event contract, with the four activity segments of the synthetic generator (dormant,
   casual, engaged, power). The metrics on it prove the mechanics (the split, the
   reproducibility, later the registry), not the quality of a model on real data. The
   workflow only needs the path of a dataset, so a dataset from real events replaces the
   simulator without a change to the workflow.
5. **Order of the pull requests.** The simulator, the split, the training and the evaluation
   (this one). Then a Metaflow flow with MLflow tracking and a registry, where every run
   carries the manifest of its dataset as tags. Then a demonstration on AWS in a staging
   setup.
6. **Out of scope.** A search over hyperparameters, online inference and drift monitoring.

## Consequences

- The split is a property that a test checks on random frames and on a frame calculated by
  hand: no training label becomes known after `test_start`.
- A dataset needs the label column `observable_at`. A dataset without it cannot be split by
  this rule.
- The simulator is a test instrument. Its probabilities decide how strong the signal is, so
  a metric on it must not be quoted as a result.

## Addendum: tracking and registry (2026-11-30)

7. **MLflow, local.** Tracking lives in a SQLite database and the artifacts in one directory
   (`--mlflow-dir`). There is no server. The model registry needs a database-backed store.
8. **What a run records.** The parameters (test days, seed, features, dataset path), the
   metrics of the evaluation and the sizes of the split, and tags with the lineage of the
   dataset: the SHA-256 of `_manifest.json`, the mode, `data_end`, the feature and label
   versions, the counts, and the history or event snapshots when the manifest holds them. A
   model traces back to its data by the hash and the versions.
9. **A gate before the registry.** A model is registered only if its log loss on the test
   period is below the log loss of the constant predictor. Otherwise the run is logged with
   the tag `registered=false` and no version exists. A model that does not beat the constant
   must not become a candidate.
10. **Alias, not stage.** A registered version gets the alias `candidate`, which moves to the
    latest registered version. Promotion to a serving alias and a rollback are a later step.
11. **The flow.** A Metaflow flow with the steps start, split, fit, score, register and end.
    Every step calls a function of `featureforge.ml`, so the flow holds no logic of its own.
    The same dataset and seed give the same metrics, and a test runs the flow twice to show it.

## Addendum: a staging stack (2026-11-30)

12. **Staging.** The Compose profile `ml` runs S3-compatible storage (RustFS, the one in the
    Compose example of MLflow), PostgreSQL 15 and an MLflow server of the version of the client
    (3.18.0), built from `docker/mlflow/Dockerfile`. The ports bind to `127.0.0.1`, and the
    credentials are local development values.
13. **Artifacts through the server.** The server runs with `--serve-artifacts` and
    `--artifacts-destination s3://mlflow/`, so a client logs artifacts over HTTP and needs no S3
    credentials for MLflow. A client with a server address gets the default artifact location of
    the server, and a client with a directory keeps its local SQLite store.
14. **Metaflow on S3.** The datastore is an S3 path and the endpoint comes from
    `METAFLOW_S3_ENDPOINT_URL`. The metadata stays local. A flow run puts its artifacts into the
    bucket `metaflow`.
15. **AWS.** Not deployed, and no AWS account was used. Section 12 of the AWS production profile
    maps each component. A move to AWS changes endpoints and credentials, and the flow stays as
    it is. The storage image is an alpha release, a risk that is acceptable for a staging stack
    and not for anything else.
