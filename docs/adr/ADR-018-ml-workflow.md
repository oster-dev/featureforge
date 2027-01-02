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

## Addendum: promotion and rollback (2027-01-02, proposed)

16. **Two more aliases.** `champion` is the version that a consumer loads
    (`models:/<name>@champion`). `previous` is the version `champion` pointed to before the last
    promotion. `candidate` keeps its meaning. No service reads `champion` yet, so a promotion or
    a rollback changes no served answer.
17. **Promotion is a command, not a step of the flow.** A person starts it and names a version.
    Without a name it takes the version that `candidate` points to. The flow only moves
    `candidate`. A version that does not exist is refused. Every registered version has passed
    the gate of decision 9, so the command does not check that again.
18. **First promotion.** Without a `champion`, the version becomes `champion` and nothing is
    compared. `previous` stays unset.
19. **Same test rows.** With a `champion`, both models are scored on the test rows of the dataset
    of the new version. One function builds those rows for the flow and for the promotion
    (published rows, then the split with the `test_days` of the run), so they cannot drift
    apart. The new version is promoted only if its log loss is strictly lower. Equal is not
    enough, as in the gate. The stored metrics of two runs are not compared, because they can
    come from different periods. There is no minimum gain, so on a small test period a
    promotion can follow noise. The command prints the number of test rows next to both scores.
20. **What makes the comparison refuse.** Each case names its reason. The dataset of the new
    version is gone, or its manifest hash is not the tag of its run. The label of the
    `champion` (name and version) is not the label of the new version. A feature column of
    the `champion` is missing in the dataset, or its spec has another version. The run of the
    `champion` has no `test_start`, or a later one than the new version, so it may have been
    trained on rows of the new test period. The runs store `test_start` and no end of the
    training rows, so this is a conservative proxy. An equal `test_start` is allowed.
    Two limits remain. The hash covers the manifest, and the loader checks columns and row
    counts, so a changed value in a data file is not noticed. The run stores the dataset as a
    local path, so a promotion runs where the dataset lies under that path.
21. **Rollback.** `champion` moves to `previous`, and `previous` is removed. No dataset and no
    score is needed. It is refused if there is no `previous`, if `previous` and `champion` are
    the same version, or if the version of `previous` no longer exists in the registry. A
    second rollback without a promotion in between therefore fails.
22. **Order of the writes.** A promotion sets `previous` to the old `champion`, then `champion`
    to the new version. A rollback sets `champion`, then removes `previous`. A stop between
    the two writes leaves `previous` and `champion` on the same version. That state is
    harmless and recognizable: a rollback refuses, and the next promotion repairs it. The older
    `previous` is lost. The writes are not atomic, so one person promotes at a time.
23. **Where the commands live.** In `featureforge.ml.promotion`, with `promote` and
    `rollback` (`python -m featureforge.ml.promotion`), like `snapshot_tags`, and not in
    `cli.py`. The module imports mlflow only inside its functions and takes the registry client
    as a parameter, so its tests run with a fake client and without mlflow.
