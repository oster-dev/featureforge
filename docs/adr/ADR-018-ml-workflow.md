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
