# ADR-035: A service that predicts with the champion model

Status: Accepted (2027-01-02)

## Context

ADR-018 moves the alias `champion` by promotion and rollback, and no service reads it, so neither
changes a served answer. The feature service (ADR-016) answers one status per entity and feature:
`ok`, `missing`, `stale` or `backend_error`. The flow stores with each run the model columns
(`<spec>__<component>`), the feature versions and the mode of the dataset.

## Decision

- **Own process.** `featureforge.ml.inference_service` is separate from the feature service, which
  does not depend on MLflow or scikit-learn. It reads the features through `FeatureServer` in its
  own process, so both services share the reader, the statuses and the decoding.
- **Features.** The model columns name the specs and components, and the run names their versions.
  The service asks for exactly these versions. A model whose spec or version the service has not
  loaded cannot be loaded.
- **No prediction on a gap.** An entity gets a prediction only if every feature of the model is
  `ok` and not `defaulted`. Otherwise its entry has the status `features_unavailable`, names the
  status of each feature and carries no number. No value is imputed (ADR-003).
- **Mode of the dataset.** The service loads only a model whose run names the dataset mode
  `published_as_of`. The option `--allow-event-time` also accepts `event_time`, for the demo and
  the tests. A refused model counts as a model that cannot be loaded.
- **Reload.** The service looks up the alias every 30 seconds (an option). It loads the model by
  the version number that the alias points to and keeps that version until a later look finds
  another one. A request uses one model from start to end.
- **A model that cannot be loaded** never replaces the loaded one. The service keeps answering
  with the old version, counts the failure and tries again at the next look. The same holds if the
  registry does not answer or the alias is removed. The counter has the label `reason`
  (`dataset_mode`, `unloadable`, `registry_unreachable`, `no_champion`), and the log names the
  same reason with the version.
- **No model.** Before the first load, the service runs, is not ready and answers
  `model_unavailable`.
- **Response.** Every answer names `model_version`, which is null without a model. A metric counts
  predictions by version and status, and a gauge shows the loaded version.
- **Read only.** The service moves no alias and logs no run.
- **Limits.** The request limits of ADR-016 apply. The feature read and the prediction run in a
  worker thread and not on the event loop. The budget of ADR-016 bounds the read, not the
  prediction.
- **Trust.** Loading a model can run code. The service loads only from the registry that it is
  configured for, so the right to write to that registry is the right to run code in the service.

## Rejected options

- Loading at the start only: a rollback would need a restart.
- A call that tells the service to reload: every replica needs it, and a missed call is silent.
- Accepting every dataset mode and only documenting the difference: a model would serve values
  that it was not trained on, and nobody would have decided that.
- Accepting `stale` values: the caller gets one number and cannot see how old its inputs are.
- The endpoint inside the feature service: it would add MLflow and scikit-learn to that image and
  tie the latency of the lookups to the model.

## Consequences

- A promotion or a rollback takes effect within one interval, and replicas can differ during it.
- A rollback to a version that cannot be loaded leaves the newer model in service. Only the metric
  and the log show it.
- **Coverage is small for inactive entities.** Without `--close-empty-windows` (ADR-034), no record
  follows the last window with events. The value is `stale` after `freshness_slo` (15 minutes) and
  `missing` after `online.ttl`, so such an entity gets no prediction.
- **Training and serving still differ.** The `present` of a `published_as_of` dataset includes
  values that the service calls `stale`. With `--allow-event-time`, the model has also seen rows
  with zero counts and a skip rate of 0.0 for inactive entities, which the service never passes
  to it.
- The flow test trains on an `event_time` dataset, so a test with its model needs the option.
  The promotion is unchanged and accepts both modes, so the service can refuse a `champion`.
  It then keeps the model it has.
- A prediction that runs past the deadline still holds a worker thread until it ends. The
  size of the thread pool bounds the harm, and the code sets it.
- Not built: authentication, a latency measurement, a log of the predictions, canary or shadow
  traffic and drift monitoring.
