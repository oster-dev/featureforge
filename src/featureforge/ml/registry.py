"""Track a training run in MLflow and register the model behind a gate (ADR-018)."""

import warnings
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd

from featureforge.ml.training import TrainedModel

CANDIDATE_ALIAS = "candidate"


@dataclass(frozen=True)
class RunResult:
    run_id: str
    registered: bool
    model_version: str | None


def mlflow_locations(directory: Path) -> tuple[str, str]:
    """The tracking URI (a SQLite file) and the artifact root, both inside one directory."""
    base = directory.resolve()
    return f"sqlite:///{base / 'mlflow.db'}", (base / "artifacts").as_uri()


def beats_baseline(metrics: dict[str, float]) -> bool:
    """The gate: the log loss must be below that of the constant predictor."""
    return metrics["log_loss"] < metrics["baseline_log_loss"]


def track_run(
    *,
    experiment: str,
    model_name: str,
    model: TrainedModel,
    metrics: dict[str, float],
    split_sizes: dict[str, int],
    params: dict[str, Any],
    lineage: dict[str, str],
    example: pd.DataFrame,
    directory: Path | None = None,
    tracking_uri: str | None = None,
) -> RunResult:
    """Log one run with its lineage and register the model if it passes the gate.

    Give a directory for a local store (SQLite and a folder), or the address of an MLflow
    server, which decides where the artifacts go.
    """
    if (directory is None) == (tracking_uri is None):
        raise ValueError("give exactly one of directory and tracking_uri")
    import mlflow
    import mlflow.sklearn
    from mlflow import MlflowClient

    artifact_location: str | None = None
    if directory is not None:
        directory.mkdir(parents=True, exist_ok=True)
        uri, artifact_location = mlflow_locations(directory)
    else:
        uri = str(tracking_uri)
    mlflow.set_tracking_uri(uri)
    client = MlflowClient(tracking_uri=uri)
    existing = client.get_experiment_by_name(experiment)
    experiment_id = (
        existing.experiment_id
        if existing is not None
        else client.create_experiment(experiment, artifact_location=artifact_location)
    )
    registered = beats_baseline(metrics)
    with mlflow.start_run(experiment_id=experiment_id) as run:
        mlflow.log_params(params)
        mlflow.log_metrics(metrics)
        mlflow.log_metrics({f"split_{name}": float(value) for name, value in split_sizes.items()})
        mlflow.set_tags({**lineage, "registered": str(registered).lower()})
        with warnings.catch_warnings():
            # The predictions are integer class labels, and no value is ever missing.
            warnings.filterwarnings(
                "ignore", message="Hint: Inferred schema contains integer column"
            )
            mlflow.sklearn.log_model(
                model.pipeline,
                name="model",
                input_example=example,
                registered_model_name=model_name if registered else None,
            )
        run_id = run.info.run_id
    version = None
    if registered:
        mine = [
            candidate
            for candidate in client.search_model_versions(f"name = '{model_name}'")
            if candidate.run_id == run_id
        ]
        if not mine:
            raise RuntimeError(f"no registered version of {model_name} belongs to run {run_id}")
        version = str(mine[0].version)
        client.set_registered_model_alias(model_name, CANDIDATE_ALIAS, version)
    return RunResult(run_id=run_id, registered=registered, model_version=version)
