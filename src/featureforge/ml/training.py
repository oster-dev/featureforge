"""Train and evaluate a model on a training dataset (ADR-018)."""

from dataclasses import dataclass

import numpy as np
import pandas as pd
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import brier_score_loss, log_loss, roc_auc_score
from sklearn.pipeline import Pipeline, make_pipeline
from sklearn.preprocessing import StandardScaler

LABEL_PREFIX = "label__"
FEATURE_MARKER = "__"
STATUS_SUFFIX = "__status"
PRESENT = "present"
RATE_LIMIT = 1e-6


@dataclass(frozen=True)
class TrainedModel:
    pipeline: Pipeline
    feature_columns: tuple[str, ...]
    label_column: str
    seed: int
    base_rate: float


def feature_columns(frame: pd.DataFrame) -> list[str]:
    """The columns named <spec>__<component>, never a label or a status column."""
    return [
        name
        for name in frame.columns
        if FEATURE_MARKER in name
        and not name.startswith(LABEL_PREFIX)
        and not name.endswith(STATUS_SUFFIX)
    ]


def published_rows(frame: pd.DataFrame) -> pd.DataFrame:
    """The rows for which serving held a value of every feature (mode published_as_of).

    A feature that was not published or had expired has no value, and values are never
    imputed, so such a row cannot train the model. This favours active entities. A frame
    without status columns is returned unchanged.
    """
    status = [name for name in frame.columns if name.endswith(STATUS_SUFFIX)]
    if not status:
        return frame
    return frame[(frame[status] == PRESENT).all(axis=1)].reset_index(drop=True)


def _features(frame: pd.DataFrame, columns: list[str] | tuple[str, ...]) -> pd.DataFrame:
    values = frame[list(columns)]
    if values.isna().any().any():
        raise ValueError("the feature columns have missing values; they are never imputed")
    return values.astype(float)


def train_model(frame: pd.DataFrame, label_column: str, seed: int = 0) -> TrainedModel:
    columns = feature_columns(frame)
    if not columns:
        raise ValueError("the dataset has no feature columns")
    labels = frame[label_column].astype(int).to_numpy()
    if len(set(labels.tolist())) < 2:
        raise ValueError("the training labels have one class only")
    pipeline = make_pipeline(StandardScaler(), LogisticRegression(max_iter=1000, random_state=seed))
    pipeline.fit(_features(frame, columns), labels)
    return TrainedModel(
        pipeline=pipeline,
        feature_columns=tuple(columns),
        label_column=label_column,
        seed=seed,
        base_rate=float(labels.mean()),
    )


def evaluate(model: TrainedModel, frame: pd.DataFrame) -> dict[str, float]:
    """Metrics of the model next to the log loss of the constant predictor."""
    labels = frame[model.label_column].astype(int).to_numpy()
    if len(set(labels.tolist())) < 2:
        raise ValueError("the evaluation labels have one class only")
    probabilities = model.pipeline.predict_proba(_features(frame, model.feature_columns))[:, 1]
    constant = np.full(len(labels), np.clip(model.base_rate, RATE_LIMIT, 1 - RATE_LIMIT))
    return {
        "roc_auc": float(roc_auc_score(labels, probabilities)),
        "log_loss": float(log_loss(labels, probabilities, labels=[0, 1])),
        "brier": float(brier_score_loss(labels, probabilities)),
        "baseline_log_loss": float(log_loss(labels, constant, labels=[0, 1])),
        "positive_rate": float(labels.mean()),
        "rows": float(len(labels)),
    }
