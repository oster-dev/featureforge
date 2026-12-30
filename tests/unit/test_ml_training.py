"""Training and evaluation of the model on a dataset frame (ADR-018)."""

import math
from datetime import timedelta

import numpy as np
import pandas as pd
import pytest

from featureforge.ml.training import evaluate, feature_columns, published_rows, train_model

LABEL = "label__y"


def toy_frame(rows: int = 300, seed: int = 0) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    plays = rng.poisson(3, rows)
    skips = rng.poisson(1, rows)
    times = pd.date_range("2026-01-01", periods=rows, freq="h", tz="UTC")
    return pd.DataFrame(
        {
            "user_id": [f"user{i % 20:06d}" for i in range(rows)],
            "observation_time": times,
            "observation_date": times.strftime("%Y-%m-%d"),
            "demo__plays": plays,
            "demo__skips": skips,
            LABEL: plays + rng.normal(0, 0.8, rows) > 3,
            f"{LABEL}__observable_at": times + timedelta(days=7),
        }
    )


def test_feature_columns_exclude_keys_dates_and_labels():
    assert feature_columns(toy_frame()) == ["demo__plays", "demo__skips"]


def test_the_same_data_and_seed_give_the_same_probabilities():
    frame = toy_frame()
    first = train_model(frame, LABEL, seed=1)
    second = train_model(frame, LABEL, seed=1)
    matrix = frame[list(first.feature_columns)].astype(float)

    assert np.array_equal(
        first.pipeline.predict_proba(matrix), second.pipeline.predict_proba(matrix)
    )


def test_the_model_beats_the_constant_baseline_on_unseen_rows():
    frame = toy_frame()
    model = train_model(frame.iloc[:200], LABEL)

    metrics = evaluate(model, frame.iloc[200:])

    assert metrics["log_loss"] < metrics["baseline_log_loss"]
    assert metrics["roc_auc"] > 0.8
    assert metrics["rows"] == 100


def test_the_baseline_is_the_constant_predictor_of_the_training_rate():
    frame = toy_frame()
    model = train_model(frame.iloc[:200], LABEL)

    metrics = evaluate(model, frame.iloc[200:])

    rate, base = metrics["positive_rate"], float(frame.iloc[:200][LABEL].mean())
    assert model.base_rate == pytest.approx(base)
    expected = -(rate * math.log(base) + (1 - rate) * math.log(1 - base))
    assert metrics["baseline_log_loss"] == pytest.approx(expected)


def test_a_missing_feature_value_is_refused():
    frame = toy_frame().astype({"demo__plays": float})
    frame.loc[0, "demo__plays"] = np.nan

    with pytest.raises(ValueError, match="never imputed"):
        train_model(frame, LABEL)


def test_one_class_labels_are_refused_for_training_and_for_evaluation():
    frame = toy_frame()

    with pytest.raises(ValueError, match="one class"):
        train_model(frame.assign(**{LABEL: True}), LABEL)
    model = train_model(frame, LABEL)
    with pytest.raises(ValueError, match="one class"):
        evaluate(model, frame.assign(**{LABEL: False}))


def test_a_frame_without_features_is_refused():
    with pytest.raises(ValueError, match="no feature columns"):
        train_model(toy_frame()[["user_id", LABEL]], LABEL)


def test_a_missing_value_is_refused_in_evaluation_too():
    frame = toy_frame()
    model = train_model(frame.iloc[:200], LABEL)
    unseen = frame.iloc[200:].astype({"demo__plays": float})
    unseen.loc[unseen.index[0], "demo__plays"] = np.nan

    with pytest.raises(ValueError, match="never imputed"):
        evaluate(model, unseen)


def test_the_fitted_model_knows_its_feature_names():
    frame = toy_frame()
    model = train_model(frame, LABEL)

    assert list(model.pipeline.feature_names_in_) == list(model.feature_columns)


def test_the_model_refuses_features_in_another_order():
    frame = toy_frame()
    model = train_model(frame, LABEL)
    reordered = frame[list(reversed(model.feature_columns))].astype(float)

    with pytest.raises(ValueError, match="feature names"):
        model.pipeline.predict_proba(reordered)


def test_a_published_as_of_dataset_trains_on_the_rows_that_serving_had_values_for():
    frame = toy_frame().astype({"demo__plays": float})
    frame["demo__status"] = "present"
    frame.loc[[0, 1], "demo__status"] = ["expired", "not_published"]
    frame.loc[[0, 1], "demo__plays"] = np.nan

    rows = published_rows(frame)
    model = train_model(rows, LABEL)

    assert len(rows) == len(frame) - 2
    assert model.feature_columns == ("demo__plays", "demo__skips")


def test_a_dataset_without_status_columns_keeps_every_row():
    frame = toy_frame()

    assert published_rows(frame) is frame
