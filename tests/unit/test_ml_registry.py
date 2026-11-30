"""A run is tracked with its lineage, and only a model that beats the baseline is registered."""

import numpy as np
import pandas as pd
import pytest

from featureforge.ml.registry import CANDIDATE_ALIAS, beats_baseline, mlflow_locations, track_run
from featureforge.ml.training import evaluate, train_model

LABEL = "label__y"
MODEL = "toy_model"


def toy_frame(rows: int = 300, seed: int = 0) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    plays = rng.poisson(3, rows)
    return pd.DataFrame(
        {
            "demo__plays": plays,
            "demo__skips": rng.poisson(1, rows),
            LABEL: plays + rng.normal(0, 0.8, rows) > 3,
        }
    )


@pytest.fixture(scope="module")
def fitted():
    pytest.importorskip("mlflow")
    frame = toy_frame()
    model = train_model(frame.iloc[:200], LABEL)
    return frame, model, evaluate(model, frame.iloc[200:])


def track(directory, fitted, metrics=None):
    frame, model, measured = fitted
    return track_run(
        directory=directory,
        experiment="toy",
        model_name=MODEL,
        model=model,
        metrics=metrics or measured,
        split_sizes={"train_rows": 200, "test_rows": 100, "excluded_rows": 0},
        params={"seed": 0},
        lineage={"dataset.manifest_sha256": "abc"},
        example=frame[list(model.feature_columns)].head(5).astype(float),
    )


def client_for(directory):
    from mlflow import MlflowClient

    return MlflowClient(tracking_uri=mlflow_locations(directory)[0])


def test_the_gate_wants_a_log_loss_below_the_baseline():
    assert beats_baseline({"log_loss": 0.5, "baseline_log_loss": 0.6})
    assert not beats_baseline({"log_loss": 0.6, "baseline_log_loss": 0.6})
    assert not beats_baseline({"log_loss": 0.7, "baseline_log_loss": 0.6})


def test_a_model_that_beats_the_baseline_is_registered_as_the_candidate(tmp_path, fitted):
    result = track(tmp_path, fitted)

    client = client_for(tmp_path)
    run = client.get_run(result.run_id)
    assert result.registered
    assert result.model_version == "1"
    assert str(client.get_model_version_by_alias(MODEL, CANDIDATE_ALIAS).version) == "1"
    assert run.data.tags["dataset.manifest_sha256"] == "abc"
    assert run.data.tags["registered"] == "true"
    assert run.data.metrics["log_loss"] == pytest.approx(fitted[2]["log_loss"])
    assert run.data.metrics["split_train_rows"] == 200
    assert run.data.params["seed"] == "0"


def test_a_model_that_does_not_beat_the_baseline_is_logged_but_not_registered(tmp_path, fitted):
    measured = fitted[2]
    worse = {**measured, "log_loss": measured["baseline_log_loss"]}

    result = track(tmp_path, fitted, worse)

    client = client_for(tmp_path)
    assert not result.registered
    assert result.model_version is None
    assert len(client.search_registered_models()) == 0
    assert client.get_run(result.run_id).data.tags["registered"] == "false"


def test_a_second_registered_run_moves_the_candidate_alias(tmp_path, fitted):
    first = track(tmp_path, fitted)
    second = track(tmp_path, fitted)

    client = client_for(tmp_path)
    experiment = client.get_experiment_by_name("toy")
    assert (first.model_version, second.model_version) == ("1", "2")
    assert str(client.get_model_version_by_alias(MODEL, CANDIDATE_ALIAS).version) == "2"
    assert len(client.search_runs([experiment.experiment_id])) == 2


@pytest.mark.parametrize("both", [False, True], ids=["neither", "both"])
def test_exactly_one_of_a_directory_and_a_server_is_required(tmp_path, fitted, both):
    frame, model, measured = fitted
    arguments = {"directory": tmp_path, "tracking_uri": "http://127.0.0.1:1"} if both else {}

    with pytest.raises(ValueError, match="exactly one of directory and tracking_uri"):
        track_run(
            experiment="toy",
            model_name=MODEL,
            model=model,
            metrics=measured,
            split_sizes={},
            params={},
            lineage={},
            example=frame[list(model.feature_columns)].head(5).astype(float),
            **arguments,
        )
