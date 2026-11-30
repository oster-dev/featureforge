"""From simulated events through Spark to a split and a model, without a label leak (ADR-018)."""

import pandas as pd
import pytest

from featureforge.ml.demo_dataset import build_demo_dataset
from featureforge.ml.simulation import SimulationConfig
from featureforge.ml.splitting import split_by_time
from featureforge.ml.training import evaluate, feature_columns, train_model
from featureforge.spec.training_loader import load_training_dataset

CONFIG = SimulationConfig(num_users=60, days=30, num_observations=200)
LABEL = "label__completed_within_7d"
OBSERVABLE = f"{LABEL}__observable_at"


def test_a_simulated_dataset_goes_through_split_training_and_evaluation(tmp_path, capsys):
    pytest.importorskip("pyspark")
    path = build_demo_dataset(tmp_path / "dataset", CONFIG)
    frame = load_training_dataset(path).frame

    assert len(frame) == 200
    assert "user_skip_rate_24h__skip_rate" in feature_columns(frame)

    split = split_by_time(frame, observable_column=OBSERVABLE, test_days=7)
    assert split.train[OBSERVABLE].max() <= split.test_start
    assert len(split.train) + len(split.test) + len(split.excluded) == 200
    assert split.test["observation_time"].min() >= split.test_start

    model = train_model(split.train, LABEL, seed=0)
    metrics = evaluate(model, split.test)
    with capsys.disabled():
        print(
            f"\ntrain {len(split.train)}, test {len(split.test)}, excluded {len(split.excluded)}:"
            f" {pd.Series(metrics).round(4).to_dict()}"
        )
    assert metrics["log_loss"] < metrics["baseline_log_loss"]
    assert metrics["roc_auc"] > 0.5
