"""The Metaflow flow trains and registers a model with the lineage of its dataset (ADR-018)."""

import hashlib
import os
import subprocess
import sys
from pathlib import Path

import numpy as np
import pytest

from featureforge.ml.demo_dataset import build_demo_dataset
from featureforge.ml.prepare import prepare_dataset
from featureforge.ml.promotion import CHAMPION_ALIAS, PREVIOUS_ALIAS, alias_version, main
from featureforge.ml.registry import CANDIDATE_ALIAS, mlflow_locations
from featureforge.ml.simulation import SimulationConfig
from featureforge.ml.splitting import split_by_time
from featureforge.ml.training import train_model

ROOT = Path(__file__).resolve().parents[2]
FLOW = ROOT / "flows" / "train_from_dataset.py"
CONFIG = SimulationConfig(num_users=60, days=30, num_observations=200)
EXPERIMENT = "completed-within-7d"
MODEL = "completed_within_7d_classifier"


def run_flow(work: Path, dataset: Path, mlflow_dir: Path) -> None:
    environment = {
        **os.environ,
        "METAFLOW_DEFAULT_DATASTORE": "local",
        "METAFLOW_DEFAULT_METADATA": "local",
        "METAFLOW_DATASTORE_SYSROOT_LOCAL": str(work / "metaflow"),
        "METAFLOW_USER": "featureforge-test",
    }
    command = [sys.executable, str(FLOW), "run", "--dataset", str(dataset)]
    command += ["--mlflow-dir", str(mlflow_dir)]
    completed = subprocess.run(
        command,
        cwd=work,
        env=environment,
        capture_output=True,
        text=True,
        check=False,
        timeout=600,
    )
    assert completed.returncode == 0, f"{completed.stdout}\n{completed.stderr}"


@pytest.fixture(scope="module")
def outcome(tmp_path_factory):
    pytest.importorskip("metaflow")
    pytest.importorskip("mlflow")
    pytest.importorskip("pyspark")
    work = tmp_path_factory.mktemp("flow")
    dataset = build_demo_dataset(work / "dataset", CONFIG)
    mlflow_dir = work / "mlflow"
    run_flow(work, dataset, mlflow_dir)
    run_flow(work, dataset, mlflow_dir)

    from mlflow import MlflowClient

    client = MlflowClient(tracking_uri=mlflow_locations(mlflow_dir)[0])
    experiment = client.get_experiment_by_name(EXPERIMENT)
    runs = client.search_runs([experiment.experiment_id], order_by=["attributes.start_time ASC"])
    return client, dataset, runs


def test_the_flow_ran_twice_and_the_same_dataset_and_seed_give_the_same_metrics(outcome):
    _, _, runs = outcome

    assert len(runs) == 2
    for name in ("roc_auc", "log_loss", "brier", "baseline_log_loss"):
        assert runs[0].data.metrics[name] == runs[1].data.metrics[name]


def test_every_run_carries_the_lineage_of_its_dataset(outcome):
    _, dataset, runs = outcome
    digest = hashlib.sha256((dataset / "_manifest.json").read_bytes()).hexdigest()

    for run in runs:
        tags = run.data.tags
        assert tags["dataset.manifest_sha256"] == digest
        assert tags["dataset.features"] == "user_play_count_1h:1,user_skip_rate_24h:1"
        assert tags["dataset.label"] == "completed_within_7d:1"
        assert tags["dataset.mode"] == "event_time"
        assert tags["dataset.data_end"] == "2026-01-31T00:00:00+00:00"


def test_the_split_sizes_add_up_and_the_leak_rule_excluded_rows(outcome):
    _, _, runs = outcome
    metrics = runs[0].data.metrics

    total = (
        metrics["split_train_rows"] + metrics["split_test_rows"] + metrics["split_excluded_rows"]
    )
    assert total == 200
    assert metrics["split_excluded_rows"] > 0


def test_a_model_that_beats_the_baseline_is_registered_and_the_alias_follows(outcome):
    client, _, runs = outcome

    assert all(run.data.tags["registered"] == "true" for run in runs)
    assert len(client.search_model_versions(f"name = '{MODEL}'")) == 2
    assert str(client.get_model_version_by_alias(MODEL, CANDIDATE_ALIAS).version) == "2"


# This test adds a version to the registry of the module, so it stays last.
@pytest.mark.filterwarnings("ignore:Hint. Inferred schema contains integer column")
def test_promotion_and_rollback_compare_real_runs_of_the_flow(outcome, capsys):
    import mlflow
    import mlflow.sklearn

    client, dataset, runs = outcome
    mlflow_dir = dataset.parent / "mlflow"
    command = ["--mlflow-dir", str(mlflow_dir), "--model-name", MODEL]

    # A weak champion: the same run data, but a model trained on shuffled labels.
    prepared = prepare_dataset(dataset)
    train = split_by_time(
        prepared.frame,
        observable_column=prepared.observable_column,
        test_days=int(runs[0].data.params["test_days"]),
    ).train.copy()
    labels = train[prepared.label_column].to_numpy()
    train[prepared.label_column] = np.random.default_rng(1).permutation(labels)
    weak = train_model(train, prepared.label_column)
    mlflow.set_tracking_uri(mlflow_locations(mlflow_dir)[0])
    experiment = client.create_experiment(
        "weak", artifact_location=(dataset.parent / "weak").as_uri()
    )
    with mlflow.start_run(experiment_id=experiment):
        mlflow.log_params(runs[0].data.params)
        tags = runs[0].data.tags
        mlflow.set_tags({key: tags[key] for key in tags if key.startswith("dataset.")})
        mlflow.sklearn.log_model(
            weak.pipeline,
            name="model",
            input_example=train[list(weak.feature_columns)].head(5).astype(float),
            registered_model_name=MODEL,
        )

    assert main([*command, "promote", "--version", "3"]) == 0
    assert main([*command, "promote"]) == 0
    assert alias_version(client, MODEL, CHAMPION_ALIAS) == "2"
    assert alias_version(client, MODEL, PREVIOUS_ALIAS) == "3"
    assert "test rows" in capsys.readouterr().out

    # Both runs of the flow have the same data and seed, so version 1 is only equal.
    assert main([*command, "promote", "--version", "1"]) == 1
    assert "is not lower" in capsys.readouterr().err

    assert main([*command, "rollback"]) == 0
    assert alias_version(client, MODEL, CHAMPION_ALIAS) == "3"
    assert alias_version(client, MODEL, PREVIOUS_ALIAS) is None
