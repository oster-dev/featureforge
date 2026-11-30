"""The Metaflow flow trains and registers a model with the lineage of its dataset (ADR-018)."""

import hashlib
import os
import subprocess
import sys
from pathlib import Path

import pytest

from featureforge.ml.demo_dataset import build_demo_dataset
from featureforge.ml.registry import CANDIDATE_ALIAS, mlflow_locations
from featureforge.ml.simulation import SimulationConfig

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
