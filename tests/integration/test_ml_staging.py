"""The flow runs against the staging stack: S3 storage, PostgreSQL and an MLflow server (ADR-018).

docker compose --profile ml up -d --build
pytest -m integration tests/integration/test_ml_staging.py
"""

import contextlib
import hashlib
import os
import subprocess
import sys
import urllib.request
import uuid
from pathlib import Path

import pytest

from featureforge.ml.demo_dataset import build_demo_dataset
from featureforge.ml.registry import CANDIDATE_ALIAS
from featureforge.ml.simulation import SimulationConfig

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[2]
FLOW = ROOT / "flows" / "train_from_dataset.py"
MLFLOW_URL = "http://127.0.0.1:5000"
S3_URL = "http://127.0.0.1:9000"
ACCESS_KEY = os.environ.get("ML_S3_ACCESS_KEY", "s3admin")
SECRET_KEY = os.environ.get("ML_S3_SECRET_KEY", "s3admin")
CONFIG = SimulationConfig(num_users=60, days=30, num_observations=200)


def s3_client():
    import boto3
    from botocore.config import Config

    return boto3.client(
        "s3",
        endpoint_url=S3_URL,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )


def object_keys(bucket: str, prefix: str) -> list[str]:
    found: list[str] = []
    for page in s3_client().get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        found += [item["Key"] for item in page.get("Contents", [])]
    return found


@pytest.fixture(scope="module")
def staged(tmp_path_factory):
    for name in ("metaflow", "mlflow", "boto3", "pyspark"):
        pytest.importorskip(name)
    try:
        urllib.request.urlopen(f"{MLFLOW_URL}/health", timeout=3)
    except OSError:
        pytest.skip("start the staging stack: docker compose --profile ml up -d --build")

    work = tmp_path_factory.mktemp("staging")
    dataset = build_demo_dataset(work / "dataset", CONFIG)
    suffix = uuid.uuid4().hex[:8]
    experiment, model_name, prefix = (
        f"staging-{suffix}",
        f"staging_model_{suffix}",
        f"staging-{suffix}",
    )
    environment = {
        **os.environ,
        "METAFLOW_DEFAULT_DATASTORE": "s3",
        "METAFLOW_DATASTORE_SYSROOT_S3": f"s3://metaflow/{prefix}",
        "METAFLOW_S3_ENDPOINT_URL": S3_URL,
        "METAFLOW_DEFAULT_METADATA": "local",
        "METAFLOW_USER": "featureforge-test",
        "AWS_ACCESS_KEY_ID": ACCESS_KEY,
        "AWS_SECRET_ACCESS_KEY": SECRET_KEY,
        "AWS_DEFAULT_REGION": "us-east-1",
    }
    command = [sys.executable, str(FLOW), "run", "--dataset", str(dataset)]
    command += ["--tracking-uri", MLFLOW_URL, "--experiment", experiment]
    command += ["--model-name", model_name]
    completed = subprocess.run(
        command, cwd=work, env=environment, capture_output=True, text=True, check=False, timeout=900
    )
    assert completed.returncode == 0, f"{completed.stdout}\n{completed.stderr}"

    from mlflow import MlflowClient

    client = MlflowClient(tracking_uri=MLFLOW_URL)
    try:
        yield {
            "client": client,
            "dataset": dataset,
            "experiment": experiment,
            "model_name": model_name,
            "prefix": prefix,
        }
    finally:
        with contextlib.suppress(Exception):
            client.delete_registered_model(model_name)
        with contextlib.suppress(Exception):
            client.delete_experiment(client.get_experiment_by_name(experiment).experiment_id)
        with contextlib.suppress(Exception):
            for key in object_keys("metaflow", f"{prefix}/"):
                s3_client().delete_object(Bucket="metaflow", Key=key)


def test_the_run_is_tracked_on_the_server_with_the_lineage_of_its_dataset(staged):
    client = staged["client"]
    experiment = client.get_experiment_by_name(staged["experiment"])
    runs = client.search_runs([experiment.experiment_id])
    digest = hashlib.sha256((staged["dataset"] / "_manifest.json").read_bytes()).hexdigest()

    assert len(runs) == 1
    assert runs[0].data.tags["dataset.manifest_sha256"] == digest
    assert runs[0].data.tags["registered"] == "true"
    assert runs[0].data.metrics["log_loss"] < runs[0].data.metrics["baseline_log_loss"]


def test_the_model_is_registered_behind_the_server_with_the_candidate_alias(staged):
    client = staged["client"]
    version = client.get_model_version_by_alias(staged["model_name"], CANDIDATE_ALIAS)

    assert str(version.version) == "1"


def test_the_model_artifacts_are_in_the_bucket_and_the_server_proxies_them(staged):
    client = staged["client"]
    experiment = client.get_experiment_by_name(staged["experiment"])

    assert experiment.artifact_location.startswith("mlflow-artifacts:")
    assert object_keys("mlflow", f"{experiment.experiment_id}/")


def test_the_artifacts_of_metaflow_are_in_its_bucket(staged):
    keys = object_keys("metaflow", f"{staged['prefix']}/TrainFromDatasetFlow/")

    assert len(keys) > 10
