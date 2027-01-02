"""Promote a model version to the champion alias, or roll back (ADR-018, decisions 16 to 23).

python -m featureforge.ml.promotion promote [--version N]
python -m featureforge.ml.promotion rollback
"""

import argparse
import sys
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd
from sklearn.metrics import log_loss

from featureforge.ml.prepare import PreparedDataset, prepare_dataset
from featureforge.ml.registry import CANDIDATE_ALIAS, mlflow_locations
from featureforge.ml.splitting import split_by_time

CHAMPION_ALIAS = "champion"
PREVIOUS_ALIAS = "previous"
DEFAULT_MODEL_NAME = "completed_within_7d_classifier"

PipelineLoader = Callable[[str, str], Any]
DatasetPreparer = Callable[[Path], PreparedDataset]


class PromotionRefused(Exception):
    """A promotion or a rollback that the rules of ADR-018 do not allow."""


@dataclass(frozen=True)
class Promotion:
    version: str
    previous: str | None
    new_log_loss: float | None = None
    champion_log_loss: float | None = None
    test_rows: int | None = None


def load_pipeline(model_name: str, version: str) -> Any:
    import mlflow.sklearn

    return mlflow.sklearn.load_model(f"models:/{model_name}/{version}")


def _is_missing(error: Exception) -> bool:
    code = getattr(error, "error_code", "")
    return isinstance(error, LookupError) or code == "RESOURCE_DOES_NOT_EXIST"


def alias_version(client: Any, model_name: str, alias: str) -> str | None:
    """The version an alias points to, or None if the alias or the model is not set."""
    try:
        model = client.get_registered_model(model_name)
    except Exception as error:
        if _is_missing(error):
            return None
        raise
    version = model.aliases.get(alias)
    return None if version is None else str(version)


def _version(client: Any, model_name: str, version: str) -> Any:
    try:
        return client.get_model_version(model_name, version)
    except Exception as error:
        if _is_missing(error):
            raise PromotionRefused(f"version {version} of {model_name} does not exist") from error
        raise


def _utc(value: Any) -> pd.Timestamp:
    stamp = pd.Timestamp(value)
    return stamp.tz_localize("UTC") if stamp.tzinfo is None else stamp.tz_convert("UTC")


def _spec_of(column: str) -> str:
    return column.split("__", 1)[0]


def _feature_versions(tag: str) -> dict[str, str]:
    pairs = (item.partition(":") for item in tag.split(",") if item)
    return {name: version for name, _, version in pairs}


def _score(pipeline: Any, columns: list[str], rows: pd.DataFrame, label_column: str) -> float:
    values = rows[columns]
    if values.isna().any().any():
        raise PromotionRefused("the test rows have missing feature values; they are never imputed")
    labels = rows[label_column].astype(int).to_numpy()
    probabilities = pipeline.predict_proba(values.astype(float))[:, 1]
    return float(log_loss(labels, probabilities, labels=[0, 1]))


def _load(load: PipelineLoader, model_name: str, version: str) -> Any:
    try:
        return load(model_name, version)
    except Exception as error:  # a registry, a store and a deserializer raise their own types
        raise PromotionRefused(
            f"the model of version {version} cannot be loaded: {type(error).__name__}: {error}"
        ) from error


def _compare(
    client: Any,
    model_name: str,
    new_version: str,
    champion: str,
    load: PipelineLoader,
    prepare: DatasetPreparer,
) -> tuple[float, float, int]:
    """Both log losses on the test rows of the new version, or a refusal with its reason."""
    new_run = client.get_run(_version(client, model_name, new_version).run_id)
    old_run = client.get_run(_version(client, model_name, champion).run_id)
    new_params, new_tags = new_run.data.params, new_run.data.tags
    old_params, old_tags = old_run.data.params, old_run.data.tags

    dataset = new_params.get("dataset")
    if not dataset or not Path(dataset).is_dir():
        raise PromotionRefused(f"the dataset of version {new_version} is gone: {dataset}")
    try:
        prepared = prepare(Path(dataset))
    except (OSError, KeyError, ValueError) as error:
        raise PromotionRefused(
            f"the dataset of version {new_version} cannot be read: {type(error).__name__}: {error}"
        ) from error
    if prepared.lineage.get("dataset.manifest_sha256") != new_tags.get("dataset.manifest_sha256"):
        raise PromotionRefused(
            f"the manifest hash of the dataset is not the tag of the run of version {new_version}"
        )
    if old_tags.get("dataset.label") != new_tags.get("dataset.label"):
        raise PromotionRefused(
            f"the label of the champion ({old_tags.get('dataset.label')}) is not the label of "
            f"version {new_version} ({new_tags.get('dataset.label')})"
        )
    split = split_by_time(
        prepared.frame,
        observable_column=prepared.observable_column,
        test_days=int(new_params["test_days"]),
    )
    old_start = old_params.get("test_start")
    if old_start is None:
        raise PromotionRefused(f"the run of the champion (version {champion}) has no test_start")
    if _utc(old_start) > _utc(split.test_start):
        raise PromotionRefused(
            f"the champion has a later test_start ({old_start}) than version {new_version} "
            f"({split.test_start.isoformat()}) and may have trained on its test period"
        )
    old_columns = old_params["features"].split(",")
    new_columns = new_params["features"].split(",")
    absent = [column for column in old_columns if column not in split.test.columns]
    if absent:
        raise PromotionRefused(
            f"a feature column of the champion is missing in the dataset: {absent}"
        )
    old_versions = _feature_versions(old_tags.get("dataset.features", ""))
    new_versions = _feature_versions(new_tags.get("dataset.features", ""))
    changed = sorted(
        {
            _spec_of(column)
            for column in old_columns
            if old_versions.get(_spec_of(column)) != new_versions.get(_spec_of(column))
        }
    )
    if changed:
        raise PromotionRefused(f"the champion uses another version of the feature spec: {changed}")
    if split.test[prepared.label_column].astype(int).nunique() < 2:
        raise PromotionRefused("the test rows have one class only; a log loss says nothing")

    label = prepared.label_column
    new_model = _load(load, model_name, new_version)
    old_model = _load(load, model_name, champion)
    new_loss = _score(new_model, new_columns, split.test, label)
    old_loss = _score(old_model, old_columns, split.test, label)
    return new_loss, old_loss, len(split.test)


def promote(
    client: Any,
    model_name: str,
    *,
    version: str | None = None,
    load: PipelineLoader = load_pipeline,
    prepare: DatasetPreparer = prepare_dataset,
) -> Promotion:
    """Make a version the champion if it beats the current champion on the same test rows."""
    if version is None:
        version = alias_version(client, model_name, CANDIDATE_ALIAS)
        if version is None:
            raise PromotionRefused("no version is named and there is no candidate")
    _version(client, model_name, version)
    champion = alias_version(client, model_name, CHAMPION_ALIAS)
    if champion == version:
        raise PromotionRefused(f"version {version} is already the champion")
    if champion is None:
        client.set_registered_model_alias(model_name, CHAMPION_ALIAS, version)
        return Promotion(version=version, previous=None)
    new_loss, old_loss, rows = _compare(client, model_name, version, champion, load, prepare)
    if not new_loss < old_loss:
        raise PromotionRefused(
            f"the log loss of version {version} ({new_loss:.4f}) is not lower than that of the "
            f"champion, version {champion} ({old_loss:.4f}), on {rows} test rows"
        )
    client.set_registered_model_alias(model_name, PREVIOUS_ALIAS, champion)
    client.set_registered_model_alias(model_name, CHAMPION_ALIAS, version)
    return Promotion(version, champion, new_loss, old_loss, rows)


def rollback(client: Any, model_name: str) -> str:
    """Move the champion back to the previous version and remove the previous alias."""
    previous = alias_version(client, model_name, PREVIOUS_ALIAS)
    if previous is None:
        raise PromotionRefused("there is no previous version to roll back to")
    champion = alias_version(client, model_name, CHAMPION_ALIAS)
    if champion == previous:
        raise PromotionRefused(f"previous and champion are the same version ({previous})")
    _version(client, model_name, previous)
    client.set_registered_model_alias(model_name, CHAMPION_ALIAS, previous)
    client.delete_registered_model_alias(model_name, PREVIOUS_ALIAS)
    return previous


def _client(tracking_uri: str, directory: str) -> Any:
    import mlflow
    from mlflow import MlflowClient

    uri = tracking_uri or mlflow_locations(Path(directory))[0]
    mlflow.set_tracking_uri(uri)
    return MlflowClient(tracking_uri=uri)


def _describe(result: Promotion, model_name: str) -> str:
    text = f"the champion of {model_name} is now version {result.version}"
    if result.previous is not None:
        text += f" (previous: version {result.previous})"
    if result.new_log_loss is not None:
        text += (
            f"; log loss {result.new_log_loss:.4f} against {result.champion_log_loss:.4f} "
            f"on {result.test_rows} test rows"
        )
    return text


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--mlflow-dir", default="mlflow", help="Directory of MLflow.")
    parser.add_argument("--tracking-uri", default="", help="Address of an MLflow server instead.")
    parser.add_argument("--model-name", default=DEFAULT_MODEL_NAME, help="Name in the registry.")
    commands = parser.add_subparsers(dest="command", required=True)
    promote_parser = commands.add_parser("promote", help="Make a version the champion.")
    promote_parser.add_argument("--version", default=None, help="Default: the candidate.")
    commands.add_parser("rollback", help="Move the champion back to the previous version.")
    args = parser.parse_args(argv)

    client = _client(args.tracking_uri, args.mlflow_dir)
    try:
        if args.command == "promote":
            result = promote(client, args.model_name, version=args.version)
            print(_describe(result, args.model_name))
        else:
            version = rollback(client, args.model_name)
            print(f"the champion of {args.model_name} is back on version {version}")
    except PromotionRefused as refusal:
        print(f"refused: {refusal}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
