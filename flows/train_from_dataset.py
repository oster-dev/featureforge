"""Train, evaluate and register a model from a FeatureForge training dataset (ADR-018).

    python flows/train_from_dataset.py run --dataset /path/to/dataset

Every step calls a function of featureforge.ml, so the flow holds no logic of its own.
"""

from pathlib import Path

from metaflow import FlowSpec, Parameter, step

from featureforge.ml.columns import label_columns
from featureforge.ml.lineage import manifest_lineage
from featureforge.ml.registry import track_run
from featureforge.ml.splitting import split_by_time
from featureforge.ml.training import evaluate, published_rows, train_model
from featureforge.spec.training_loader import load_training_dataset


class TrainFromDatasetFlow(FlowSpec):
    dataset = Parameter("dataset", required=True, help="Directory of a training dataset.")
    test_days = Parameter("test-days", default=7, type=int, help="Length of the test period.")
    seed = Parameter("seed", default=0, type=int, help="Seed of the model.")
    mlflow_dir = Parameter("mlflow-dir", default="mlflow", help="Directory of MLflow.")
    tracking_uri = Parameter(
        "tracking-uri", default="", help="Address of an MLflow server instead of a directory."
    )
    experiment = Parameter("experiment", default="completed-within-7d", help="MLflow experiment.")
    model_name = Parameter(
        "model-name", default="completed_within_7d_classifier", help="Name in the registry."
    )

    @step
    def start(self):
        path = Path(self.dataset)
        loaded = load_training_dataset(path)
        self.label_column, self.observable_column = label_columns(loaded.frame)
        self.lineage = manifest_lineage(path)
        self.frame = published_rows(loaded.frame)
        self.unpublished_rows = len(loaded.frame) - len(self.frame)
        self.next(self.split)

    @step
    def split(self):
        result = split_by_time(
            self.frame, observable_column=self.observable_column, test_days=self.test_days
        )
        self.train_frame = result.train
        self.test_frame = result.test
        self.excluded_frame = result.excluded
        self.test_start = result.test_start.isoformat()
        self.next(self.fit)

    @step
    def fit(self):
        self.model = train_model(self.train_frame, self.label_column, self.seed)
        self.next(self.score)

    @step
    def score(self):
        self.metrics = evaluate(self.model, self.test_frame)
        self.next(self.register)

    @step
    def register(self):
        columns = list(self.model.feature_columns)
        self.result = track_run(
            directory=None if self.tracking_uri else Path(self.mlflow_dir),
            tracking_uri=self.tracking_uri or None,
            experiment=self.experiment,
            model_name=self.model_name,
            model=self.model,
            metrics=self.metrics,
            split_sizes={
                "train_rows": len(self.train_frame),
                "test_rows": len(self.test_frame),
                "excluded_rows": len(self.excluded_frame),
                "unpublished_rows": self.unpublished_rows,
            },
            params={
                "test_days": self.test_days,
                "seed": self.seed,
                "test_start": self.test_start,
                "features": ",".join(columns),
                "estimator": "standard_scaler+logistic_regression",
                "dataset": str(Path(self.dataset).resolve()),
            },
            lineage=self.lineage,
            example=self.train_frame[columns].head(5).astype(float),
        )
        self.next(self.end)

    @step
    def end(self):
        print(
            f"run {self.result.run_id}: registered={self.result.registered}, "
            f"version={self.result.model_version}"
        )


if __name__ == "__main__":
    TrainFromDatasetFlow()
