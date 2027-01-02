"""The rows of a training dataset that the flow and the promotion both use (ADR-018)."""

from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from featureforge.ml.columns import label_columns
from featureforge.ml.lineage import manifest_lineage
from featureforge.ml.training import published_rows
from featureforge.spec.training_loader import load_training_dataset


@dataclass(frozen=True)
class PreparedDataset:
    frame: pd.DataFrame
    label_column: str
    observable_column: str
    lineage: dict[str, str]
    unpublished_rows: int


def prepare_dataset(path: Path) -> PreparedDataset:
    """Load a dataset, keep the rows that serving could answer, and name its tags."""
    loaded = load_training_dataset(path)
    label_column, observable_column = label_columns(loaded.frame)
    frame = published_rows(loaded.frame)
    return PreparedDataset(
        frame=frame,
        label_column=label_column,
        observable_column=observable_column,
        lineage=manifest_lineage(path),
        unpublished_rows=len(loaded.frame) - len(frame),
    )
