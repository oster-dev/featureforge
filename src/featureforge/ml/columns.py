"""Find the label columns of a training dataset (ADR-018)."""

import pandas as pd

LABEL_PREFIX = "label__"
OBSERVABLE_SUFFIX = "__observable_at"


def label_columns(frame: pd.DataFrame) -> tuple[str, str]:
    """The one label column and the column with the time its label becomes known."""
    labels = [
        name
        for name in frame.columns
        if name.startswith(LABEL_PREFIX) and not name.endswith(OBSERVABLE_SUFFIX)
    ]
    observable = [
        name
        for name in frame.columns
        if name.startswith(LABEL_PREFIX) and name.endswith(OBSERVABLE_SUFFIX)
    ]
    if len(labels) != 1 or observable != [labels[0] + OBSERVABLE_SUFFIX]:
        raise ValueError(
            "the dataset needs exactly one label column and its observable_at column, "
            f"found labels {labels} and observable columns {observable}"
        )
    return labels[0], observable[0]
