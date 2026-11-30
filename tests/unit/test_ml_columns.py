"""The label columns of a dataset are found, and an ambiguous dataset is refused (ADR-018)."""

import pandas as pd
import pytest

from featureforge.ml.columns import label_columns


def frame_of(*names: str) -> pd.DataFrame:
    return pd.DataFrame({name: [1] for name in names})


def test_the_label_and_its_observable_column_are_found():
    frame = frame_of("user_id", "a__b", "label__x", "label__x__observable_at")

    assert label_columns(frame) == ("label__x", "label__x__observable_at")


@pytest.mark.parametrize(
    "names",
    [
        ("a__b", "label__x"),
        ("a__b", "label__x__observable_at"),
        ("label__x", "label__y", "label__x__observable_at", "label__y__observable_at"),
        ("label__x", "label__y__observable_at"),
        ("a__b",),
    ],
)
def test_a_dataset_without_exactly_one_label_is_refused(names):
    with pytest.raises(ValueError, match="exactly one label column"):
        label_columns(frame_of(*names))
