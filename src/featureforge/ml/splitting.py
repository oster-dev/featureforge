"""Split a training dataset by time so that no training label leaks (ADR-018)."""

from dataclasses import dataclass
from datetime import timedelta

import pandas as pd


@dataclass(frozen=True)
class TimeSplit:
    """Training rows, test rows and the rows that are neither.

    The excluded rows were observed before the test period, but their label is only known
    after it starts. Training on them would use a label from the test period.
    """

    train: pd.DataFrame
    test: pd.DataFrame
    excluded: pd.DataFrame
    test_start: pd.Timestamp


def split_by_time(
    frame: pd.DataFrame,
    *,
    observable_column: str,
    test_days: int,
    observation_column: str = "observation_time",
) -> TimeSplit:
    """The last `test_days` UTC days are the test period.

    A training row was observed before the test period and its label was known by its start.
    """
    if test_days < 1:
        raise ValueError("test_days must be at least 1")
    if frame.empty:
        raise ValueError("the dataset has no rows")
    observed = frame[observation_column]
    test_start = pd.Timestamp(observed.max()).normalize() - timedelta(days=test_days - 1)
    in_test = observed >= test_start
    known = frame[observable_column] <= test_start
    train = frame[~in_test & known].reset_index(drop=True)
    if train.empty:
        raise ValueError("no training row has a label that was known when the test period starts")
    return TimeSplit(
        train=train,
        test=frame[in_test].reset_index(drop=True),
        excluded=frame[~in_test & ~known].reset_index(drop=True),
        test_start=test_start,
    )
