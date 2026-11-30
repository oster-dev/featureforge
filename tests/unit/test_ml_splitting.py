"""The time split never trains on a label that is only known during the test period (ADR-018)."""

from datetime import timedelta

import numpy as np
import pandas as pd
import pytest

from featureforge.ml.splitting import split_by_time

OBSERVABLE = "label__x__observable_at"
HORIZON = timedelta(days=7)


def frame_of(observations: list[str]) -> pd.DataFrame:
    observed = pd.to_datetime(pd.Series(observations), utc=True)
    return pd.DataFrame(
        {
            "user_id": "user000001",
            "observation_time": observed,
            OBSERVABLE: observed + HORIZON,
            "label__x": True,
        }
    )


def stamps(frame: pd.DataFrame) -> list[str]:
    return sorted(frame["observation_time"].dt.strftime("%Y-%m-%dT%H:%M:%SZ"))


HAND = [f"2026-01-{day:02d}T12:00:00Z" for day in range(1, 11)] + ["2026-01-02T00:00:00Z"]


def test_the_hand_calculated_split():
    split = split_by_time(frame_of(HAND), observable_column=OBSERVABLE, test_days=2)

    assert split.test_start == pd.Timestamp("2026-01-09T00:00:00Z")
    assert stamps(split.train) == ["2026-01-01T12:00:00Z", "2026-01-02T00:00:00Z"]
    assert stamps(split.test) == ["2026-01-09T12:00:00Z", "2026-01-10T12:00:00Z"]
    assert stamps(split.excluded) == [f"2026-01-{day:02d}T12:00:00Z" for day in range(2, 9)]


def test_a_label_known_exactly_at_the_test_start_may_be_trained_on():
    split = split_by_time(frame_of(HAND), observable_column=OBSERVABLE, test_days=2)

    assert "2026-01-02T00:00:00Z" in stamps(split.train)


@pytest.mark.parametrize("seed", range(50))
def test_no_training_label_becomes_known_after_the_test_start(seed):
    rng = np.random.default_rng(seed)
    start = pd.Timestamp("2026-01-01T00:00:00Z")
    offsets = [0, 30 * 86_400, *rng.integers(0, 30 * 86_400, 60).tolist()]
    frame = frame_of([(start + timedelta(seconds=int(s))).isoformat() for s in offsets])
    split = split_by_time(frame, observable_column=OBSERVABLE, test_days=int(rng.integers(1, 11)))

    assert len(split.train) + len(split.test) + len(split.excluded) == len(frame)
    assert split.train[OBSERVABLE].max() <= split.test_start
    assert split.train["observation_time"].max() < split.test_start
    assert split.test["observation_time"].min() >= split.test_start
    assert (split.excluded["observation_time"] < split.test_start).all()
    assert (split.excluded[OBSERVABLE] > split.test_start).all()


def test_a_dataset_without_a_known_label_cannot_be_split():
    frame = frame_of(["2026-01-09T12:00:00Z", "2026-01-10T12:00:00Z"])

    with pytest.raises(ValueError, match="no training row"):
        split_by_time(frame, observable_column=OBSERVABLE, test_days=2)


def test_invalid_arguments_are_refused():
    frame = frame_of(HAND)

    with pytest.raises(ValueError, match="at least 1"):
        split_by_time(frame, observable_column=OBSERVABLE, test_days=0)
    with pytest.raises(ValueError, match="no rows"):
        split_by_time(frame.iloc[0:0], observable_column=OBSERVABLE, test_days=1)
