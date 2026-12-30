"""Failure simulation: an invalid feature partition must never reach the online store."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest

from featureforge.feature_quality import FEATURE_VIEW_SPECS
from featureforge.materialization import (
    MaterializationBlockedError,
    materialize,
    materialize_incremental,
)

END = datetime(2026, 3, 13, tzinfo=UTC)


def _write_offline_store(root: Path, *, play_count: int) -> None:
    """One partition per feature view. All values are valid except a chosen play_count."""
    for view, spec in FEATURE_VIEW_SPECS.items():
        row: dict[str, object] = {name: 0 for name in spec["required_columns"]}
        row[spec["entity_column"]] = "entity_1"
        row["observation_time"] = pd.Timestamp("2026-03-12", tz="UTC")
        row["window_days"] = 7
        if view == "user_engagement_features":
            row["play_count"] = play_count
        partition = root / view / "observation_date=2026-03-12"
        partition.mkdir(parents=True)
        pd.DataFrame([row]).to_parquet(partition / "features.parquet")


def _run(mode: str, tmp_path: Path) -> None:
    common = {"repo_path": tmp_path / "repo", "manifest_output_dir": tmp_path / "manifests"}
    if mode == "full":
        materialize(start_time=END - timedelta(days=3), end_time=END, **common)
    else:
        materialize_incremental(end_time=END, **common)


@pytest.mark.parametrize("mode", ["full", "incremental"])
def test_invalid_partition_is_blocked_before_feast(
    mode: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    _write_offline_store(tmp_path / "output" / "offline_store", play_count=-1)

    with (
        patch("featureforge.materialization.FeatureStore") as feature_store,
        pytest.raises(MaterializationBlockedError) as blocked,
    ):
        _run(mode, tmp_path)

    feature_store.assert_not_called()
    assert blocked.value.failed_checks
    assert blocked.value.manifest_path.is_file()


@pytest.mark.parametrize("mode", ["full", "incremental"])
def test_valid_partitions_pass_the_gate(
    mode: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The control: without the bad value the same data reaches Feast."""
    monkeypatch.chdir(tmp_path)
    _write_offline_store(tmp_path / "output" / "offline_store", play_count=0)

    with patch("featureforge.materialization.FeatureStore") as feature_store:
        _run(mode, tmp_path)

    feature_store.assert_called_once()
