"""The lineage tags come from the manifest and change when the manifest changes (ADR-018)."""

import hashlib
import json

import pytest

from featureforge.ml.lineage import manifest_lineage
from featureforge.spec.training_loader import TrainingDatasetError

MANIFEST = {
    "manifest_version": 1,
    "mode": "event_time",
    "features": [
        {"name": "user_play_count_1h", "version": 1},
        {"name": "user_skip_rate_24h", "version": 2},
    ],
    "label": {"name": "completed_within_7d", "version": 1, "horizon_seconds": 604800},
    "data_end": "2026-01-31T00:00:00+00:00",
    "observations": 200,
    "rows": 190,
    "excluded_incomplete": 10,
    "excluded_before_history": 0,
    "columns": ["user_id"],
    "partitions": [],
}


def write(path, manifest):
    path.mkdir(exist_ok=True)
    (path / "_manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    return path


def test_the_tags_hold_the_hash_the_versions_and_the_counts(tmp_path):
    dataset = write(tmp_path / "dataset", MANIFEST)

    tags = manifest_lineage(dataset)

    assert tags == {
        "dataset.manifest_sha256": hashlib.sha256(
            (dataset / "_manifest.json").read_bytes()
        ).hexdigest(),
        "dataset.mode": "event_time",
        "dataset.data_end": "2026-01-31T00:00:00+00:00",
        "dataset.features": "user_play_count_1h:1,user_skip_rate_24h:2",
        "dataset.label": "completed_within_7d:1",
        "dataset.rows": "190",
        "dataset.observations": "200",
        "dataset.excluded_incomplete": "10",
        "dataset.excluded_before_history": "0",
    }


def test_the_hash_changes_with_the_manifest_and_a_feature_version_is_visible(tmp_path):
    first = manifest_lineage(write(tmp_path / "a", MANIFEST))
    changed = {**MANIFEST, "features": [{"name": "user_play_count_1h", "version": 2}]}
    second = manifest_lineage(write(tmp_path / "b", changed))

    assert first["dataset.manifest_sha256"] != second["dataset.manifest_sha256"]
    assert second["dataset.features"] == "user_play_count_1h:2"


def test_the_snapshots_of_a_manifest_become_a_compact_sorted_tag(tmp_path):
    history = [{"feature": "user_skip_rate_24h", "snapshot_id": 7}]
    tags = manifest_lineage(write(tmp_path / "a", {**MANIFEST, "history": history}))

    assert tags["dataset.history"] == '[{"feature":"user_skip_rate_24h","snapshot_id":7}]'
    assert "dataset.events" not in tags


def test_a_directory_without_a_manifest_is_refused(tmp_path):
    (tmp_path / "empty").mkdir()

    with pytest.raises(TrainingDatasetError, match="manifest"):
        manifest_lineage(tmp_path / "empty")
