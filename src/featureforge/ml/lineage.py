"""Tags that trace a model back to the manifest of its training dataset (ADR-018)."""

import hashlib
import json
from pathlib import Path

from featureforge.spec.training_loader import MANIFEST_NAME, read_manifest

SNAPSHOT_KEYS = ("history", "events")


def manifest_lineage(dataset: Path) -> dict[str, str]:
    """Flat string tags: the hash of the manifest file, the versions, the counts, the snapshots."""
    manifest = read_manifest(dataset)
    digest = hashlib.sha256((dataset / MANIFEST_NAME).read_bytes()).hexdigest()
    label = manifest["label"]
    tags = {
        "dataset.manifest_sha256": digest,
        "dataset.mode": str(manifest["mode"]),
        "dataset.data_end": str(manifest["data_end"]),
        "dataset.features": ",".join(
            f"{feature['name']}:{feature['version']}" for feature in manifest["features"]
        ),
        "dataset.label": f"{label['name']}:{label['version']}",
        "dataset.rows": str(manifest["rows"]),
        "dataset.observations": str(manifest["observations"]),
        "dataset.excluded_incomplete": str(manifest["excluded_incomplete"]),
        "dataset.excluded_before_history": str(manifest["excluded_before_history"]),
    }
    for key in SNAPSHOT_KEYS:
        if key in manifest:
            tags[f"dataset.{key}"] = json.dumps(
                manifest[key], sort_keys=True, separators=(",", ":")
            )
    return tags
