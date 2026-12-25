"""Where the streaming wrappers look for their feature specs."""

from __future__ import annotations

import os
from pathlib import Path

SPECS_DIR_ENV = "FEATUREFORGE_SPECS_DIR"


def resolve_spec_path(default: Path) -> Path:
    """Return the spec file to load.

    Without FEATUREFORGE_SPECS_DIR this is the default path inside the repository
    checkout. With it, the file of the same name is read from that directory.
    """
    override = os.environ.get(SPECS_DIR_ENV)
    path = Path(override) / default.name if override else default
    if not path.is_file():
        raise FileNotFoundError(
            f"The spec {default.name} was not found at {path}. "
            f"Set {SPECS_DIR_ENV} to the directory that holds the feature specs."
        )
    return path
