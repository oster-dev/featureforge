"""Tags that keep the snapshots a dataset reads (ADR-020)."""

from __future__ import annotations

import contextlib
import uuid
from collections.abc import Sequence
from typing import Any

TAG_PREFIX = "dataset-"


def new_pin_tag() -> str:
    """Return a tag name that no other dataset shares."""
    return f"{TAG_PREFIX}{uuid.uuid4().hex[:12]}"


def tag_pins(pins: Sequence[tuple[Any, int]], tag: str) -> None:
    """Tag every pinned snapshot, or none: a failure removes the tags set so far."""
    done: list[Any] = []
    try:
        for table, snapshot_id in pins:
            table.refresh()
            table.manage_snapshots().create_tag(snapshot_id, tag).commit()
            done.append(table)
    except Exception:
        for table in done:
            with contextlib.suppress(Exception):
                untag_pins([table], tag)
        raise


def untag_pins(tables: Sequence[Any], tag: str) -> None:
    """Remove the tag from every table."""
    for table in tables:
        table.refresh()
        table.manage_snapshots().remove_tag(tag).commit()
