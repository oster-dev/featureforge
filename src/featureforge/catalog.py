"""A read-only catalog over the feature specs and the label specs (ADR-023)."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any

import yaml

from featureforge.spec.label_loader import load_label_spec
from featureforge.spec.loader import load_spec


@dataclass(frozen=True)
class CatalogEntry:
    kind: str
    name: str
    version: int
    owner: str
    description: str
    entity: tuple[str, ...]
    source: str
    path: str
    online_store: str | None = None
    offline_table: str | None = None
    freshness_slo: str | None = None
    horizon: str | None = None


def _duration(value: timedelta) -> str:
    seconds = int(value.total_seconds())
    for unit, size in (("d", 86400), ("h", 3600), ("m", 60)):
        if seconds and seconds % size == 0:
            return f"{seconds // size}{unit}"
    return f"{seconds}s"


def _entity(value: str | list[str]) -> tuple[str, ...]:
    return (value,) if isinstance(value, str) else tuple(value)


def _load_feature(path: Path) -> CatalogEntry:
    spec = load_spec(path)
    return CatalogEntry(
        kind="feature",
        name=spec.name,
        version=spec.version,
        owner=spec.owner,
        description=spec.description,
        entity=_entity(spec.entity),
        source=spec.source,
        path=str(path),
        online_store=spec.online.store,
        offline_table=spec.offline.table,
        freshness_slo=_duration(spec.freshness_slo),
    )


def _load_label(path: Path) -> CatalogEntry:
    spec = load_label_spec(path)
    return CatalogEntry(
        kind="label",
        name=spec.name,
        version=spec.version,
        owner=spec.owner,
        description=spec.description,
        entity=_entity(spec.entity),
        source=spec.source,
        path=str(path),
        horizon=_duration(spec.horizon),
    )


def build_catalog(
    spec_paths: list[Path], label_paths: list[Path]
) -> tuple[list[CatalogEntry], list[str]]:
    """Load every file. Return the entries and one message per file that failed."""
    loaders: list[tuple[Path, Callable[[Path], CatalogEntry]]] = [
        *((path, _load_feature) for path in spec_paths),
        *((path, _load_label) for path in label_paths),
    ]
    entries: list[CatalogEntry] = []
    errors: list[str] = []
    seen: dict[str, str] = {}
    for path, load in loaders:
        try:
            entry = load(path)
        except (ValueError, OSError, yaml.YAMLError) as exc:
            lines = str(exc).splitlines() or [type(exc).__name__]
            errors.append(f"{path}: {lines[0]}")
            continue
        if entry.name in seen:
            errors.append(f"{path}: the name {entry.name!r} appears in {seen[entry.name]} too")
            continue
        seen[entry.name] = str(path)
        entries.append(entry)
    return sorted(entries, key=lambda entry: (entry.kind, entry.name)), errors


def describe_entry(entry: CatalogEntry, entries: list[CatalogEntry]) -> dict[str, Any]:
    """The fields of an entry and the lineage that the specs state."""
    edges = [f"{entry.source} -> {entry.name}"]
    if entry.kind == "feature":
        edges.append(f"{entry.name} -> online:{entry.online_store}")
        edges.append(f"{entry.name} -> offline:{entry.offline_table}")
    same = [
        other.name
        for other in entries
        if other.name != entry.name
        and other.source == entry.source
        and other.entity == entry.entity
    ]
    return {**asdict(entry), "lineage": {"edges": edges, "same_source_and_entity": same}}
