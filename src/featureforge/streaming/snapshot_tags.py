"""Tags that keep the snapshots a dataset reads (ADR-020).

A dataset tags the snapshots it reads before it is built, so that the expiry keeps them. The
command lists and removes these tags. It touches only tags named dataset-<12 hex>.
"""

from __future__ import annotations

import argparse
import contextlib
import re
import sys
import uuid
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from featureforge.streaming.history import open_catalog

TAG_PREFIX = "dataset-"
TAG_PATTERN = re.compile(rf"{TAG_PREFIX}[0-9a-f]{{12}}")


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


def dataset_tags(catalog: Any) -> list[tuple[str, str, int]]:
    """Return table, tag and snapshot id of every dataset tag in the catalog."""
    found: list[tuple[str, str, int]] = []
    for namespace in catalog.list_namespaces():
        for identifier in catalog.list_tables(namespace):
            table = catalog.load_table(identifier)
            for name, ref in table.refs().items():
                if ref.snapshot_ref_type.value == "tag" and TAG_PATTERN.fullmatch(name):
                    found.append((".".join(identifier), name, int(ref.snapshot_id)))
    return sorted(found)


def remove_dataset_tag(catalog: Any, tag: str, *, dry_run: bool = False) -> list[str]:
    """Remove the tag from every table that carries it. Return those tables."""
    if not TAG_PATTERN.fullmatch(tag):
        raise ValueError(f"not a dataset tag, expected {TAG_PREFIX}<12 hex>: {tag!r}")
    holders = [table for table, name, _ in dataset_tags(catalog) if name == tag]
    if not holders:
        raise ValueError(f"no table carries the tag {tag}")
    if not dry_run:
        untag_pins([catalog.load_table(table) for table in holders], tag)
    return holders


def parse_arguments(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m featureforge.streaming.snapshot_tags",
        description="List or remove the tags that keep the snapshots of datasets (ADR-020).",
    )
    parser.add_argument("command", choices=["list", "remove"])
    parser.add_argument("--root", type=Path, required=True, help="Warehouse root of the catalog.")
    parser.add_argument("--catalog-url", default=None, help="Catalog URL. Omit for the local one.")
    parser.add_argument("--tag", help="Tag to remove, as the manifest names it in pin_tag.")
    parser.add_argument("--dry-run", action="store_true", help="Name the tables, change nothing.")
    args = parser.parse_args(argv)
    if args.command == "remove" and args.tag is None:
        parser.error("remove needs --tag")
    return args


def main(argv: list[str] | None = None) -> None:
    args = parse_arguments(argv)
    catalog = open_catalog(args.root, args.catalog_url)
    try:
        if args.command == "list":
            for table, tag, snapshot_id in dataset_tags(catalog):
                print(f"{table}\t{tag}\t{snapshot_id}")
        else:
            verb = "would remove" if args.dry_run else "removed"
            for table in remove_dataset_tag(catalog, args.tag, dry_run=args.dry_run):
                print(f"{verb} {args.tag} from {table}")
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        raise SystemExit(1) from exc


if __name__ == "__main__":
    main()
