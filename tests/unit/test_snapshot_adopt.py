"""Tagging of a dataset that was built before the tags (ADR-020)."""

from pathlib import Path

import pytest

from featureforge.streaming.snapshot_tags import TAG_PATTERN, adopt_dataset, parse_arguments


class FakeManage:
    def __init__(self, table):
        self.table = table

    def create_tag(self, snapshot_id, tag):
        self.table.tags[tag] = snapshot_id
        return self

    def commit(self):
        return None


class FakeTable:
    def __init__(self, snapshots):
        self.snapshots = set(snapshots)
        self.tags = {}

    def refresh(self):
        return None

    def snapshot_by_id(self, snapshot_id):
        return object() if snapshot_id in self.snapshots else None

    def manage_snapshots(self):
        return FakeManage(self)


class FakeCatalog:
    def __init__(self, tables):
        self.tables = tables

    def list_namespaces(self):
        return sorted({tuple(name.split(".")[:-1]) for name in self.tables})

    def list_tables(self, namespace):
        return [
            tuple(name.split("."))
            for name in sorted(self.tables)
            if tuple(name.split(".")[:-1]) == namespace
        ]

    def load_table(self, identifier):
        return self.tables[identifier if isinstance(identifier, str) else ".".join(identifier)]

    def table_exists(self, name):
        return name in self.tables


def manifest(**fields):
    return {"manifest_version": 1, **fields}


def test_the_event_snapshot_of_the_manifest_gets_a_tag():
    events = FakeTable({7, 8})
    catalog = FakeCatalog({"facts.events": events})

    tag, pinned = adopt_dataset(
        catalog, manifest(events={"table": "facts.events", "snapshot_id": 7})
    )

    assert TAG_PATTERN.fullmatch(tag)
    assert events.tags == {tag: 7}
    assert pinned == [("facts.events", 7)]


def test_the_history_snapshots_are_found_in_the_table_that_holds_them():
    first, second = FakeTable({1, 2}), FakeTable({3})
    catalog = FakeCatalog({"features.a": first, "features.b": second})
    history = [{"feature": "a", "snapshot_id": 2}, {"feature": "b", "snapshot_id": 3}]

    tag, pinned = adopt_dataset(catalog, manifest(history=history))

    assert first.tags == {tag: 2}
    assert second.tags == {tag: 3}
    assert pinned == [("features.a", 2), ("features.b", 3)]


def test_the_dry_run_names_the_pins_and_sets_no_tag():
    events = FakeTable({7})
    catalog = FakeCatalog({"facts.events": events})

    tag, pinned = adopt_dataset(
        catalog, manifest(events={"table": "facts.events", "snapshot_id": 7}), dry_run=True
    )

    assert tag is None
    assert pinned == [("facts.events", 7)]
    assert events.tags == {}


def test_one_expired_snapshot_leaves_every_table_untagged():
    first, second = FakeTable({2}), FakeTable({3})
    catalog = FakeCatalog({"features.a": first, "features.b": second})
    history = [{"feature": "a", "snapshot_id": 2}, {"feature": "b", "snapshot_id": 99}]

    with pytest.raises(ValueError, match="no table holds the snapshot 99"):
        adopt_dataset(catalog, manifest(history=history))

    assert first.tags == {}
    assert second.tags == {}


def test_a_snapshot_that_two_tables_hold_is_refused():
    catalog = FakeCatalog({"features.a": FakeTable({5}), "features.b": FakeTable({5})})

    with pytest.raises(ValueError, match="more than one table"):
        adopt_dataset(catalog, manifest(history=[{"feature": "a", "snapshot_id": 5}]))


def test_an_expired_event_snapshot_is_refused():
    catalog = FakeCatalog({"facts.events": FakeTable({7})})

    with pytest.raises(ValueError, match="does not exist"):
        adopt_dataset(catalog, manifest(events={"table": "facts.events", "snapshot_id": 9}))


def test_a_missing_event_table_is_refused():
    with pytest.raises(ValueError, match="no table facts.events"):
        adopt_dataset(FakeCatalog({}), manifest(events={"table": "facts.events", "snapshot_id": 7}))


def test_a_dataset_that_has_a_tag_is_refused():
    events = FakeTable({7})
    catalog = FakeCatalog({"facts.events": events})
    pinned = manifest(
        events={"table": "facts.events", "snapshot_id": 7}, pin_tag="dataset-aaaaaaaaaaaa"
    )

    with pytest.raises(ValueError, match="already has the tag dataset-aaaaaaaaaaaa"):
        adopt_dataset(catalog, pinned)

    assert events.tags == {}


def test_a_manifest_that_pins_nothing_is_refused():
    with pytest.raises(ValueError, match="pins no snapshot"):
        adopt_dataset(FakeCatalog({}), manifest())


@pytest.mark.parametrize("content", [[], {}, {"events": {"table": "facts.events"}}])
def test_something_that_is_not_a_manifest_is_refused(content):
    with pytest.raises(ValueError):
        adopt_dataset(FakeCatalog({"facts.events": FakeTable({7})}), content)


def test_a_manifest_without_a_snapshot_id_is_refused():
    catalog = FakeCatalog({"facts.events": FakeTable({7})})

    with pytest.raises(ValueError, match="lacks a usable field"):
        adopt_dataset(catalog, manifest(events={"table": "facts.events"}))


def test_adopt_needs_a_manifest():
    with pytest.raises(SystemExit):
        parse_arguments(["adopt", "--root", "catalog"])
    arguments = parse_arguments(["adopt", "--root", "catalog", "--manifest", "m.json"])
    assert arguments.manifest == Path("m.json")
