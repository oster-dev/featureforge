import re
from types import SimpleNamespace

import pytest

from featureforge.streaming.snapshot_tags import (
    dataset_tags,
    new_pin_tag,
    remove_dataset_tag,
    tag_pins,
    untag_pins,
)


class FakeOps:
    def __init__(self, table):
        self._table = table
        self._action = None

    def create_tag(self, snapshot_id, tag):
        self._action = ("create", snapshot_id, tag)
        return self

    def remove_tag(self, tag):
        self._action = ("remove", None, tag)
        return self

    def commit(self):
        kind, snapshot_id, tag = self._action
        if kind == "create":
            if self._table.fail:
                raise RuntimeError("commit failed")
            self._table.tags[tag] = snapshot_id
        else:
            del self._table.tags[tag]


class FakeTable:
    def __init__(self, fail=False):
        self.tags = {}
        self.fail = fail

    def refresh(self):
        pass

    def manage_snapshots(self):
        return FakeOps(self)


def test_the_tag_name_is_short_and_unique():
    first, second = new_pin_tag(), new_pin_tag()
    assert re.fullmatch(r"dataset-[0-9a-f]{12}", first)
    assert first != second


def test_every_pinned_snapshot_gets_the_tag():
    tables = [FakeTable(), FakeTable()]
    tag_pins([(tables[0], 11), (tables[1], 22)], "dataset-aaaaaaaaaaaa")
    assert [t.tags for t in tables] == [
        {"dataset-aaaaaaaaaaaa": 11},
        {"dataset-aaaaaaaaaaaa": 22},
    ]


def test_a_failure_leaves_no_tag_behind():
    good, bad = FakeTable(), FakeTable(fail=True)
    with pytest.raises(RuntimeError, match="commit failed"):
        tag_pins([(good, 1), (bad, 2)], "dataset-bbbbbbbbbbbb")
    assert good.tags == {}
    assert bad.tags == {}


def test_untag_removes_the_tag_from_every_table():
    tables = [FakeTable(), FakeTable()]
    tag_pins([(tables[0], 1), (tables[1], 2)], "dataset-cccccccccccc")
    untag_pins(tables, "dataset-cccccccccccc")
    assert [t.tags for t in tables] == [{}, {}]


class RefTable(FakeTable):
    def refs(self):
        refs = {
            "main": SimpleNamespace(
                snapshot_id=1, snapshot_ref_type=SimpleNamespace(value="branch")
            )
        }
        for name, snapshot_id in self.tags.items():
            refs[name] = SimpleNamespace(
                snapshot_id=snapshot_id, snapshot_ref_type=SimpleNamespace(value="tag")
            )
        return refs


class FakeCatalog:
    def __init__(self, tables):
        self._tables = tables

    def list_namespaces(self):
        return [("ns",)]

    def list_tables(self, namespace):
        return [(*namespace, name) for name in self._tables]

    def load_table(self, identifier):
        name = identifier if isinstance(identifier, str) else identifier[-1]
        return self._tables[name.split(".")[-1]]


def catalog_with_two_datasets():
    events, history = RefTable(), RefTable()
    tag_pins([(events, 5), (history, 7)], "dataset-aaaaaaaaaaaa")
    tag_pins([(events, 6)], "dataset-bbbbbbbbbbbb")
    events.tags["release-1"] = 5
    return FakeCatalog({"events": events, "history": history}), events, history


def test_the_list_names_only_dataset_tags():
    catalog, _, _ = catalog_with_two_datasets()
    assert dataset_tags(catalog) == [
        ("ns.events", "dataset-aaaaaaaaaaaa", 5),
        ("ns.events", "dataset-bbbbbbbbbbbb", 6),
        ("ns.history", "dataset-aaaaaaaaaaaa", 7),
    ]


def test_remove_takes_one_tag_from_every_table_and_keeps_the_others():
    catalog, events, history = catalog_with_two_datasets()
    holders = remove_dataset_tag(catalog, "dataset-aaaaaaaaaaaa")
    assert holders == ["ns.events", "ns.history"]
    assert events.tags == {"dataset-bbbbbbbbbbbb": 6, "release-1": 5}
    assert history.tags == {}


def test_a_dry_run_changes_nothing():
    catalog, events, history = catalog_with_two_datasets()
    assert remove_dataset_tag(catalog, "dataset-aaaaaaaaaaaa", dry_run=True) == [
        "ns.events",
        "ns.history",
    ]
    assert "dataset-aaaaaaaaaaaa" in events.tags
    assert "dataset-aaaaaaaaaaaa" in history.tags


@pytest.mark.parametrize("tag", ["release-1", "main", "dataset-xyz", "dataset-cccccccccccc"])
def test_remove_refuses_a_foreign_or_unknown_tag(tag):
    catalog, events, _ = catalog_with_two_datasets()
    with pytest.raises(ValueError):
        remove_dataset_tag(catalog, tag)
    assert "release-1" in events.tags
