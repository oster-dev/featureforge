import re

import pytest

from featureforge.streaming.snapshot_tags import new_pin_tag, tag_pins, untag_pins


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
