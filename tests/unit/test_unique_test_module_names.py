"""Test modules have unique names, because pytest imports them by their file name."""

from collections import defaultdict
from pathlib import Path

TESTS = Path(__file__).resolve().parents[1]


def test_no_two_test_modules_share_a_file_name():
    found: dict[str, list[str]] = defaultdict(list)
    for path in TESTS.rglob("test_*.py"):
        found[path.name].append(path.relative_to(TESTS).as_posix())
    duplicates = {name: paths for name, paths in found.items() if len(paths) > 1}
    assert not duplicates, duplicates
