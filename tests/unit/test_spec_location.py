from __future__ import annotations

import shutil
from collections.abc import Iterator
from pathlib import Path

import pytest

from featureforge.streaming import online_store, skip_rate_store
from featureforge.streaming.spec_location import SPECS_DIR_ENV, resolve_spec_path

SPECS = Path(__file__).resolve().parents[2] / "feature_repo" / "specs"
PLAY = "user_play_count_1h.yaml"
SKIP = "user_skip_rate_24h.yaml"


@pytest.fixture(autouse=True)
def clear_spec_caches() -> Iterator[None]:
    online_store.play_count_spec.cache_clear()
    skip_rate_store.skip_rate_spec.cache_clear()
    yield
    online_store.play_count_spec.cache_clear()
    skip_rate_store.skip_rate_spec.cache_clear()


def test_without_the_variable_the_checkout_path_is_used(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(SPECS_DIR_ENV, raising=False)
    assert resolve_spec_path(online_store.SPEC_PATH) == online_store.SPEC_PATH


def test_the_variable_moves_the_directory_and_keeps_the_file_name(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    shutil.copy(SPECS / PLAY, tmp_path)
    monkeypatch.setenv(SPECS_DIR_ENV, str(tmp_path))
    assert resolve_spec_path(online_store.SPEC_PATH) == tmp_path / PLAY


def test_both_wrappers_read_their_spec_from_the_variable(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    for name in (PLAY, SKIP):
        shutil.copy(SPECS / name, tmp_path)
    monkeypatch.setenv(SPECS_DIR_ENV, str(tmp_path))
    assert online_store.play_count_spec().name == "user_play_count_1h"
    assert skip_rate_store.skip_rate_spec().name == "user_skip_rate_24h"


def test_a_missing_spec_names_the_path_and_the_variable(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv(SPECS_DIR_ENV, str(tmp_path))
    with pytest.raises(FileNotFoundError) as error:
        online_store.play_count_spec()
    message = str(error.value)
    assert str(tmp_path / PLAY) in message
    assert SPECS_DIR_ENV in message
