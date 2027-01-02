"""Promotion and rollback move the champion alias by the rules of ADR-018 (decisions 16 to 23)."""

from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from featureforge.ml.prepare import PreparedDataset, prepare_dataset
from featureforge.ml.promotion import (
    CHAMPION_ALIAS,
    PREVIOUS_ALIAS,
    PromotionRefused,
    alias_version,
    promote,
    rollback,
)
from featureforge.ml.registry import CANDIDATE_ALIAS, mlflow_locations, track_run
from featureforge.ml.training import evaluate, train_model

MODEL = "toy_model"
LABEL = "label__y"
OBSERVABLE = "label__y__observable_at"
COLUMNS = "demo__plays,demo__skips"
DATASET = Path(__file__).parent


def toy_frame() -> pd.DataFrame:
    rng = np.random.default_rng(0)
    rows = 480
    plays = rng.poisson(3, rows)
    times = pd.Timestamp("2026-12-01") + pd.to_timedelta(np.arange(rows), unit="h")
    return pd.DataFrame(
        {
            "observation_time": times,
            "demo__plays": plays,
            "demo__skips": rng.poisson(1, rows),
            LABEL: plays + rng.normal(0, 0.8, rows) > 3,
            OBSERVABLE: times,
        }
    )


@pytest.fixture(scope="module")
def frame():
    return toy_frame()


@pytest.fixture(scope="module")
def good_model(frame):
    return train_model(frame.iloc[:360], LABEL).pipeline


@pytest.fixture(scope="module")
def weak_model(frame):
    shuffled = frame.iloc[:360].copy()
    shuffled[LABEL] = np.random.default_rng(1).permutation(shuffled[LABEL].to_numpy())
    return train_model(shuffled, LABEL).pipeline


@pytest.fixture
def prepared(frame):
    return PreparedDataset(
        frame=frame,
        label_column=LABEL,
        observable_column=OBSERVABLE,
        lineage={"dataset.manifest_sha256": "abc"},
        unpublished_rows=0,
    )


class FakeClient:
    def __init__(self):
        self.aliases = {}
        self.versions = {}
        self.runs = {}
        self.writes = []
        self.fail_after = None

    def get_registered_model(self, name):
        aliases = {
            alias: version for (model, alias), version in self.aliases.items() if model == name
        }
        return SimpleNamespace(aliases=aliases)

    def get_model_version(self, name, version):
        try:
            return self.versions[version]
        except KeyError:
            raise LookupError(version) from None

    def get_run(self, run_id):
        return self.runs[run_id]

    def _write(self, action):
        if self.fail_after is not None and len(self.writes) >= self.fail_after:
            raise RuntimeError("stopped")
        self.writes.append(action)

    def set_registered_model_alias(self, name, alias, version):
        self._write(("set", alias, version))
        self.aliases[(name, alias)] = version

    def delete_registered_model_alias(self, name, alias):
        self._write(("delete", alias))
        self.aliases.pop((name, alias))


def add_version(client, version, **overrides):
    settings = {
        "test_start": "2026-12-10T00:00:00",
        "label": "y:1",
        "features": "demo:1",
        "columns": COLUMNS,
        "manifest": "abc",
        "dataset": str(DATASET),
        **overrides,
    }
    params = {
        "test_days": "5",
        "features": settings["columns"],
        "dataset": settings["dataset"],
    }
    if settings["test_start"] is not None:
        params["test_start"] = settings["test_start"]
    tags = {
        "dataset.manifest_sha256": settings["manifest"],
        "dataset.label": settings["label"],
        "dataset.features": settings["features"],
    }
    client.versions[version] = SimpleNamespace(version=version, run_id=f"run-{version}")
    client.runs[f"run-{version}"] = SimpleNamespace(data=SimpleNamespace(params=params, tags=tags))


def build(weak, good, champion=None, new=None):
    client = FakeClient()
    add_version(client, "1", **(champion or {}))
    add_version(client, "2", **(new or {}))
    client.aliases[(MODEL, CHAMPION_ALIAS)] = "1"
    client.aliases[(MODEL, CANDIDATE_ALIAS)] = "2"
    return client, {"1": weak, "2": good}


def do_promote(client, pipelines, prepared, version=None):
    return promote(
        client,
        MODEL,
        version=version,
        load=lambda name, number: pipelines[number],
        prepare=lambda path: prepared,
    )


def aliases(client):
    return {alias: version for (name, alias), version in client.aliases.items() if name == MODEL}


def test_the_first_promotion_sets_the_champion_and_compares_nothing():
    client = FakeClient()
    add_version(client, "1")
    client.aliases[(MODEL, CANDIDATE_ALIAS)] = "1"

    result = promote(client, MODEL, prepare=lambda path: pytest.fail("nothing is compared"))

    assert result.version == "1"
    assert result.previous is None
    assert aliases(client) == {CANDIDATE_ALIAS: "1", CHAMPION_ALIAS: "1"}


def test_a_better_candidate_becomes_the_champion_and_the_old_one_the_previous(
    weak_model, good_model, prepared
):
    client, pipelines = build(weak_model, good_model)

    result = do_promote(client, pipelines, prepared)

    assert aliases(client)[CHAMPION_ALIAS] == "2"
    assert aliases(client)[PREVIOUS_ALIAS] == "1"
    assert result.new_log_loss < result.champion_log_loss
    assert result.test_rows == 120


def test_an_equal_log_loss_is_not_enough(good_model, prepared):
    client, pipelines = build(good_model, good_model)

    with pytest.raises(PromotionRefused, match="is not lower"):
        do_promote(client, pipelines, prepared)

    assert client.writes == []


def test_a_worse_candidate_is_refused_and_nothing_is_written(weak_model, good_model, prepared):
    client, pipelines = build(good_model, weak_model)

    with pytest.raises(PromotionRefused, match="is not lower"):
        do_promote(client, pipelines, prepared)

    assert client.writes == []
    assert aliases(client)[CHAMPION_ALIAS] == "1"


@pytest.mark.parametrize(
    ("champion", "new", "reason"),
    [
        ({"label": "y:2"}, {}, "label"),
        ({"features": "demo:2"}, {}, "another version"),
        ({"columns": "demo__plays,demo__gone"}, {}, "column of the champion is missing"),
        ({"test_start": "2026-12-18T00:00:00"}, {}, "later test_start"),
        ({"test_start": None}, {}, "no test_start"),
        ({}, {"manifest": "other"}, "manifest hash"),
        ({}, {"dataset": "/nonexistent/dataset"}, "is gone"),
    ],
    ids=[
        "label",
        "feature-version",
        "missing-column",
        "later-test-start",
        "no-test-start",
        "manifest",
        "dataset-gone",
    ],
)
def test_the_comparison_refuses_with_its_reason(
    weak_model, good_model, prepared, champion, new, reason
):
    client, pipelines = build(weak_model, good_model, champion, new)

    with pytest.raises(PromotionRefused, match=reason):
        do_promote(client, pipelines, prepared)

    assert client.writes == []


def test_a_dataset_that_cannot_be_read_is_refused(weak_model, good_model, tmp_path):
    client, pipelines = build(weak_model, good_model, new={"dataset": str(tmp_path)})

    with pytest.raises(PromotionRefused, match="cannot be read"):
        promote(
            client,
            MODEL,
            load=lambda name, number: pipelines[number],
            prepare=prepare_dataset,
        )

    assert client.writes == []


def test_a_model_that_cannot_be_loaded_is_refused(weak_model, good_model, prepared):
    client, _ = build(weak_model, good_model)

    def load(name, version):
        raise OSError("artifact is missing")

    with pytest.raises(PromotionRefused, match="cannot be loaded: OSError"):
        promote(client, MODEL, load=load, prepare=lambda path: prepared)

    assert client.writes == []


@pytest.mark.parametrize("start", ["2026-12-16T00:00:00", "2026-12-16T00:00:00+00:00"])
def test_an_equal_test_start_is_allowed(weak_model, good_model, prepared, start):
    client, pipelines = build(weak_model, good_model, {"test_start": start})

    assert do_promote(client, pipelines, prepared).version == "2"


def test_a_missing_version_and_the_current_champion_are_refused(weak_model, good_model, prepared):
    client, pipelines = build(weak_model, good_model)

    with pytest.raises(PromotionRefused, match="does not exist"):
        do_promote(client, pipelines, prepared, version="9")
    with pytest.raises(PromotionRefused, match="already the champion"):
        do_promote(client, pipelines, prepared, version="1")


def test_without_a_version_and_without_a_candidate_nothing_is_promoted():
    with pytest.raises(PromotionRefused, match="no candidate"):
        promote(FakeClient(), MODEL)


def test_a_rollback_moves_the_champion_back_and_a_second_one_fails(
    weak_model, good_model, prepared
):
    client, pipelines = build(weak_model, good_model)
    do_promote(client, pipelines, prepared)

    assert rollback(client, MODEL) == "1"

    assert aliases(client)[CHAMPION_ALIAS] == "1"
    assert PREVIOUS_ALIAS not in aliases(client)
    with pytest.raises(PromotionRefused, match="no previous"):
        rollback(client, MODEL)


def test_a_rollback_is_refused_if_the_previous_version_is_gone(weak_model, good_model, prepared):
    client, pipelines = build(weak_model, good_model)
    do_promote(client, pipelines, prepared)
    del client.versions["1"]

    with pytest.raises(PromotionRefused, match="does not exist"):
        rollback(client, MODEL)


def test_a_stop_between_the_writes_of_a_promotion_is_recognized_and_repaired(
    weak_model, good_model, prepared
):
    client, pipelines = build(weak_model, good_model)
    client.fail_after = 1

    with pytest.raises(RuntimeError, match="stopped"):
        do_promote(client, pipelines, prepared)

    assert aliases(client)[CHAMPION_ALIAS] == "1"
    assert aliases(client)[PREVIOUS_ALIAS] == "1"
    client.fail_after = None
    with pytest.raises(PromotionRefused, match="same version"):
        rollback(client, MODEL)
    do_promote(client, pipelines, prepared)
    assert aliases(client)[CHAMPION_ALIAS] == "2"
    assert aliases(client)[PREVIOUS_ALIAS] == "1"


def test_a_stop_between_the_writes_of_a_rollback_is_recognized(weak_model, good_model, prepared):
    client, pipelines = build(weak_model, good_model)
    do_promote(client, pipelines, prepared)
    client.fail_after = len(client.writes) + 1

    with pytest.raises(RuntimeError, match="stopped"):
        rollback(client, MODEL)

    assert aliases(client)[CHAMPION_ALIAS] == "1"
    assert aliases(client)[PREVIOUS_ALIAS] == "1"
    client.fail_after = None
    with pytest.raises(PromotionRefused, match="same version"):
        rollback(client, MODEL)


def test_the_first_promotion_and_a_refused_rollback_work_on_a_real_registry(tmp_path, frame):
    pytest.importorskip("mlflow")
    from mlflow import MlflowClient

    train, test = frame.iloc[:360], frame.iloc[360:]
    model = train_model(train, LABEL)
    result = track_run(
        directory=tmp_path,
        experiment="toy",
        model_name=MODEL,
        model=model,
        metrics=evaluate(model, test),
        split_sizes={"train_rows": 360},
        params={},
        lineage={},
        example=train[list(model.feature_columns)].head(5).astype(float),
    )
    assert result.registered
    client = MlflowClient(tracking_uri=mlflow_locations(tmp_path)[0])

    assert alias_version(client, MODEL, CHAMPION_ALIAS) is None
    assert promote(client, MODEL).version == "1"
    assert alias_version(client, MODEL, CHAMPION_ALIAS) == "1"
    assert alias_version(client, MODEL, PREVIOUS_ALIAS) is None
    with pytest.raises(PromotionRefused, match="no previous"):
        rollback(client, MODEL)
    with pytest.raises(PromotionRefused, match="does not exist"):
        promote(client, MODEL, version="9")

    # A second version and a previous alias set by hand, so that the rollback writes.
    source = client.get_model_version(MODEL, "1").source
    client.create_model_version(MODEL, source, run_id=result.run_id)
    client.set_registered_model_alias(MODEL, PREVIOUS_ALIAS, "1")
    client.set_registered_model_alias(MODEL, CHAMPION_ALIAS, "2")
    assert rollback(client, MODEL) == "1"
    assert alias_version(client, MODEL, CHAMPION_ALIAS) == "1"
    assert alias_version(client, MODEL, PREVIOUS_ALIAS) is None
