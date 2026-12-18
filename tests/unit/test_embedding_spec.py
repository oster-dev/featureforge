from pathlib import Path
from typing import Any

import pytest
import yaml
from pydantic import ValidationError

from featureforge.spec.embedding_model import EmbeddingSpec, load_embedding_spec

EMBEDDING_DIR = Path(__file__).resolve().parents[2] / "feature_repo" / "embeddings"

BASE: dict[str, Any] = {
    "kind": "embedding",
    "name": "user_embedding",
    "version": 1,
    "owner": "personalization-team",
    "description": "Latest taste vector of a user",
    "entity": "user_id",
    "source": "user-embeddings.validated.v1",
    "embedding": {"dim": 8, "dtype": "float32", "model": "two-tower", "model_version": "2026-12"},
    "lateness": {"allowed": "30m"},
    "dedupe": {"key": "event_id", "ttl": "24h"},
    "online": {"store": "redis", "ttl": "48h"},
    "offline": {"store": "iceberg", "table": "features.user_embedding"},
    "freshness_slo": "24h",
}


def spec_with(**overrides: object) -> EmbeddingSpec:
    return EmbeddingSpec.model_validate({**BASE, **overrides})


def test_every_example_loads():
    paths = sorted(EMBEDDING_DIR.glob("*.yaml"))
    assert paths
    for path in paths:
        assert load_embedding_spec(path).name == path.stem


def test_a_valid_spec_loads_from_a_file(tmp_path: Path):
    path = tmp_path / "spec.yaml"
    path.write_text(yaml.safe_dump(BASE), encoding="utf-8")
    assert load_embedding_spec(path).embedding.dim == 8


def test_a_file_that_is_not_a_mapping_is_rejected(tmp_path: Path):
    path = tmp_path / "spec.yaml"
    path.write_text("- a\n- b\n", encoding="utf-8")
    with pytest.raises(ValueError, match="must be a mapping"):
        load_embedding_spec(path)


@pytest.mark.parametrize("dim", [0, -1, 4097])
def test_a_dimension_out_of_range_is_rejected(dim: int):
    with pytest.raises(ValidationError):
        spec_with(embedding={**BASE["embedding"], "dim": dim})


def test_an_unknown_dtype_is_rejected():
    with pytest.raises(ValidationError):
        spec_with(embedding={**BASE["embedding"], "dtype": "float64"})


def test_a_model_version_is_required():
    embedding = {k: v for k, v in BASE["embedding"].items() if k != "model_version"}
    with pytest.raises(ValidationError):
        spec_with(embedding=embedding)


def test_another_kind_is_rejected():
    with pytest.raises(ValidationError):
        spec_with(kind="feature")


def test_an_unknown_field_is_rejected():
    with pytest.raises(ValidationError):
        spec_with(window={"size": "1h"})


def test_dedupe_ttl_below_the_allowed_lateness_is_rejected():
    with pytest.raises(ValidationError, match="dedupe.ttl"):
        spec_with(dedupe={"key": "event_id", "ttl": "10m"})


def test_online_ttl_below_the_slo_is_rejected():
    with pytest.raises(ValidationError, match="expire before it could be reported stale"):
        spec_with(online={"store": "redis", "ttl": "12h"}, freshness_slo="24h")


def test_online_ttl_equal_to_the_slo_is_accepted():
    assert spec_with(online={"store": "redis", "ttl": "24h"}).freshness_slo


def test_a_zero_slo_is_rejected():
    with pytest.raises(ValidationError, match="freshness_slo"):
        spec_with(freshness_slo="0s")


@pytest.mark.parametrize("entity", ["embedding", "model_version", "feature_name"])
def test_an_entity_that_clashes_with_a_record_field_is_rejected(entity: str):
    with pytest.raises(ValidationError, match="clashes with a record field"):
        spec_with(entity=entity)
