"""The spec of an embedding feature: the latest vector of one model version per entity (ADR-024)."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator

from featureforge.spec.model import Duration

RESERVED_FIELDS = (
    "feature_schema_version",
    "feature_name",
    "model_version",
    "observation_time",
    "embedding",
)


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class Embedding(_Strict):
    dim: int = Field(ge=1, le=4096)
    dtype: Literal["float32"]
    model: str = Field(pattern=r"^[a-z][a-z0-9_-]*$")
    model_version: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
    normalized: bool = False


class EmbeddingLateness(_Strict):
    allowed: Duration


class EmbeddingDedupe(_Strict):
    key: str
    ttl: Duration


class EmbeddingOnline(_Strict):
    store: Literal["redis", "cassandra"]
    ttl: Duration


class EmbeddingOffline(_Strict):
    store: Literal["iceberg"]
    table: str = Field(pattern=r"^[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*$")


class EmbeddingSpec(_Strict):
    kind: Literal["embedding"]
    name: str = Field(pattern=r"^[a-z][a-z0-9_]*$")
    version: int = Field(ge=1)
    owner: str
    description: str
    entity: str = Field(pattern=r"^[a-z][a-z0-9_]*$")
    source: str
    embedding: Embedding
    lateness: EmbeddingLateness
    dedupe: EmbeddingDedupe
    online: EmbeddingOnline
    offline: EmbeddingOffline
    freshness_slo: Duration

    @model_validator(mode="after")
    def _check(self) -> EmbeddingSpec:
        if self.entity in RESERVED_FIELDS:
            raise ValueError(f"entity '{self.entity}' clashes with a record field")
        if self.freshness_slo <= timedelta(0):
            raise ValueError("freshness_slo must be positive")
        if self.dedupe.ttl < self.lateness.allowed:
            raise ValueError(
                f"dedupe.ttl ({self.dedupe.ttl}) must be >= lateness.allowed "
                f"({self.lateness.allowed})"
            )
        if self.online.ttl < self.freshness_slo:
            raise ValueError(
                f"online.ttl ({self.online.ttl}) must be >= freshness_slo "
                f"({self.freshness_slo}): a value would expire before it could be reported stale"
            )
        return self


def load_embedding_spec(path: Path | str) -> EmbeddingSpec:
    """Load and validate one embedding spec file. Raises ValueError on an invalid spec."""
    data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"{path}: an embedding spec must be a mapping")
    return EmbeddingSpec.model_validate(data)
