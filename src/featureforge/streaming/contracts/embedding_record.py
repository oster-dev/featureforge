"""Embedding records: the JSON of one vector for one entity (ADR-024)."""

import json
import math
from dataclasses import dataclass
from datetime import datetime

from featureforge.spec.embedding_model import RESERVED_FIELDS, EmbeddingSpec
from featureforge.streaming.contracts.feature_record import (
    ENTITY_VALUE,
    SCHEMA_VERSION,
    parse_time,
    stamp,
)

UNIT_TOLERANCE = 1e-3


@dataclass(frozen=True)
class EmbeddingRecord:
    """One validated vector of one model version for one entity."""

    feature_name: str
    entity_key: str
    entity_value: str
    model_version: str
    observation_time: datetime
    vector: tuple[float, ...]

    def to_json(self) -> str:
        return json.dumps(
            {
                "feature_schema_version": SCHEMA_VERSION,
                "feature_name": self.feature_name,
                self.entity_key: self.entity_value,
                "model_version": self.model_version,
                "observation_time": stamp(self.observation_time),
                "embedding": list(self.vector),
            },
            sort_keys=True,
            separators=(",", ":"),
        )


class EmbeddingDecoder:
    """Parse and validate the records of one embedding spec. Raises ValueError."""

    def __init__(self, spec: EmbeddingSpec) -> None:
        self._spec = spec
        self._expected = {*RESERVED_FIELDS, spec.entity}

    def _parse_vector(self, value: object) -> tuple[float, ...]:
        embedding = self._spec.embedding
        if not isinstance(value, list) or len(value) != embedding.dim:
            raise ValueError(f"embedding must be a list of {embedding.dim} numbers")
        numbers: list[float] = []
        for item in value:
            if isinstance(item, bool) or not isinstance(item, int | float):
                raise ValueError("embedding must hold only numbers")
            try:
                number = float(item)
            except OverflowError as exc:
                raise ValueError("embedding must hold only finite numbers") from exc
            if not math.isfinite(number):
                raise ValueError("embedding must hold only finite numbers")
            numbers.append(number)
        if embedding.normalized:
            norm = math.sqrt(sum(number * number for number in numbers))
            if abs(norm - 1.0) > UNIT_TOLERANCE:
                raise ValueError(f"embedding must have unit length, got {norm:.6f}")
        return tuple(numbers)

    def parse(self, payload: str | bytes) -> EmbeddingRecord:
        spec = self._spec
        data = json.loads(payload)
        if not isinstance(data, dict):
            raise ValueError("record must be a JSON object")
        if data.keys() != self._expected:
            raise ValueError(
                f"record fields do not match spec {spec.name}: "
                f"missing {sorted(self._expected - data.keys())}, "
                f"unexpected {sorted(data.keys() - self._expected)}"
            )
        if data["feature_schema_version"] != SCHEMA_VERSION:
            raise ValueError(f"feature_schema_version must be {SCHEMA_VERSION}")
        if data["feature_name"] != spec.name:
            raise ValueError(f"feature_name must be {spec.name}")
        if data["model_version"] != spec.embedding.model_version:
            raise ValueError(f"model_version must be {spec.embedding.model_version}")
        entity_value = data[spec.entity]
        if not isinstance(entity_value, str) or not ENTITY_VALUE.fullmatch(entity_value):
            raise ValueError(f"{spec.entity} must be a non-empty string without whitespace")
        return EmbeddingRecord(
            feature_name=spec.name,
            entity_key=spec.entity,
            entity_value=entity_value,
            model_version=spec.embedding.model_version,
            observation_time=parse_time(data["observation_time"], "observation_time"),
            vector=self._parse_vector(data["embedding"]),
        )


def parse_embedding_record(payload: str | bytes, spec: EmbeddingSpec) -> EmbeddingRecord:
    """Parse and validate one record against its spec. Raises ValueError."""
    return EmbeddingDecoder(spec).parse(payload)
