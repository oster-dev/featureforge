"""Ordering rule for embedding writes (ADR-025)."""

from featureforge.streaming.contracts.count_vector import WriteOutcome
from featureforge.streaming.contracts.embedding_record import EmbeddingRecord


class EmbeddingConflictError(ValueError):
    """Two records of one entity share an observation time but differ."""


def decide_embedding_update(
    stored: EmbeddingRecord | None, incoming: EmbeddingRecord
) -> WriteOutcome:
    """Decide by observation time only: the newest vector wins, in any arrival order.

    An older time is stale. The same time with the same vector and model version
    is unchanged. The same time with anything else cannot be ordered and raises.
    """
    if stored is None or incoming.observation_time > stored.observation_time:
        return "written"
    if incoming.observation_time < stored.observation_time:
        return "stale"
    if incoming.vector == stored.vector and incoming.model_version == stored.model_version:
        return "unchanged"
    raise EmbeddingConflictError(
        f"entity {incoming.entity_value} has two different embeddings at "
        f"{incoming.observation_time.isoformat()}"
    )
