from datetime import UTC, datetime, timedelta
from itertools import permutations

import pytest

from featureforge.streaming.contracts.embedding_record import EmbeddingRecord
from featureforge.streaming.contracts.embedding_update import (
    EmbeddingConflictError,
    decide_embedding_update,
)

T0 = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)


def record(
    *,
    at: datetime = T0,
    vector: tuple[float, ...] = (0.1, 0.2),
    version: str = "2026-12",
) -> EmbeddingRecord:
    return EmbeddingRecord(
        feature_name="user_embedding",
        entity_key="user_id",
        entity_value="u1",
        model_version=version,
        observation_time=at,
        vector=vector,
    )


def test_the_first_record_is_written():
    assert decide_embedding_update(None, record()) == "written"


def test_a_newer_record_replaces_an_older_one():
    assert decide_embedding_update(record(), record(at=T0 + timedelta(seconds=1))) == "written"


def test_an_older_record_is_stale():
    assert decide_embedding_update(record(), record(at=T0 - timedelta(seconds=1))) == "stale"


def test_a_redelivery_is_unchanged():
    assert decide_embedding_update(record(), record()) == "unchanged"


def test_the_same_time_with_another_vector_is_a_conflict():
    with pytest.raises(EmbeddingConflictError):
        decide_embedding_update(record(), record(vector=(0.3, 0.4)))


def test_the_same_time_with_another_model_version_is_a_conflict():
    with pytest.raises(EmbeddingConflictError):
        decide_embedding_update(record(), record(version="2027-01"))


def test_the_newest_record_wins_in_every_arrival_order():
    records = [record(at=T0 + timedelta(minutes=i), vector=(float(i), 0.0)) for i in range(4)]
    for order in permutations(records):
        stored: EmbeddingRecord | None = None
        for incoming in order:
            if decide_embedding_update(stored, incoming) == "written":
                stored = incoming
        assert stored == records[-1]
