"""Contracts of the embedding history table without Spark (ADR-029)."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pyiceberg.schema import Schema
from pyiceberg.types import NestedField, StringType

from featureforge.spec.embedding_model import load_embedding_spec
from featureforge.streaming.contracts.embedding_record import EmbeddingRecord
from featureforge.streaming.embedding_history import (
    EmbeddingEvidence,
    EmbeddingHistory,
    EmbeddingHistoryConflict,
    embedding_history_columns,
    embedding_table_name,
    embedding_update_id,
)
from featureforge.streaming.history import HistorySchemaError, open_local_catalog

SPEC_PATH = Path(__file__).parents[2] / "feature_repo" / "embeddings" / "user_embedding.yaml"
SPEC = load_embedding_spec(SPEC_PATH)
DIM = SPEC.embedding.dim

OBSERVATION = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
PUBLISHED = datetime(2026, 1, 1, 12, 0, 5, tzinfo=UTC)


def vector(seed=0.0, dim=DIM):
    return tuple(i / 10 + seed for i in range(dim))


def record(
    *,
    entity="user_000001",
    observation=OBSERVATION,
    values=None,
    model_version=None,
    name=None,
):
    return EmbeddingRecord(
        feature_name=name or SPEC.name,
        entity_key=SPEC.entity,
        entity_value=entity,
        model_version=model_version or SPEC.embedding.model_version,
        observation_time=observation,
        vector=values if values is not None else vector(),
    )


def evidence(rec, published_at=PUBLISHED):
    return EmbeddingEvidence(record=rec, published_at=published_at)


def open_history(tmp_path):
    return EmbeddingHistory(open_local_catalog(tmp_path), SPEC)


def rows(history):
    return history.table.scan().to_arrow().to_pylist()


def test_table_is_created_from_the_spec(tmp_path):
    history = open_history(tmp_path)

    names = [field.name for field in history.table.schema().fields]
    assert names == [column.name for column in embedding_history_columns(SPEC)]
    assert SPEC.entity in names
    assert embedding_table_name(SPEC) == SPEC.offline.table


def test_append_writes_one_row_with_the_payload(tmp_path):
    history = open_history(tmp_path)

    assert history.append([evidence(record())]) == 1

    (row,) = rows(history)
    assert row["update_id"] == embedding_update_id(SPEC, record())
    assert row["spec_version"] == SPEC.version
    assert row[SPEC.entity] == "user_000001"
    assert row["model_version"] == SPEC.embedding.model_version
    assert row["observation_time"] == OBSERVATION
    assert row["published_at"] == PUBLISHED
    assert row["vector"] == pytest.approx(list(vector()), rel=1e-6)


def test_same_update_twice_is_one_row(tmp_path):
    history = open_history(tmp_path)

    assert history.append([evidence(record())]) == 1
    assert history.append([evidence(record())]) == 0
    assert history.append([evidence(record()), evidence(record())]) == 0
    assert len(rows(history)) == 1


def test_the_first_publication_time_wins(tmp_path):
    history = open_history(tmp_path)
    history.append([evidence(record())])

    history.append([evidence(record(), PUBLISHED + timedelta(hours=1))])

    (row,) = rows(history)
    assert row["published_at"] == PUBLISHED


def test_a_later_observation_is_a_new_row(tmp_path):
    history = open_history(tmp_path)
    later = OBSERVATION + timedelta(minutes=5)

    added = history.append([evidence(record()), evidence(record(observation=later))])

    assert added == 2
    assert len(rows(history)) == 2


def test_a_vector_with_float32_rounding_is_not_a_conflict(tmp_path):
    history = open_history(tmp_path)
    values = tuple(0.1 for _ in range(DIM))
    history.append([evidence(record(values=values))])

    assert history.append([evidence(record(values=values))]) == 0


def test_another_vector_for_the_same_identity_is_a_conflict(tmp_path):
    history = open_history(tmp_path)
    history.append([evidence(record())])

    with pytest.raises(EmbeddingHistoryConflict):
        history.append([evidence(record(values=vector(seed=1.0)))])

    assert len(rows(history)) == 1


def test_another_model_version_for_the_same_identity_is_a_conflict(tmp_path):
    history = open_history(tmp_path)
    history.append([evidence(record())])

    with pytest.raises(EmbeddingHistoryConflict):
        history.append([evidence(record(model_version="other-v9"))])


def test_a_conflict_inside_one_batch_writes_nothing(tmp_path):
    history = open_history(tmp_path)

    with pytest.raises(EmbeddingHistoryConflict):
        history.append(
            [evidence(record()), evidence(record(values=vector(seed=1.0)))],
        )

    assert rows(history) == []


def test_a_second_instance_sees_the_rows_of_the_first(tmp_path):
    open_history(tmp_path).append([evidence(record())])

    assert open_history(tmp_path).append([evidence(record())]) == 0


def test_invalid_evidence_is_rejected(tmp_path):
    history = open_history(tmp_path)

    with pytest.raises(ValueError, match="timezone-aware"):
        history.append([evidence(record(), datetime(2026, 1, 1, 12, 0, 5))])
    with pytest.raises(ValueError, match="cannot be added"):
        history.append([evidence(record(name="some_other_embedding"))])
    with pytest.raises(ValueError, match="expects"):
        history.append([evidence(record(values=vector(dim=DIM + 1)))])

    assert rows(history) == []


def test_a_table_with_another_schema_is_refused(tmp_path):
    catalog = open_local_catalog(tmp_path)
    identifier = embedding_table_name(SPEC)
    catalog.create_namespace_if_not_exists(identifier.split(".", 1)[0])
    catalog.create_table(
        identifier,
        schema=Schema(NestedField(1, "x", StringType(), required=True)),
    )

    with pytest.raises(HistorySchemaError, match="does not match"):
        EmbeddingHistory(catalog, SPEC)


def test_read_as_of_returns_what_was_published_by_then(tmp_path):
    history = open_history(tmp_path)
    second = OBSERVATION + timedelta(hours=1)
    published_second = PUBLISHED + timedelta(hours=1)
    history.append(
        [
            evidence(record(values=vector(0.0)), PUBLISHED),
            evidence(record(observation=second, values=vector(1.0)), published_second),
        ]
    )
    between = PUBLISHED + timedelta(minutes=30)

    early = history.read_as_of(["user_000001"], PUBLISHED - timedelta(seconds=1))
    middle = history.read_as_of(["user_000001"], between)
    late = history.read_as_of(["user_000001"], published_second)

    assert early == {}
    assert middle["user_000001"].observation_time == OBSERVATION
    assert middle["user_000001"].vector == pytest.approx(vector(0.0), rel=1e-6)
    assert late["user_000001"].observation_time == second
    assert late["user_000001"].vector == pytest.approx(vector(1.0), rel=1e-6)


def test_read_as_of_hides_a_late_arrival_until_it_was_published(tmp_path):
    history = open_history(tmp_path)
    newer = OBSERVATION + timedelta(hours=1)
    history.append(
        [
            evidence(record(observation=newer, values=vector(1.0)), PUBLISHED),
            evidence(record(values=vector(0.0)), PUBLISHED + timedelta(hours=2)),
        ]
    )

    result = history.read_as_of(["user_000001"], PUBLISHED + timedelta(hours=3))

    assert result["user_000001"].observation_time == newer


def test_read_as_of_keeps_entities_apart_and_skips_unknown_ones(tmp_path):
    history = open_history(tmp_path)
    history.append(
        [
            evidence(record(entity="user_000001", values=vector(0.0))),
            evidence(record(entity="user_000002", values=vector(2.0))),
        ]
    )

    result = history.read_as_of(["user_000002", "user_000003"], PUBLISHED)

    assert list(result) == ["user_000002"]
    assert result["user_000002"].vector == pytest.approx(vector(2.0), rel=1e-6)
    assert history.read_as_of([], PUBLISHED) == {}


def test_read_as_of_needs_a_timezone(tmp_path):
    history = open_history(tmp_path)

    with pytest.raises(ValueError, match="timezone-aware"):
        history.read_as_of(["user_000001"], datetime(2026, 1, 1, 12, 0, 5))
