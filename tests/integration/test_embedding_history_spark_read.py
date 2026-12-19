"""Verify that Spark reads the embedding history that PyIceberg wrote (ADR-029)."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import ArrayType, FloatType

from featureforge.spec.embedding_model import load_embedding_spec
from featureforge.streaming.contracts.embedding_record import EmbeddingRecord
from featureforge.streaming.embedding_history import (
    EmbeddingEvidence,
    EmbeddingHistory,
    embedding_table_name,
)
from featureforge.streaming.history import (
    CATALOG_NAME,
    SPARK_PACKAGES,
    catalog_db_path,
    open_local_catalog,
    warehouse_path,
)

pytestmark = pytest.mark.integration

SPEC_PATH = Path(__file__).parents[2] / "feature_repo" / "embeddings" / "user_embedding.yaml"
SPEC = load_embedding_spec(SPEC_PATH)
DIM = SPEC.embedding.dim
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
OBSERVATION = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
PUBLISHED = datetime(2026, 1, 1, 12, 0, 5, tzinfo=UTC)


def vector(seed):
    return tuple(i / 10 + seed for i in range(DIM))


def evidence(observation, published_at, values):
    record = EmbeddingRecord(
        feature_name=SPEC.name,
        entity_key=SPEC.entity,
        entity_value="user_000001",
        model_version=SPEC.embedding.model_version,
        observation_time=observation,
        vector=values,
    )
    return EmbeddingEvidence(record=record, published_at=published_at)


def micros(moment):
    return (moment - EPOCH) // timedelta(microseconds=1)


def test_spark_reads_the_vectors_that_pyiceberg_appended(tmp_path):
    history = EmbeddingHistory(open_local_catalog(tmp_path), SPEC)
    later_observation = OBSERVATION + timedelta(minutes=1)
    later_published = PUBLISHED + timedelta(minutes=1)
    first, second = vector(0.0), vector(1.0)
    history.append(
        [
            evidence(OBSERVATION, PUBLISHED, first),
            evidence(later_observation, later_published, second),
        ]
    )

    table = f"{CATALOG_NAME}.{embedding_table_name(SPEC)}"
    spark = (
        SparkSession.builder.master("local[1]")
        .config("spark.jars.packages", SPARK_PACKAGES)
        .config(f"spark.sql.catalog.{CATALOG_NAME}", "org.apache.iceberg.spark.SparkCatalog")
        .config(
            f"spark.sql.catalog.{CATALOG_NAME}.catalog-impl",
            "org.apache.iceberg.jdbc.JdbcCatalog",
        )
        .config(f"spark.sql.catalog.{CATALOG_NAME}.uri", f"jdbc:sqlite:{catalog_db_path(tmp_path)}")
        .config(
            f"spark.sql.catalog.{CATALOG_NAME}.warehouse",
            f"file://{warehouse_path(tmp_path)}",
        )
        .getOrCreate()
    )
    try:
        vector_type = spark.table(table).schema["vector"].dataType
        result = spark.sql(
            f"SELECT {SPEC.entity} AS entity, model_version, vector, size(vector) AS dim, "
            "unix_micros(observation_time) AS observation_us, "
            "unix_micros(published_at) AS published_us "
            f"FROM {table} ORDER BY published_at"
        ).collect()
    finally:
        spark.stop()

    assert vector_type == ArrayType(FloatType(), containsNull=True)
    assert [row.entity for row in result] == ["user_000001", "user_000001"]
    assert {row.model_version for row in result} == {SPEC.embedding.model_version}
    assert [row.dim for row in result] == [DIM, DIM]
    assert list(result[0].vector) == pytest.approx(first, rel=1e-6)
    assert list(result[1].vector) == pytest.approx(second, rel=1e-6)
    assert [row.observation_us for row in result] == [
        micros(OBSERVATION),
        micros(later_observation),
    ]
    assert [row.published_us for row in result] == [micros(PUBLISHED), micros(later_published)]
