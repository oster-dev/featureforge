"""The Spark history reader keeps only the rows of the asked spec version."""

from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("pyspark")

from featureforge.spec.loader import load_spec
from featureforge.spec.spark_backfill import create_local_session
from featureforge.streaming.published_spark import read_history

PLAY = load_spec(Path(__file__).parents[2] / "feature_repo" / "specs" / "user_play_count_1h.yaml")


class Reader:
    def __init__(self, frame):
        self.frame = frame

    def format(self, _name):
        return self

    def option(self, _key, _value):
        return self

    def load(self, _table):
        return self.frame


@pytest.mark.parametrize("version", [1, 2])
def test_read_history_drops_the_rows_of_other_versions(version):
    spark = create_local_session("featureforge-published-version-test")
    rows = spark.createDataFrame([(1,), (2,), (2,)], "spec_version int")

    result = read_history(
        SimpleNamespace(read=Reader(rows)), PLAY.model_copy(update={"version": version}), 1
    )

    assert [row.spec_version for row in result.collect()] == [version] * version
