"""Tests of the index build from Redis and of the similarity search (ADR-032)."""

import fnmatch
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import yaml

import featureforge.embedding_search as search_module
from featureforge.embedding_index import EmbeddingIndex
from featureforge.embedding_search import (
    EmbeddingSearch,
    IndexTooLargeError,
    LoadedIndex,
    SearchRequestError,
    load_index,
)
from featureforge.embedding_serving import EmbeddingRef
from featureforge.spec.embedding_model import EmbeddingSpec
from featureforge.streaming.contracts.embedding_record import EmbeddingRecord

ROOT = Path(__file__).resolve().parents[2]
SPEC = EmbeddingSpec.model_validate(
    yaml.safe_load(
        (ROOT / "feature_repo" / "embeddings" / "user_embedding.yaml").read_text(encoding="utf-8")
    )
)
NOW = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
NAMESPACE = "ns"
PREFIX = f"{NAMESPACE}:v{SPEC.version}:{SPEC.name}:"
DIM = SPEC.embedding.dim
REF = EmbeddingRef(SPEC.name)


def unit(position):
    return tuple(1.0 if index == position else 0.0 for index in range(DIM))


def slanted():
    return (0.6, 0.8, *([0.0] * (DIM - 2)))


def payload(entity, vector):
    return EmbeddingRecord(
        feature_name=SPEC.name,
        entity_key=SPEC.entity,
        entity_value=entity,
        model_version=SPEC.embedding.model_version,
        observation_time=NOW - timedelta(minutes=10),
        vector=vector,
    ).to_json()


class FakeRedis:
    def __init__(self, data, *, expired=(), twice=False, as_bytes=False):
        self.data = dict(data)
        self.expired = set(expired)
        self.twice = twice
        self.as_bytes = as_bytes
        self.matches = []

    def scan_iter(self, match=None, count=None):
        self.matches.append(match)
        keys = [key for key in self.data if fnmatch.fnmatchcase(key, match)]
        for key in keys * (2 if self.twice else 1):
            yield key.encode() if self.as_bytes else key

    def mget(self, keys):
        found = []
        for key in keys:
            value = None if key in self.expired else self.data.get(key)
            found.append(value.encode() if self.as_bytes and value is not None else value)
        return found


def three():
    return {
        PREFIX + "u1": payload("u1", unit(0)),
        PREFIX + "u2": payload("u2", unit(1)),
        PREFIX + "u3": payload("u3", slanted()),
    }


def test_the_load_reads_the_keys_of_one_spec_version_only():
    data = three() | {
        f"{NAMESPACE}:v{SPEC.version + 1}:{SPEC.name}:u4": payload("u4", unit(2)),
        f"{NAMESPACE}:v{SPEC.version}:other:u5": payload("u5", unit(3)),
    }

    loaded = load_index(FakeRedis(data), SPEC, namespace=NAMESPACE)

    assert len(loaded.index) == 3
    assert loaded.index.vector("u1") == unit(0)
    assert loaded.index.vector("u4") is None
    assert loaded.skipped == 0
    assert loaded.built_at.tzinfo is not None


def test_a_payload_that_does_not_decode_or_names_another_entity_is_skipped_and_counted():
    data = {
        PREFIX + "u1": payload("u1", unit(0)),
        PREFIX + "bad": "not json",
        PREFIX + "u9": payload("someone_else", unit(1)),
    }

    loaded = load_index(FakeRedis(data), SPEC, namespace=NAMESPACE)

    assert (len(loaded.index), loaded.skipped) == (1, 2)


def test_a_key_that_expired_since_the_scan_is_left_out_without_a_count():
    client = FakeRedis(three(), expired=[PREFIX + "u2"])

    loaded = load_index(client, SPEC, namespace=NAMESPACE)

    assert (len(loaded.index), loaded.skipped) == (2, 0)
    assert loaded.index.vector("u2") is None


def test_a_key_that_the_scan_returns_twice_is_loaded_once():
    loaded = load_index(FakeRedis(three(), twice=True), SPEC, namespace=NAMESPACE)

    assert len(loaded.index) == 3


def test_keys_and_payloads_as_bytes_are_read():
    loaded = load_index(FakeRedis(three(), as_bytes=True), SPEC, namespace=NAMESPACE)

    assert len(loaded.index) == 3


def test_the_vectors_of_several_batches_are_all_loaded(monkeypatch):
    monkeypatch.setattr(search_module, "BATCH", 2)
    data = {PREFIX + f"u{n}": payload(f"u{n}", unit(n)) for n in range(5)}

    loaded = load_index(FakeRedis(data), SPEC, namespace=NAMESPACE)

    assert len(loaded.index) == 5
    assert loaded.index.vector("u4") == unit(4)


def test_a_store_with_more_vectors_than_the_limit_stops_the_load():
    with pytest.raises(IndexTooLargeError, match="more than 2"):
        load_index(FakeRedis(three()), SPEC, namespace=NAMESPACE, max_vectors=2)


def test_an_empty_store_gives_an_empty_index():
    loaded = load_index(FakeRedis({}), SPEC, namespace=NAMESPACE)

    assert len(loaded.index) == 0
    assert loaded.index.dimension == DIM


def test_the_characters_of_a_glob_in_the_namespace_are_escaped():
    client = FakeRedis({})

    load_index(client, SPEC, namespace="a*b[c]")

    assert client.matches == [f"a\\*b\\[c\\]:v{SPEC.version}:{SPEC.name}:*"]


def make_loaded(spec=SPEC, values=("u1", "u2", "u3"), vectors=None):
    vectors = [unit(0), unit(1), slanted()] if vectors is None else vectors
    return LoadedIndex(
        spec=spec,
        index=EmbeddingIndex(list(values), vectors, dimension=DIM),
        built_at=NOW - timedelta(seconds=90),
        skipped=1,
        load_seconds=0.5,
    )


def test_a_search_by_vector_ranks_by_cosine_and_states_the_index():
    result = EmbeddingSearch([make_loaded()]).search(REF, vector=unit(0), k=2, reference_time=NOW)

    assert [hit.entity_value for hit in result.hits] == ["u1", "u3"]
    body = result.to_dict()
    assert (body["embedding"], body["version"], body["metric"]) == (
        SPEC.name,
        SPEC.version,
        "cosine",
    )
    assert body["index"] == {
        "size": 3,
        "built_at": (NOW - timedelta(seconds=90)).isoformat(),
        "age_seconds": 90.0,
        "skipped_records": 1,
    }
    assert body["hits"][0] == {"entity": {SPEC.entity: "u1"}, "score": 1.0}


def test_a_search_by_entity_leaves_the_entity_out():
    result = EmbeddingSearch([make_loaded()]).search(
        REF, entity={SPEC.entity: "u1"}, k=5, reference_time=NOW
    )

    assert [hit.entity_value for hit in result.hits] == ["u3", "u2"]


def test_a_search_without_a_version_uses_the_latest_one():
    newer = make_loaded(
        SPEC.model_copy(update={"version": SPEC.version + 1}), values=("x1",), vectors=[unit(0)]
    )

    result = EmbeddingSearch([make_loaded(), newer]).search(REF, vector=unit(0), k=3)

    assert result.spec.version == SPEC.version + 1
    assert [hit.entity_value for hit in result.hits] == ["x1"]


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"ref": EmbeddingRef("nope"), "vector": unit(0)}, "unknown embedding"),
        ({"ref": EmbeddingRef(SPEC.name, 99), "vector": unit(0)}, "unknown version"),
        ({}, "exactly one"),
        ({"vector": unit(0), "entity": {SPEC.entity: "u1"}}, "exactly one"),
        ({"entity": {SPEC.entity: "nobody"}}, "no vector"),
        ({"entity": {"other_key": "u1"}}, "must name the key"),
        ({"vector": [1.0]}, "dimension"),
        ({"vector": unit(0), "metric": "euclid"}, "metric"),
        ({"vector": [0.0] * DIM}, "direction"),
        ({"vector": unit(0), "k": 0}, "k must"),
        ({"vector": unit(0), "reference_time": datetime(2026, 12, 1, 12, 0)}, "time zone"),
    ],
)
def test_a_refused_request_raises_a_search_request_error(kwargs, message):
    arguments = dict(kwargs)
    ref = arguments.pop("ref", REF)

    with pytest.raises(SearchRequestError, match=message):
        EmbeddingSearch([make_loaded()]).search(ref, **arguments)


def test_an_index_is_needed_and_an_identity_is_unique():
    with pytest.raises(ValueError, match="at least one"):
        EmbeddingSearch([])
    with pytest.raises(ValueError, match="duplicate"):
        EmbeddingSearch([make_loaded(), make_loaded()])
