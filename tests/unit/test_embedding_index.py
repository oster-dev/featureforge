"""Tests of the exact top-k index over the vectors of one embedding (ADR-032)."""

import math
import random

import numpy as np
import pytest

from featureforge.embedding_index import MAX_K, EmbeddingIndex, SearchHit


def _oracle(values, vectors, query, metric):
    scores: dict[str, float] = {}
    for value, vector in zip(values, vectors, strict=True):
        dot = sum(a * b for a, b in zip(vector, query, strict=True))
        if metric == "dot":
            scores[value] = dot
            continue
        length = math.sqrt(sum(a * a for a in vector)) * math.sqrt(sum(b * b for b in query))
        if length > 0:
            scores[value] = dot / length
    return scores


@pytest.mark.parametrize("metric", ["cosine", "dot"])
@pytest.mark.parametrize("seed", range(6))
def test_the_hits_are_the_best_scores_of_the_oracle(metric, seed):
    rng = random.Random(seed)
    dimension = rng.choice([2, 8, 33])
    size = rng.randint(1, 200)
    values = [f"e{position:04d}" for position in range(size)]
    vectors = [[rng.uniform(-1, 1) for _ in range(dimension)] for _ in range(size)]
    query = [rng.uniform(-1, 1) for _ in range(dimension)]
    k = rng.randint(1, 30)

    hits = EmbeddingIndex(values, vectors, dimension=dimension).search(query, k, metric=metric)

    expected = _oracle(values, vectors, query, metric)
    assert len(hits) == min(k, len(expected))
    scores = [hit.score for hit in hits]
    assert scores == sorted(scores, reverse=True)
    for hit in hits:
        assert hit.score == pytest.approx(expected[hit.entity_value], abs=1e-5)
    chosen = {hit.entity_value for hit in hits}
    for value, score in expected.items():
        if value not in chosen:
            assert score <= min(scores) + 1e-5


def test_the_cosine_of_known_directions():
    index = EmbeddingIndex(["a", "b", "c"], [[1, 0], [1, 1], [0, 1]], dimension=2)

    hits = index.search([1.0, 0.0], 3)

    assert [hit.entity_value for hit in hits] == ["a", "b", "c"]
    assert [hit.score for hit in hits] == pytest.approx([1.0, math.sqrt(2) / 2, 0.0], abs=1e-6)


def test_the_dot_product_of_whole_numbers_is_exact():
    index = EmbeddingIndex(["a", "b"], [[2, 3], [5, 1]], dimension=2)

    assert index.search([1.0, 2.0], 2, metric="dot") == [SearchHit("a", 8.0), SearchHit("b", 7.0)]


def test_equal_scores_are_ordered_by_entity_value():
    index = EmbeddingIndex(["b", "a", "c"], [[1, 0]] * 3, dimension=2)

    assert [hit.entity_value for hit in index.search([1.0, 0.0], 2, metric="dot")] == ["a", "b"]


def test_equal_scores_at_the_edge_of_k_are_cut_by_entity_value():
    values = [f"e{position:02d}" for position in range(10)]
    index = EmbeddingIndex(values[::-1], [[1, 0]] * 10, dimension=2)

    hits = index.search([1.0, 0.0], 3)

    assert [hit.entity_value for hit in hits] == ["e00", "e01", "e02"]


def test_k_larger_than_the_index_returns_every_vector():
    index = EmbeddingIndex(["a", "b", "c"], [[1, 0], [0, 1], [1, 1]], dimension=2)

    assert len(index.search([1.0, 1.0], 10)) == 3


def test_a_vector_without_direction_is_no_cosine_hit_but_a_dot_hit():
    index = EmbeddingIndex(["zero", "one"], [[0, 0], [1, 0]], dimension=2)

    assert [hit.entity_value for hit in index.search([1.0, 0.0], 5)] == ["one"]
    assert [hit.entity_value for hit in index.search([1.0, 0.0], 5, metric="dot")] == [
        "one",
        "zero",
    ]


def test_a_query_without_direction_has_no_cosine_and_a_zero_dot_product():
    index = EmbeddingIndex(["a", "b"], [[1, 0], [0, 1]], dimension=2)

    with pytest.raises(ValueError, match="direction"):
        index.search([0.0, 0.0], 1)
    assert [hit.score for hit in index.search([0.0, 0.0], 2, metric="dot")] == [0.0, 0.0]


def test_an_excluded_entity_is_never_a_hit():
    index = EmbeddingIndex(["a", "b", "c"], [[1, 0], [1, 0.1], [0, 1]], dimension=2)

    hits = index.search([1.0, 0.0], 3, exclude="a")

    assert [hit.entity_value for hit in hits] == ["b", "c"]


def test_an_empty_index_answers_without_a_hit():
    index = EmbeddingIndex([], [], dimension=4)

    assert len(index) == 0
    assert index.search([1.0, 0.0, 0.0, 0.0], 3) == []


def test_the_index_does_not_change_when_its_source_does():
    source = np.array([[1.0, 0.0], [0.0, 1.0]], dtype=np.float64)
    index = EmbeddingIndex(["x", "y"], source, dimension=2)

    source[0] = [0.0, 5.0]

    assert index.vector("x") == (1.0, 0.0)
    assert index.vector("unknown") is None


def test_size_dimension_and_bytes():
    index = EmbeddingIndex(["a", "b"], [[1, 2, 3], [4, 5, 6]], dimension=3)

    assert (len(index), index.dimension, index.nbytes) == (2, 3, 2 * 3 * 4 + 2 * 4)


@pytest.mark.parametrize(
    ("values", "vectors", "message"),
    [
        (["a", "a"], [[1, 0], [0, 1]], "unique"),
        (["a"], [[float("nan"), 0.0]], "finite"),
        (["a"], [[1.0, 2.0, 3.0]], "shape"),
        (["a"], [], "length"),
    ],
)
def test_invalid_input_is_refused(values, vectors, message):
    with pytest.raises(ValueError, match=message):
        EmbeddingIndex(values, vectors, dimension=2)


@pytest.mark.parametrize(
    ("query", "k", "metric", "message"),
    [
        ([1.0], 1, "cosine", "dimension"),
        ([1.0, float("inf")], 1, "cosine", "finite"),
        ([1.0, 0.0], 0, "cosine", "k must"),
        ([1.0, 0.0], MAX_K + 1, "cosine", "k must"),
        ([1.0, 0.0], 1, "euclid", "metric"),
    ],
)
def test_an_invalid_query_is_refused(query, k, metric, message):
    index = EmbeddingIndex(["a"], [[1, 0]], dimension=2)

    with pytest.raises(ValueError, match=message):
        index.search(query, k, metric=metric)


@pytest.mark.parametrize("k", [1, 2, 7, 50, 199, 200, 400])
def test_many_equal_scores_are_cut_by_entity_value_at_every_k(k):
    rng = random.Random(k)
    pool = [(1.0, 0.0), (0.0, 1.0), (1.0, 1.0), (2.0, 0.0)]
    values = [f"e{position:04d}" for position in range(200)]
    rng.shuffle(values)
    vectors = [pool[rng.randrange(len(pool))] for _ in values]
    query = (1.0, 0.0)
    index = EmbeddingIndex(values, vectors, dimension=2)

    scores = _oracle(values, vectors, query, "dot")
    expected = sorted(scores.items(), key=lambda item: (-item[1], item[0]))[:k]
    hits = index.search(query, k, metric="dot")

    assert [(hit.entity_value, hit.score) for hit in hits] == expected


def test_identical_vectors_are_ordered_by_entity_value_for_cosine():
    values = [f"e{position:05d}" for position in range(1000)][::-1]
    index = EmbeddingIndex(values, [(0.6, 0.8)] * 1000, dimension=2)

    hits = index.search((0.6, 0.8), 10)

    assert [hit.entity_value for hit in hits] == [f"e{position:05d}" for position in range(10)]
    assert len({hit.score for hit in hits}) == 1


def test_an_excluded_entity_leaves_its_place_to_the_next_of_equal_score():
    values = [f"e{position}" for position in range(6)]
    index = EmbeddingIndex(values, [(1.0, 0.0)] * 6, dimension=2)

    hits = index.search((1.0, 0.0), 3, exclude="e1")

    assert [hit.entity_value for hit in hits] == ["e0", "e2", "e3"]


def test_vector_and_exclude_find_every_entity_whatever_the_input_order() -> None:
    values = ["m", "c", "x", "a", "t"]
    vectors = [[float(number), 1.0] for number in range(len(values))]
    index = EmbeddingIndex(values, vectors, dimension=2)
    for number, value in enumerate(values):
        assert index.vector(value) == (float(number), 1.0)
    for absent in ("", "0", "b", "n", "z", "aa"):
        assert index.vector(absent) is None
    hits = index.search([1.0, 0.0], 5, metric="dot", exclude="x")
    assert [hit.entity_value for hit in hits] == ["t", "a", "c", "m"]


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        # the squared length of both queries is beyond float32
        ((0.0, 1e20, 0.0), 1.0),
        ((3e38, 3e38, 0.0), pytest.approx(0.7071, abs=1e-4)),
    ],
)
def test_the_cosine_of_a_very_long_query_does_not_overflow(
    query: tuple[float, ...], expected: object
) -> None:
    index = EmbeddingIndex(["e1", "e2"], [(1.0, 0.0, 0.0), (0.0, 1.0, 0.0)], dimension=3)

    scores = {hit.entity_value: hit.score for hit in index.search(query, k=2)}

    assert scores["e2"] == expected


def test_a_very_long_stored_vector_keeps_its_cosine() -> None:
    index = EmbeddingIndex(["a"], [(1e30, 0.0, 0.0)], dimension=3)

    assert index.search((1.0, 0.0, 0.0), k=1)[0].score == pytest.approx(1.0)
