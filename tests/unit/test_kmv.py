"""The k-minimum-values sketch depends on the set of values and on nothing else (ADR-017)."""

import math
import random
from functools import reduce

import pytest

from featureforge.spec.kmv import (
    K,
    add,
    distinct_estimate,
    estimate,
    merge,
    sketch_of,
    value_hash,
)

STRINGS = [f"content{i:06d}" for i in range(5000)]
TOLERANCE = 3 / math.sqrt(K - 2)


def test_the_hash_is_pinned_so_that_every_engine_agrees():
    assert value_hash("content000001") == 3103716713522419313
    assert value_hash(1) == 4770456274757230457
    assert value_hash("1") == 5296657000720955118
    assert value_hash(100) == 15498671098977689578


def test_a_string_and_an_integer_with_the_same_digits_differ():
    assert value_hash("1") != value_hash(1)


@pytest.mark.parametrize("value", [True, False, 1.5, None, b"x", ("a",)])
def test_only_strings_and_integers_can_be_counted(value):
    with pytest.raises(TypeError, match="approx_distinct takes a string or an integer"):
        value_hash(value)


def test_a_small_set_is_exact_and_duplicates_do_not_count():
    assert estimate(sketch_of(["a", "b", "a", "c", "b"])) == 3
    assert estimate(sketch_of([])) == 0
    assert estimate(sketch_of(STRINGS[: K - 1])) == K - 1


def test_the_sketch_is_a_sorted_tuple_of_distinct_hashes_and_at_most_k_long():
    sketch = sketch_of(STRINGS * 2)

    assert len(sketch) == K
    assert list(sketch) == sorted(set(sketch))


@pytest.mark.parametrize(
    ("values", "expected"),
    [
        (STRINGS, 5114),
        (list(range(5000)), 5181),
        (list(range(20000)), 20233),
        (STRINGS[:K], K - 1),
    ],
    ids=["5000 strings", "5000 integers", "20000 integers", "exactly K strings"],
)
def test_the_estimate_above_k_is_pinned(values, expected):
    assert estimate(sketch_of(values)) == expected


@pytest.mark.parametrize("seed", range(40))
def test_the_estimate_stays_within_three_standard_errors(seed):
    rng = random.Random(seed)
    values = [f"v{rng.getrandbits(48)}" for _ in range(5000)]

    error = abs(estimate(sketch_of(values)) - 5000) / 5000

    assert error <= TOLERANCE


def test_the_order_of_the_values_does_not_matter():
    values = STRINGS * 2
    shuffled = values[:]
    random.Random(1).shuffle(shuffled)

    assert sketch_of(values) == sketch_of(shuffled)
    assert estimate(sketch_of(values)) == estimate(sketch_of(shuffled))


def test_adding_one_value_at_a_time_gives_the_sketch_of_the_set():
    shuffled = STRINGS[:3000] * 2
    random.Random(2).shuffle(shuffled)

    assert reduce(add, shuffled, ()) == sketch_of(shuffled)


def test_merging_partial_sketches_gives_the_sketch_of_the_union():
    first, second, third = STRINGS[:2500], STRINGS[1500:4000], STRINGS[3000:]
    parts = [sketch_of(first), sketch_of(second), sketch_of(third)]

    whole = sketch_of(STRINGS)

    assert merge(parts[0], parts[1]) == merge(parts[1], parts[0])
    assert merge(merge(parts[0], parts[1]), parts[2]) == whole
    assert merge(parts[0], merge(parts[1], parts[2])) == whole
    assert merge(whole, whole) == whole
    assert merge((), whole) == whole


def test_a_small_k_keeps_the_smallest_hashes_and_ignores_a_larger_one():
    values = [f"v{i}" for i in range(20)]
    smallest = tuple(sorted(value_hash(value) for value in values))[:4]

    sketch: tuple[int, ...] = ()
    for value in values:
        sketch = add(sketch, value, k=4)

    assert sketch == smallest
    larger = next(
        value for value in (f"w{i}" for i in range(1000)) if value_hash(value) > smallest[-1]
    )
    smaller = next(
        value for value in (f"w{i}" for i in range(100000)) if value_hash(value) < smallest[0]
    )
    assert add(sketch, larger, k=4) is sketch
    assert add(sketch, smaller, k=4) == (value_hash(smaller), *smallest[:3])
    assert estimate(sketch, k=4) == (3 * (1 << 64)) // smallest[-1]


def test_the_function_for_a_batch_engine_equals_the_estimate_of_the_sketch():
    values = STRINGS[:3000]

    assert distinct_estimate(values) == estimate(sketch_of(values))
    assert distinct_estimate(iter(["x", "y", "x"])) == 2
