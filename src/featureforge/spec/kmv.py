"""A k-minimum-values sketch for approx_distinct (ADR-017, decisions 13 to 19).

The sketch is the set of the K smallest distinct 64-bit hashes of the values, as a sorted
tuple. It does not depend on the order of the values or on how they are split between
partial sketches, and its estimate uses integers only, so every engine that calls these
functions gets the same number for the same set of values.
"""

from __future__ import annotations

import hashlib
from bisect import bisect_left
from collections.abc import Iterable

K = 1024
_SPACE = 1 << 64

Sketch = tuple[int, ...]


def value_hash(value: object) -> int:
    """The first 8 bytes of BLAKE2b over a type tag and the canonical form of the value.

    A string "1" and an integer 1 differ, as they do in an exact count. A boolean is an
    integer in Python, and counting it as one would be a mistake, so it is refused.
    """
    if isinstance(value, bool):
        raise TypeError("approx_distinct takes a string or an integer, not a boolean")
    if isinstance(value, str):
        data = b"s:" + value.encode("utf-8")
    elif isinstance(value, int):
        data = b"i:" + str(value).encode("ascii")
    else:
        raise TypeError(f"approx_distinct takes a string or an integer, got {type(value).__name__}")
    return int.from_bytes(hashlib.blake2b(data, digest_size=8).digest(), "big")


def add(sketch: Sketch, value: object, *, k: int = K) -> Sketch:
    """Add one value to a sketch. A hash that is known or too large changes nothing."""
    hashed = value_hash(value)
    index = bisect_left(sketch, hashed)
    if index < len(sketch) and sketch[index] == hashed:
        return sketch
    if index >= k:
        return sketch
    return (sketch[:index] + (hashed,) + sketch[index:])[:k]


def merge(left: Sketch, right: Sketch, *, k: int = K) -> Sketch:
    """Combine two partial sketches: the K smallest hashes of their union."""
    return tuple(sorted(set(left) | set(right))[:k])


def sketch_of(values: Iterable[object], *, k: int = K) -> Sketch:
    """The sketch of a set of values, built in one step."""
    return tuple(sorted({value_hash(value) for value in values})[:k])


def estimate(sketch: Sketch, *, k: int = K) -> int:
    """The number of distinct values: exact below K, (K - 1) * 2^64 // h from there on.

    h is the largest of the K hashes. The relative standard error is about 1 / sqrt(K - 2).
    """
    if len(sketch) < k:
        return len(sketch)
    return ((k - 1) * _SPACE) // max(sketch[-1], 1)


def distinct_estimate(values: Iterable[object]) -> int:
    """The estimate for a set of values: the function a batch engine applies to an exact set."""
    return estimate(sketch_of(values))
