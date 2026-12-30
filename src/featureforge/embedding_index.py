"""Exact top-k similarity search over the vectors of one embedding (ADR-032)."""

from __future__ import annotations

from bisect import bisect_left
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Literal

import numpy as np
from numpy.typing import NDArray

Metric = Literal["cosine", "dot"]
METRICS: tuple[Metric, ...] = ("cosine", "dot")
MAX_K = 1000
# Up to this length, the products and sums of two vectors stay far inside float32.
_FLOAT32_SAFE_LENGTH = 1e18


@dataclass(frozen=True)
class SearchHit:
    entity_value: str
    score: float


class EmbeddingIndex:
    """An immutable matrix of vectors that answers a top-k query exactly.

    Every vector is scored, there is no approximate index. The score is the dot product or
    the cosine of the query and the vector, computed in float32, and in float64 when a
    length is so large that float32 would overflow. Hits come in descending
    score and, at equal scores, in ascending entity value, so the answer is deterministic
    also at the edge of k. A vector without direction (all zeros) has no cosine and is never
    a hit for that metric. The index copies its input and does not change afterwards.
    The rows are kept in the ascending order of their entity values, so the position of a row
    is its rank.
    """

    def __init__(
        self,
        entity_values: Sequence[str],
        vectors: Sequence[Sequence[float]] | NDArray[Any],
        *,
        dimension: int,
    ) -> None:
        if dimension < 1:
            raise ValueError("dimension must be at least 1")
        if not all(isinstance(value, str) for value in entity_values):
            raise ValueError("entity_values must be strings")
        if len(set(entity_values)) != len(entity_values):
            raise ValueError("entity_values must be unique")
        matrix = np.asarray(vectors, dtype=np.float32)
        if matrix.ndim == 1 and matrix.size == 0:
            matrix = matrix.reshape(0, dimension)
        if matrix.ndim != 2 or matrix.shape[1] != dimension:
            raise ValueError(f"vectors must have the shape (n, {dimension}), got {matrix.shape}")
        if matrix.shape[0] != len(entity_values):
            raise ValueError("entity_values and vectors differ in length")
        if not np.isfinite(matrix).all():
            raise ValueError("vectors must hold finite numbers")
        order = sorted(range(len(entity_values)), key=entity_values.__getitem__)
        self._dimension = dimension
        self._values = tuple(map(entity_values.__getitem__, order))
        self._matrix = matrix[np.array(order, dtype=np.intp)]
        lengths = np.sqrt(np.einsum("ij,ij->i", self._matrix, self._matrix, dtype=np.float64))
        self._fits_float32 = bool(lengths.max(initial=0.0) < _FLOAT32_SAFE_LENGTH)
        # a length beyond float32 becomes inf here and is only used by the float32 path
        with np.errstate(over="ignore"):
            self._norms = lengths.astype(np.float32)
        self._has_direction = lengths > 0

    def __len__(self) -> int:
        return len(self._values)

    @property
    def dimension(self) -> int:
        return self._dimension

    @property
    def nbytes(self) -> int:
        """Bytes of the matrix and of the norms. The entity values are not counted."""
        return int(self._matrix.nbytes + self._norms.nbytes)

    def _locate(self, entity_value: str) -> int | None:
        position = bisect_left(self._values, entity_value)
        if position < len(self._values) and self._values[position] == entity_value:
            return position
        return None

    def vector(self, entity_value: str) -> tuple[float, ...] | None:
        position = self._locate(entity_value)
        if position is None:
            return None
        return tuple(float(number) for number in self._matrix[position])

    def search(
        self,
        query: Sequence[float],
        k: int,
        *,
        metric: Metric = "cosine",
        exclude: str | None = None,
    ) -> list[SearchHit]:
        if metric not in METRICS:
            raise ValueError(f"metric must be one of {', '.join(METRICS)}")
        if not 1 <= k <= MAX_K:
            raise ValueError(f"k must be between 1 and {MAX_K}")
        vector = np.array(query, dtype=np.float32)
        if vector.shape != (self._dimension,):
            raise ValueError(
                f"the query has {vector.size} numbers, the embedding has dimension "
                f"{self._dimension}"
            )
        if not np.isfinite(vector).all():
            raise ValueError("the query must hold finite numbers")

        wide = vector.astype(np.float64)
        length = float(np.linalg.norm(wide))
        if metric == "cosine" and length == 0.0:
            raise ValueError("a query without direction has no cosine")
        scores: NDArray[Any]
        if self._fits_float32 and length < _FLOAT32_SAFE_LENGTH:
            scores = self._matrix @ vector
            if metric == "cosine":
                with np.errstate(divide="ignore", invalid="ignore"):
                    scores = scores / (self._norms * np.float32(length))
        else:
            scores = np.einsum("ij,j->i", self._matrix, wide, dtype=np.float64)
            if metric == "cosine":
                norms = np.sqrt(np.einsum("ij,ij->i", self._matrix, self._matrix, dtype=np.float64))
                with np.errstate(divide="ignore", invalid="ignore"):
                    scores = scores / (norms * length)
        if metric == "cosine":
            scores[~self._has_direction] = -np.inf
        if exclude is not None:
            position = self._locate(exclude)
            if position is not None:
                scores[position] = -np.inf

        take = min(k, int(np.count_nonzero(scores > -np.inf)))
        if take == 0:
            return []
        kth = scores.size - take
        threshold = np.partition(scores, kth)[kth]
        candidates = np.flatnonzero(scores >= threshold)
        candidate_scores = scores[candidates]
        above = candidates[candidate_scores > threshold]
        tied = candidates[candidate_scores == threshold]
        missing = take - above.size
        if tied.size > missing:
            tied = tied[np.argpartition(tied, missing - 1)[:missing]]
        chosen = np.concatenate((above, tied))
        order = np.lexsort((chosen, -scores[chosen]))
        return [
            SearchHit(self._values[position], float(scores[position]))
            for position in chosen[order].tolist()
        ]
