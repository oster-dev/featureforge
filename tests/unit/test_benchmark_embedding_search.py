"""Tests of the helpers of the embedding search benchmark (ADR-032)."""

import importlib.util
import json
import sys
from pathlib import Path

import numpy as np
import pytest

ROOT = Path(__file__).resolve().parents[2]
_SPEC = importlib.util.spec_from_file_location(
    "benchmark_embedding_search", ROOT / "scripts" / "benchmark_embedding_search.py"
)
bench = importlib.util.module_from_spec(_SPEC)
sys.modules["benchmark_embedding_search"] = bench
_SPEC.loader.exec_module(bench)


def test_percentiles_use_the_nearest_rank():
    values = [float(number) for number in range(1, 101)]

    assert bench.percentile(values, 50) == 50.0
    assert bench.percentile(values, 95) == 95.0
    assert bench.percentile(values, 99) == 99.0
    assert bench.percentile(values, 100) == 100.0
    assert bench.percentile([3.0], 99) == 3.0


def test_the_summary_names_mean_percentiles_and_maximum():
    summary = bench.summarize([1.0, 2.0, 3.0, 4.0])

    assert summary == {"mean_ms": 2.5, "p50_ms": 2.0, "p95_ms": 4.0, "p99_ms": 4.0, "max_ms": 4.0}


def test_the_generated_vectors_have_unit_length():
    rows = bench.unit_vectors(np.random.default_rng(1), 50, 8)

    assert rows.dtype == np.float32
    assert np.linalg.norm(rows, axis=1) == pytest.approx(1.0, abs=1e-5)


def test_a_small_run_returns_the_hits_and_the_sizes():
    result = bench.measure_search(
        vectors=300, dim=8, k=5, metric="cosine", queries=10, warmup=2, seed=1
    )

    assert (result["vectors"], result["dim"], result["hits"], result["queries"]) == (300, 8, 5, 10)
    assert result["index_mb"] > 0
    assert result["p99_ms"] >= result["p50_ms"] > 0


def test_the_command_appends_one_json_line(tmp_path):
    out = tmp_path / "result.jsonl"

    bench.main(
        ["--vectors", "200", "--dim", "8", "--queries", "5", "--warmup", "1", "--output", str(out)]
    )

    rows = [json.loads(line) for line in out.read_text().splitlines()]
    assert len(rows) == 1
    assert rows[0]["vectors"] == 200
    assert {"commit", "dirty", "numpy", "cpus", "measured_at"} <= rows[0].keys()


def test_a_size_below_one_is_refused():
    with pytest.raises(SystemExit):
        bench.main(["--vectors", "0"])


def test_identical_vectors_all_tie_for_first_place():
    result = bench.measure_search(
        vectors=300, dim=8, k=5, metric="cosine", queries=5, warmup=1, seed=1, identical=True
    )

    assert result["identical"] is True
    assert result["hits"] == 5
