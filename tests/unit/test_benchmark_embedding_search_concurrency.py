"""Tests of the helpers of the search concurrency benchmark (ADR-032)."""

import importlib.util
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))
_SPEC = importlib.util.spec_from_file_location(
    "benchmark_embedding_search_concurrency",
    SCRIPTS / "benchmark_embedding_search_concurrency.py",
)
bench = importlib.util.module_from_spec(_SPEC)
sys.modules["benchmark_embedding_search_concurrency"] = bench
_SPEC.loader.exec_module(bench)


def test_scenarios_are_clients_and_rate():
    assert bench.parse_scenarios("0:1000,4:10") == [(0, 1000), (4, 10)]


@pytest.mark.parametrize("text", ["4", "x:10", "4:0", "4:", ":10", "1:2,3"])
def test_a_bad_scenario_is_refused(text):
    with pytest.raises(ValueError, match="clients:rate"):
        bench.parse_scenarios(text)


def test_the_search_summary_counts_only_the_window():
    client = SimpleNamespace(
        samples=[(1.0, 10.0, 8.0), (2.0, 20.0, 18.0), (9.0, 99.0, 90.0)], errors=1
    )

    summary = bench.summarize_search([client], 0.5, 5.0)

    assert summary["requests"] == 2
    assert summary["errors"] == 1
    assert summary["per_second"] == 0.4
    assert summary["client_p50_ms"] == 15.0
    assert summary["server_p50_ms"] == 13.0


def test_an_empty_window_reports_only_the_errors():
    client = SimpleNamespace(samples=[(9.0, 1.0, 1.0)], errors=2)

    assert bench.summarize_search([client], 0.0, 5.0) == {"requests": 0, "errors": 2}


def test_the_search_bodies_hold_unit_vectors_for_the_embedding():
    facts = SimpleNamespace(name="user_embedding", version=1)

    bodies = bench.search_bodies(facts, dim=8, count=5, k=7, seed=3)

    assert len(bodies) == 5
    body = json.loads(bodies[0])
    assert body["embedding"] == {"name": "user_embedding", "version": 1}
    assert (body["k"], body["metric"]) == (7, "cosine")
    assert np.linalg.norm(body["query"]["vector"]) == pytest.approx(1.0, abs=1e-5)
    assert len(body["query"]["vector"]) == 8
