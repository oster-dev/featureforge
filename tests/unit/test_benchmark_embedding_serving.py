from __future__ import annotations

import json
import math
import os
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"
sys.path.insert(0, str(SCRIPTS))

import benchmark_embedding_serving as embedding_bench  # noqa: E402
import benchmark_feature_serving as feature_bench  # noqa: E402

SPEC_TEXT = embedding_bench.SPEC_PATH.read_text(encoding="utf-8")


def test_the_facts_come_from_the_spec() -> None:
    facts = embedding_bench.read_facts(SPEC_TEXT)
    assert (facts.name, facts.version, facts.entity_key) == ("user_embedding", 1, "user_id")
    assert facts.ttl_seconds == 48 * 3600
    assert (facts.name, facts.version) == (
        feature_bench.EMBEDDING_NAME,
        feature_bench.EMBEDDING_VERSION,
    )


def test_spec_with_dim_changes_only_the_dim() -> None:
    changed = embedding_bench.spec_with_dim(SPEC_TEXT, 128)
    assert "dim: 128" in changed
    assert changed.replace("dim: 128", "dim: 8") == SPEC_TEXT


def test_the_template_holds_one_unit_vector_of_the_dimension() -> None:
    facts = embedding_bench.read_facts(SPEC_TEXT)
    key, payload = embedding_bench.record_template(facts, 128)
    assert key.endswith(f":{feature_bench.TOKEN}")
    body = json.loads(payload.replace(feature_bench.TOKEN, "u7"))
    assert body["user_id"] == "u7"
    assert len(body["embedding"]) == 128
    assert math.isclose(sum(v * v for v in body["embedding"]), 1.0, rel_tol=1e-6)


def test_embedding_payloads_ask_for_the_users_of_the_feature_payloads() -> None:
    reference = "2026-01-02T12:01:00+00:00"
    features = [json.loads(p) for p in feature_bench.make_payloads(1000, 5, 4, 7, reference)]
    embeddings = [
        json.loads(p) for p in feature_bench.make_embedding_payloads(1000, 5, 4, 7, reference)
    ]
    for feature, embedding in zip(features, embeddings, strict=True):
        assert embedding["entities"] == feature["entities"]
        assert embedding["embeddings"] == [{"name": "user_embedding", "version": 1}]
        assert "features" not in embedding
        assert embedding["reference_time"] == reference


@pytest.mark.parametrize(
    ("target", "path"),
    [(None, "/v1/features/lookup"), ("embeddings", "/v1/embeddings/lookup")],
)
def test_the_target_picks_the_path(target: str | None, path: str) -> None:
    env = {k: v for k, v in os.environ.items() if k != "FEATUREFORGE_BENCH_TARGET"}
    if target:
        env["FEATUREFORGE_BENCH_TARGET"] = target
    code = "import benchmark_feature_serving as b; print(b.PATH)"
    result = subprocess.run(
        [sys.executable, "-c", code],
        cwd=SCRIPTS,
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert result.stdout.strip() == path


def test_a_seed_is_current_for_the_same_size_and_dimension_only() -> None:
    marker = json.dumps({"entities": 100, "dim": 8, "started": 1.0})
    assert embedding_bench.seed_is_current(marker, 100, 8)
    assert not embedding_bench.seed_is_current(marker, 100, 128)
    assert not embedding_bench.seed_is_current(marker, 200, 8)
    assert not embedding_bench.seed_is_current(None, 100, 8)
    assert not embedding_bench.seed_is_current(b"not json", 100, 8)


def test_the_probe_rejects_an_entry_that_is_not_ok() -> None:
    entries = [{"status": "ok", "vector": [0.1] * 8}, {"status": "stale", "vector": [0.1] * 8}]
    with pytest.raises(RuntimeError, match="not ok"):
        embedding_bench.check_probe({"entries": entries}, 8, 2)
    with pytest.raises(RuntimeError, match="not ok"):
        embedding_bench.check_probe({"entries": entries[:1]}, 128, 1)
    embedding_bench.check_probe({"entries": entries[:1]}, 8, 1)


def test_the_quantile_is_linear_inside_its_bucket() -> None:
    buckets = [(0.001, 50.0), (0.005, 100.0), (math.inf, 100.0)]
    assert embedding_bench.histogram_quantile(0.5, buckets) == pytest.approx(0.001)
    assert embedding_bench.histogram_quantile(0.99, buckets) == pytest.approx(0.00492)


def test_the_histogram_is_read_from_the_metrics_text_and_differenced() -> None:
    name = embedding_bench.HISTOGRAM

    def text(first: int, total: int, seconds: float) -> str:
        return (
            f'{name}_bucket{{backend="redis",le="0.001"}} {first}.0\n'
            f'{name}_bucket{{backend="redis",le="0.005"}} {total}.0\n'
            f'{name}_bucket{{backend="redis",le="+Inf"}} {total}.0\n'
            f'{name}_sum{{backend="redis"}} {seconds}\n'
            f'{name}_count{{backend="redis"}} {total}.0\n'
        )

    before = embedding_bench.parse_histogram(text(10, 20, 0.04))
    after = embedding_bench.parse_histogram(text(60, 120, 0.34))
    summary = embedding_bench.histogram_summary(before, after)
    assert summary["lookups"] == 100
    assert summary["mean_ms"] == pytest.approx(3.0)
    assert summary["p50_ms"] == pytest.approx(1.0)
