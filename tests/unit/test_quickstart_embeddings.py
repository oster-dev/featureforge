"""The embedding quickstart writes two vectors, leaves one user unknown and checks the statuses (ADR-028)."""

import importlib.util
from datetime import UTC, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location(
    "quickstart_embeddings", ROOT / "scripts" / "quickstart_embeddings.py"
)
assert _spec is not None and _spec.loader is not None
quickstart = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(quickstart)

NOW = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)


def demo_spec():
    return quickstart.load(ROOT / "feature_repo" / "embeddings" / "user_embedding.yaml")


def test_two_users_get_a_unit_vector_and_the_third_stays_unknown():
    spec, raw = demo_spec()

    records = quickstart.build_records(spec, raw, NOW)

    assert [record.entity_value for record in records] == ["demo_user_fresh", "demo_user_old"]
    assert [record.observation_time for record in records] == [
        NOW - timedelta(minutes=1),
        NOW - timedelta(hours=25),
    ]
    assert [record.vector.index(1.0) for record in records] == [3, 5]
    assert all(len(record.vector) == 8 and sum(record.vector) == 1.0 for record in records)
    assert {record.model_version for record in records} == {"2026-12"}


def test_the_old_vector_is_older_than_the_freshness_slo_of_the_spec():
    _, raw = demo_spec()

    assert raw["freshness_slo"] == "24h"
    assert quickstart.DEMO[1][1] > timedelta(hours=24)
    assert quickstart.DEMO[0][1] < timedelta(hours=24)


def test_the_lookup_asks_about_the_embedding_and_the_three_users():
    spec, _ = demo_spec()

    body = quickstart.lookup_body(spec)

    assert body["embeddings"] == [{"name": "user_embedding"}]
    assert body["entities"] == [
        {"user_id": "demo_user_fresh"},
        {"user_id": "demo_user_old"},
        {"user_id": "demo_user_unknown"},
    ]


ENTRIES = [
    {
        "status": "ok",
        "vector": [0.0] * 8,
        "model_version": "2026-12",
        "age_seconds": 60.0,
        "freshness": "fresh",
    },
    {
        "status": "stale",
        "vector": [0.0] * 8,
        "model_version": "2026-12",
        "age_seconds": 90000.0,
        "freshness": "stale",
    },
    {"status": "missing"},
]


def test_the_table_has_one_line_per_user_and_a_header():
    lines = quickstart.render(ENTRIES).splitlines()

    assert len(lines) == 4
    assert lines[0].split()[:2] == ["entity", "status"]
    assert "demo_user_old" in lines[2] and "stale" in lines[2] and "90000" in lines[2]
    assert "demo_user_unknown" in lines[3] and "missing" in lines[3]


def test_the_check_accepts_the_expected_statuses_and_names_a_wrong_one():
    assert quickstart.check(ENTRIES, quickstart.EXPECTED) == []

    wrong = [*ENTRIES[:2], {"status": "backend_error"}]
    problems = quickstart.check(wrong, quickstart.EXPECTED)

    assert len(problems) == 1
    assert "backend_error" in problems[0]
