"""Quickstart for embeddings: write three demo vectors and read them through the service (ADR-028).

Run it with `make quickstart-embeddings`. It writes a fresh vector and an old vector for
`user_embedding` into Redis through the embedding store, starts a second feature service with
`--embeddings-dir` for the length of the run (the Compose service does not serve embeddings),
asks it about both and about a user that was never written, and prints one line per entry.
The old vector is older than the freshness SLO of the spec, so the service reports it as stale
and still returns it.
"""

import argparse
import json
import subprocess
import sys
import time
import urllib.request
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import yaml

from featureforge.spec.embedding_model import EmbeddingSpec
from featureforge.streaming.contracts.embedding_record import EmbeddingRecord

SPEC = Path("feature_repo/embeddings/user_embedding.yaml")
SPECS_DIR = Path("feature_repo/specs")

# entity, age of the observation, position of the one in the vector, status the service should report
DEMO: tuple[tuple[str, timedelta | None, int | None, str], ...] = (
    ("demo_user_fresh", timedelta(minutes=1), 3, "ok"),
    ("demo_user_old", timedelta(hours=25), 5, "stale"),
    ("demo_user_unknown", None, None, "missing"),
)
EXPECTED = [row[3] for row in DEMO]


def load(path: Path) -> tuple[EmbeddingSpec, dict[str, Any]]:
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    return EmbeddingSpec.model_validate(raw), raw


def unit_vector(dim: int, position: int) -> tuple[float, ...]:
    return tuple(1.0 if index == position else 0.0 for index in range(dim))


def build_records(spec: EmbeddingSpec, raw: dict[str, Any], now: datetime) -> list[EmbeddingRecord]:
    """One record per demo user that has a vector. The unknown user gets none."""
    dim = int(raw["embedding"]["dim"])
    model_version = str(raw["embedding"]["model_version"])
    records = []
    for entity, age, position, _ in DEMO:
        if age is None or position is None:
            continue
        records.append(
            EmbeddingRecord(
                feature_name=spec.name,
                entity_key=spec.entity,
                entity_value=entity,
                model_version=model_version,
                observation_time=now - age,
                vector=unit_vector(dim, position),
            )
        )
    return records


def lookup_body(spec: EmbeddingSpec) -> dict[str, Any]:
    return {
        "embeddings": [{"name": spec.name}],
        "entities": [{spec.entity: entity} for entity, *_ in DEMO],
    }


def render(entries: Sequence[dict[str, Any]]) -> str:
    lines = [f"{'entity':20} {'status':10} {'dim':>4} {'model':10} {'age_s':>7}  note"]
    for (entity, *_), entry in zip(DEMO, entries, strict=False):
        vector = entry.get("vector")
        dim = "-" if vector is None else str(len(vector))
        model = entry.get("model_version") or "-"
        age = entry.get("age_seconds")
        age_text = "-" if age is None else f"{age:.0f}"
        note = entry.get("freshness") or entry.get("error_type") or "-"
        lines.append(
            f"{entity:20} {entry['status']:10} {dim:>4} {model!s:10} {age_text:>7}  {note}"
        )
    return "\n".join(lines)


def check(entries: Sequence[dict[str, Any]], expected: Sequence[str]) -> list[str]:
    got = [entry["status"] for entry in entries]
    return [] if got == list(expected) else [f"expected statuses {list(expected)}, got {got}"]


def call(url: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
    request = urllib.request.Request(
        url,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
        method="GET" if body is None else "POST",
    )
    with urllib.request.urlopen(request, timeout=5) as response:
        result: dict[str, Any] = json.load(response)
    return result


def wait_until_ready(url: str, process: "subprocess.Popen[bytes]", seconds: int = 60) -> bool:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if process.poll() is not None:
            return False
        try:
            if call(f"{url}/readyz").get("status") == "ready":
                return True
        except (OSError, ValueError):
            pass
        time.sleep(1)
    return False


def start_service(args: argparse.Namespace) -> "subprocess.Popen[bytes]":
    command = [
        sys.executable,
        "-m",
        "featureforge.service_api",
        "--host",
        "127.0.0.1",
        "--port",
        str(args.port),
        "--redis-url",
        args.redis_url,
        "--specs-dir",
        str(args.specs_dir),
        "--embeddings-dir",
        str(args.spec.parent),
        "--quiet",
    ]
    return subprocess.Popen(command)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Write three demo vectors and read them back.")
    parser.add_argument("--redis-url", default="redis://127.0.0.1:6379/0")
    parser.add_argument("--spec", type=Path, default=SPEC)
    parser.add_argument("--specs-dir", type=Path, default=SPECS_DIR)
    parser.add_argument("--port", type=int, default=8081)
    args = parser.parse_args(argv)

    import redis

    from featureforge.streaming.embedding_store import RedisEmbeddingStore

    spec, raw = load(args.spec)
    store = RedisEmbeddingStore(redis.Redis.from_url(args.redis_url), spec)
    for record in build_records(spec, raw, datetime.now(UTC)):
        outcome = store.write(record)
        print(f"wrote {record.entity_value}: {getattr(outcome, 'value', outcome)}")

    url = f"http://127.0.0.1:{args.port}"
    process = start_service(args)
    try:
        if not wait_until_ready(url, process):
            print(f"the embedding service at {url} did not become ready")
            return 1
        try:
            entries = call(f"{url}/v1/embeddings/lookup", lookup_body(spec))["entries"]
        except (OSError, ValueError, KeyError) as error:
            print(f"lookup failed: {error}")
            return 1
    finally:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()

    print()
    print(render(entries))
    problems = check(entries, EXPECTED)
    for problem in problems:
        print(f"PROBLEM: {problem}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
