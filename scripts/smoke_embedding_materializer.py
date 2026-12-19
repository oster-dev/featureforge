"""Smoke check of the embedding materializer service in the Compose stack (ADR-030).

It starts Kafka, Redis and the service on fresh volumes in a Compose project of its own, so that
a running stack and its data stay untouched. The service starts on an empty topic and must not
restart. After two records it must write both history rows. After a restart it must resume at the
committed offset and keep both rows.
"""

import argparse
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

from confluent_kafka import Producer

from featureforge.spec.embedding_model import load_embedding_spec
from featureforge.streaming.contracts.embedding_record import EmbeddingRecord

ROOT = Path(__file__).resolve().parents[1]
PROJECT = "featureforge-smoke"
SERVICE = "embedding-materializer"
SPEC_PATH = ROOT / "feature_repo" / "embeddings" / "user_embedding.yaml"
ENTITY = "smoke_user_1"
HISTORY_ROWS = """\
from pathlib import Path

from featureforge.spec.embedding_model import load_embedding_spec
from featureforge.streaming.embedding_history import EmbeddingHistory
from featureforge.streaming.history import open_local_catalog

spec = load_embedding_spec(Path("/app/embeddings/user_embedding.yaml"))
history = EmbeddingHistory(open_local_catalog(Path("/var/lib/featureforge/history")), spec)
print("history rows:", history.table.scan().to_arrow().num_rows)
"""


def compose(
    *arguments: str, check: bool = True, input_text: str | None = None
) -> subprocess.CompletedProcess[str]:
    command = ["docker", "compose", "-p", PROJECT, "--profile", "materializer", *arguments]
    return subprocess.run(
        command, cwd=ROOT, check=check, text=True, capture_output=True, input=input_text
    )


def wait_for_log(text: str, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if text in compose("logs", "--no-color", SERVICE).stdout:
            return
        time.sleep(1)
    raise TimeoutError(f"The log of {SERVICE} did not show {text!r} within {timeout:.0f} s")


def restart_count() -> int:
    container = compose("ps", "-q", SERVICE).stdout.strip()
    result = subprocess.run(
        ["docker", "inspect", "-f", "{{.RestartCount}}", container],
        check=True,
        text=True,
        capture_output=True,
    )
    return int(result.stdout.strip())


def history_rows() -> int:
    output = compose("exec", "-T", SERVICE, "python", "-", input_text=HISTORY_ROWS).stdout
    return int(output.strip().rsplit(": ", 1)[1])


def redis_keys() -> list[str]:
    output = compose("exec", "-T", "redis", "redis-cli", "--scan", "--pattern", f"*{ENTITY}*")
    return output.stdout.split()


def produce_two_records(spec) -> None:
    now = datetime.now(UTC).replace(microsecond=0)
    producer = Producer({"bootstrap.servers": "127.0.0.1:9092"})
    for n in range(2):
        values = tuple(1.0 if i == n else 0.0 for i in range(spec.embedding.dim))
        record = EmbeddingRecord(
            feature_name=spec.name,
            entity_key=spec.entity,
            entity_value=ENTITY,
            model_version=spec.embedding.model_version,
            observation_time=now - timedelta(minutes=2 - n),
            vector=values,
        )
        producer.produce(spec.source, key=record.entity_value, value=record.to_json())
    if producer.flush(10) != 0:
        raise RuntimeError("Kafka did not accept both records")


def check(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)
    print(f"ok: {message}")


def run(timeout: float) -> None:
    spec = load_embedding_spec(SPEC_PATH)

    compose("down", "-v", "--remove-orphans", check=False)
    compose("up", "-d", "--wait", "kafka", "redis")
    compose(
        "exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server", "kafka:29092", "--create", "--if-not-exists",
        "--topic", spec.source, "--partitions", "1", "--replication-factor", "1",
    )  # fmt: skip
    compose("up", "-d", "--build", "--wait", SERVICE)

    wait_for_log("holds no record yet, waiting", timeout)
    check(restart_count() == 0, "the service waits on an empty topic without a restart")

    produce_two_records(spec)
    wait_for_log("History: 2 of 2 evidence rows added", timeout)
    check(restart_count() == 0, "the service wrote its history without a restart")
    check(len(redis_keys()) == 1, "Redis holds the latest vector of the entity")
    check(history_rows() == 2, "the history holds both rows")

    compose("restart", SERVICE)
    wait_for_log("start_offset=2 end_offset=2", timeout)
    check(history_rows() == 2, "after a restart the service resumes at offset 2 with two rows")


def main() -> int:
    parser = argparse.ArgumentParser(description="Smoke check of the embedding materializer.")
    parser.add_argument("--timeout", type=float, default=90.0, help="seconds per wait")
    parser.add_argument("--keep", action="store_true", help="leave the stack running")
    args = parser.parse_args()

    try:
        run(args.timeout)
    except (AssertionError, TimeoutError, RuntimeError, subprocess.CalledProcessError) as error:
        print(f"FAILED: {error}")
        if isinstance(error, subprocess.CalledProcessError):
            print(error.stderr)
        print(compose("logs", "--no-color", "--tail", "40", SERVICE, check=False).stdout)
        return 1
    finally:
        if not args.keep:
            compose("down", "-v", "--remove-orphans", check=False)

    print("embedding materializer smoke check passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
