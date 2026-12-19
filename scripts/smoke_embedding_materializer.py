"""Smoke check of the embedding materializer service in the Compose stack (ADR-030).

It starts Kafka, Redis and the service on fresh volumes in a Compose project of its own, so that
a running stack and its data stay untouched. The service starts on an empty topic and must not
restart. The producer of ADR-030 then sends records for several entities. The service must write
every history row and one Redis key per entity. After a restart it must resume at the committed
offset and keep every row.
"""

import argparse
import subprocess
import sys
import time
from pathlib import Path

from featureforge.spec.embedding_model import load_embedding_spec
from featureforge.streaming import produce_embedding

ROOT = Path(__file__).resolve().parents[1]
PROJECT = "featureforge-smoke"
SERVICE = "embedding-materializer"
SPEC_PATH = ROOT / "feature_repo" / "embeddings" / "user_embedding.yaml"
ENTITIES = 3
UPDATES = 2
RECORDS = ENTITIES * UPDATES
SEED = 7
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


def wait_for_history_rows(expected: int, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            rows = history_rows()
        except subprocess.CalledProcessError:
            rows = -1
        if rows == expected:
            return
        time.sleep(1)
    raise TimeoutError(f"The history did not reach {expected} rows within {timeout:.0f} s")


def redis_keys(pattern: str) -> list[str]:
    output = compose("exec", "-T", "redis", "redis-cli", "--scan", "--pattern", pattern)
    return output.stdout.split()


def check(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)
    print(f"ok: {message}")


def run(timeout: float) -> None:
    spec = load_embedding_spec(SPEC_PATH)
    entity_prefix = spec.entity.removesuffix("_id")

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

    produced = produce_embedding.main(
        [
            "--spec", str(SPEC_PATH),
            "--entities", str(ENTITIES),
            "--updates", str(UPDATES),
            "--seed", str(SEED),
        ]
    )  # fmt: skip
    check(produced == 0, f"the producer delivered all {RECORDS} records")

    wait_for_history_rows(RECORDS, timeout)
    check(restart_count() == 0, "the service wrote its history without a restart")
    keys = redis_keys(f"*:{spec.name}:{entity_prefix}_*")
    check(len(keys) == ENTITIES, "Redis holds the latest vector of each entity")
    check(history_rows() == RECORDS, f"the history holds all {RECORDS} rows")

    compose("restart", SERVICE)
    wait_for_log(f"start_offset={RECORDS} end_offset={RECORDS}", timeout)
    check(
        history_rows() == RECORDS,
        f"after a restart the service resumes at offset {RECORDS} with {RECORDS} rows",
    )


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
