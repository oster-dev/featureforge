"""The generic spec-driven job must reproduce the golden fixtures of both features."""

import json
import re
import subprocess
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.request import urlopen
from uuid import uuid4

import pytest

from featureforge.spec.loader import load_spec
from featureforge.spec.reference import evaluate_spec
from featureforge.streaming.contracts.events import InteractionEventV1
from featureforge.streaming.reference.user_play_count import count_user_plays_1h
from featureforge.streaming.reference.user_skip_rate import calculate_user_skip_rate_24h

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[2]
SPECS = ROOT / "feature_repo" / "specs"
FIXTURES = ROOT / "fixtures" / "streaming"
CONTAINER_SPECS = "/opt/flink/specs"

BASE_FIELDS = {
    "feature_schema_version",
    "feature_name",
    "user_id",
    "observation_time",
    "window_start_exclusive",
}


def skip_rate_reference(
    events: list[InteractionEventV1], user_id: str, observation: datetime
) -> dict[str, float]:
    return {
        "skip_rate": calculate_user_skip_rate_24h(
            events, user_id=user_id, observation_time=observation
        )
    }


def play_count_reference(
    events: list[InteractionEventV1], user_id: str, observation: datetime
) -> dict[str, float]:
    return {
        "play_count": count_user_plays_1h(events, user_id=user_id, observation_time=observation)
    }


@dataclass(frozen=True)
class FeatureCase:
    spec_file: str
    fixture_file: str
    fixture_lines: int
    users: frozenset[str]
    required_windows: dict[tuple[str, str], Mapping[str, object]]
    last_window: tuple[str, str]
    min_records: int
    hand_written: Callable[[list[InteractionEventV1], str, datetime], Mapping[str, object]]
    host_specs: Path = SPECS
    container_specs: str = CONTAINER_SPECS


SKIP_RATE = FeatureCase(
    spec_file="user_skip_rate_24h.yaml",
    fixture_file="user_skip_rate_24h_v1.jsonl",
    fixture_lines=10,
    users=frozenset({"user000001", "user000002"}),
    required_windows={
        ("user000001", "2026-01-02T12:00:00Z"): {"play_count": 2, "skip_count": 2},
        ("user000001", "2026-01-02T12:01:00Z"): {"play_count": 1, "skip_count": 3},
        ("user000001", "2026-01-02T18:00:00Z"): {"play_count": 1, "skip_count": 2},
        ("user000001", "2026-01-03T12:00:00Z"): {"play_count": 0, "skip_count": 1},
        ("user000002", "2026-01-02T12:00:00Z"): {"play_count": 0, "skip_count": 1},
    },
    last_window=("user000001", "2026-01-03T12:00:00Z"),
    min_records=1000,
    hand_written=skip_rate_reference,
)

PLAY_COUNT = FeatureCase(
    spec_file="user_play_count_1h.yaml",
    fixture_file="user_play_count_1h_v1.jsonl",
    fixture_lines=8,
    users=frozenset({"user_000001", "user_000002"}),
    required_windows={
        ("user_000001", "2026-01-01T11:00:00Z"): {"play_count": 1},
        ("user_000001", "2026-01-01T11:01:00Z"): {"play_count": 2},
        ("user_000001", "2026-01-01T12:00:00Z"): {"play_count": 3},
        ("user_000001", "2026-01-01T12:01:00Z"): {"play_count": 3},
        ("user_000001", "2026-01-01T12:30:00Z"): {"play_count": 2},
        ("user_000001", "2026-01-01T13:00:00Z"): {"play_count": 1},
        ("user_000002", "2026-01-01T12:00:00Z"): {"play_count": 1},
    },
    last_window=("user_000001", "2026-01-01T13:00:00Z"),
    min_records=100,
    hand_written=play_count_reference,
)


def play_seconds_reference(
    events: list[InteractionEventV1], user_id: str, observation: datetime
) -> dict[str, float | None]:
    """Count, sum and average of the play seconds, calculated without the spec machinery."""
    start = observation - timedelta(hours=1)
    unique: dict[object, InteractionEventV1] = {}
    for event in events:
        unique.setdefault(event.event_id, event)
    seconds = [
        event.play_seconds
        for event in unique.values()
        if event.user_id == user_id
        and event.event_type == "play"
        and start < event.event_time <= observation
    ]
    return {
        "play_count": len(seconds),
        "play_seconds_sum": sum(seconds),
        "avg_play_seconds": sum(seconds) / len(seconds) if seconds else None,
    }


def events_seen_reference(
    events: list[InteractionEventV1], user_id: str, observation: datetime
) -> int:
    """Every event of the user in (t - 1h, t] after deduplication, whatever its type."""
    start = observation - timedelta(hours=1)
    unique: dict[object, InteractionEventV1] = {}
    for event in events:
        unique.setdefault(event.event_id, event)
    return sum(
        1
        for event in unique.values()
        if event.user_id == user_id and start < event.event_time <= observation
    )


def play_seconds_with_events_seen(
    events: list[InteractionEventV1], user_id: str, observation: datetime
) -> dict[str, object]:
    """The play seconds values plus the events seen of a window_replace spec."""
    return {
        **play_seconds_reference(events, user_id, observation),
        "events_seen": events_seen_reference(events, user_id, observation),
    }


PLAY_SECONDS = FeatureCase(
    spec_file="user_play_seconds_1h.yaml",
    fixture_file="user_play_seconds_1h_v1.jsonl",
    fixture_lines=9,
    users=frozenset({"user000001", "user000002", "user000003"}),
    required_windows={
        ("user000001", "2026-01-01T10:00:00Z"): {
            "play_count": 1,
            "play_seconds_sum": 100,
            "avg_play_seconds": 100,
        },
        ("user000001", "2026-01-01T10:01:00Z"): {
            "play_count": 2,
            "play_seconds_sum": 220,
            "avg_play_seconds": 110,
        },
        ("user000001", "2026-01-01T11:00:00Z"): {
            "play_count": 3,
            "play_seconds_sum": 270,
            "avg_play_seconds": 90,
        },
        ("user000001", "2026-01-01T11:30:00Z"): {
            "play_count": 2,
            "play_seconds_sum": 590,
            "avg_play_seconds": 295,
        },
        ("user000001", "2026-01-01T12:00:00Z"): {
            "play_count": 1,
            "play_seconds_sum": 500,
            "avg_play_seconds": 500,
        },
        ("user000002", "2026-01-01T11:00:00Z"): {
            "play_count": 1,
            "play_seconds_sum": 200,
            "avg_play_seconds": 200,
        },
        ("user000003", "2026-01-01T10:30:00Z"): {
            "play_count": 0,
            "play_seconds_sum": 0,
            "avg_play_seconds": None,
        },
        ("user000003", "2026-01-01T11:00:00Z"): {
            "play_count": 0,
            "play_seconds_sum": 0,
            "avg_play_seconds": None,
        },
    },
    last_window=("user000001", "2026-01-01T12:00:00Z"),
    min_records=200,
    hand_written=play_seconds_with_events_seen,
    host_specs=ROOT / "fixtures" / "specs",
    container_specs="/opt/flink/fixture-specs",
)


PLAY_SECONDS_DERIVED = FeatureCase(
    spec_file="user_play_seconds_derived_1h.yaml",
    fixture_file=PLAY_SECONDS.fixture_file,
    fixture_lines=PLAY_SECONDS.fixture_lines,
    users=PLAY_SECONDS.users,
    required_windows=PLAY_SECONDS.required_windows,
    last_window=PLAY_SECONDS.last_window,
    min_records=PLAY_SECONDS.min_records,
    hand_written=play_seconds_reference,
    host_specs=PLAY_SECONDS.host_specs,
    container_specs=PLAY_SECONDS.container_specs,
)


def play_seconds_extremes_reference(
    events: list[InteractionEventV1], user_id: str, observation: datetime
) -> dict[str, float | None]:
    """Count, smallest and largest play seconds, calculated without the spec machinery."""
    start = observation - timedelta(hours=1)
    unique: dict[object, InteractionEventV1] = {}
    for event in events:
        unique.setdefault(event.event_id, event)
    seconds = [
        event.play_seconds
        for event in unique.values()
        if event.user_id == user_id
        and event.event_type == "play"
        and start < event.event_time <= observation
    ]
    return {
        "play_count": len(seconds),
        "min_play_seconds": min(seconds) if seconds else None,
        "max_play_seconds": max(seconds) if seconds else None,
    }


PLAY_SECONDS_EXTREMES = FeatureCase(
    spec_file="user_play_seconds_extremes_1h.yaml",
    fixture_file=PLAY_SECONDS.fixture_file,
    fixture_lines=PLAY_SECONDS.fixture_lines,
    users=PLAY_SECONDS.users,
    required_windows={
        ("user000001", "2026-01-01T10:00:00Z"): {
            "play_count": 1,
            "min_play_seconds": 100,
            "max_play_seconds": 100,
        },
        ("user000001", "2026-01-01T10:01:00Z"): {
            "play_count": 2,
            "min_play_seconds": 100,
            "max_play_seconds": 120,
        },
        ("user000001", "2026-01-01T10:30:00Z"): {
            "play_count": 3,
            "min_play_seconds": 60,
            "max_play_seconds": 120,
        },
        ("user000001", "2026-01-01T10:45:00Z"): {
            "play_count": 3,
            "min_play_seconds": 60,
            "max_play_seconds": 120,
        },
        ("user000001", "2026-01-01T11:00:00Z"): {
            "play_count": 3,
            "min_play_seconds": 60,
            "max_play_seconds": 120,
        },
        ("user000001", "2026-01-01T11:01:00Z"): {
            "play_count": 3,
            "min_play_seconds": 60,
            "max_play_seconds": 500,
        },
        ("user000001", "2026-01-01T11:30:00Z"): {
            "play_count": 2,
            "min_play_seconds": 90,
            "max_play_seconds": 500,
        },
        ("user000001", "2026-01-01T12:00:00Z"): {
            "play_count": 1,
            "min_play_seconds": 500,
            "max_play_seconds": 500,
        },
        ("user000002", "2026-01-01T11:00:00Z"): {
            "play_count": 1,
            "min_play_seconds": 200,
            "max_play_seconds": 200,
        },
        ("user000002", "2026-01-01T11:14:00Z"): {
            "play_count": 1,
            "min_play_seconds": 200,
            "max_play_seconds": 200,
        },
        ("user000003", "2026-01-01T10:30:00Z"): {
            "play_count": 0,
            "min_play_seconds": None,
            "max_play_seconds": None,
        },
        ("user000003", "2026-01-01T11:00:00Z"): {
            "play_count": 0,
            "min_play_seconds": None,
            "max_play_seconds": None,
        },
    },
    last_window=PLAY_SECONDS.last_window,
    min_records=PLAY_SECONDS.min_records,
    hand_written=play_seconds_extremes_reference,
    host_specs=PLAY_SECONDS.host_specs,
    container_specs=PLAY_SECONDS.container_specs,
)


def play_seconds_last_k_reference(
    events: list[InteractionEventV1], user_id: str, observation: datetime
) -> dict[str, object]:
    """Play count, the last two play seconds and the events seen, without the spec machinery."""
    start = observation - timedelta(hours=1)
    unique: dict[object, InteractionEventV1] = {}
    for event in events:
        unique.setdefault(event.event_id, event)
    plays = sorted(
        (
            event
            for event in unique.values()
            if event.user_id == user_id
            and event.event_type == "play"
            and start < event.event_time <= observation
        ),
        key=lambda event: (event.event_time, str(event.event_id)),
    )
    return {
        "play_count": len(plays),
        "last_play_seconds": [event.play_seconds for event in plays][-2:],
        "events_seen": events_seen_reference(events, user_id, observation),
    }


PLAY_SECONDS_LAST_K = FeatureCase(
    spec_file="user_play_seconds_last2_1h.yaml",
    fixture_file=PLAY_SECONDS.fixture_file,
    fixture_lines=PLAY_SECONDS.fixture_lines,
    users=PLAY_SECONDS.users,
    required_windows={
        ("user000001", "2026-01-01T10:00:00Z"): {
            "play_count": 1,
            "last_play_seconds": [100],
            "events_seen": 1,
        },
        ("user000001", "2026-01-01T10:01:00Z"): {
            "play_count": 2,
            "last_play_seconds": [100, 120],
            "events_seen": 2,
        },
        ("user000001", "2026-01-01T10:30:00Z"): {
            "play_count": 3,
            "last_play_seconds": [120, 60],
            "events_seen": 3,
        },
        ("user000001", "2026-01-01T10:45:00Z"): {
            "play_count": 3,
            "last_play_seconds": [120, 60],
            "events_seen": 4,
        },
        ("user000001", "2026-01-01T11:00:00Z"): {
            "play_count": 3,
            "last_play_seconds": [60, 90],
            "events_seen": 4,
        },
        ("user000001", "2026-01-01T11:01:00Z"): {
            "play_count": 3,
            "last_play_seconds": [90, 500],
            "events_seen": 4,
        },
        ("user000001", "2026-01-01T11:30:00Z"): {
            "play_count": 2,
            "last_play_seconds": [90, 500],
            "events_seen": 3,
        },
        ("user000001", "2026-01-01T12:00:00Z"): {
            "play_count": 1,
            "last_play_seconds": [500],
            "events_seen": 1,
        },
        ("user000002", "2026-01-01T11:00:00Z"): {
            "play_count": 1,
            "last_play_seconds": [200],
            "events_seen": 1,
        },
        ("user000002", "2026-01-01T11:14:00Z"): {
            "play_count": 1,
            "last_play_seconds": [200],
            "events_seen": 1,
        },
        ("user000003", "2026-01-01T10:30:00Z"): {
            "play_count": 0,
            "last_play_seconds": [],
            "events_seen": 1,
        },
        ("user000003", "2026-01-01T11:00:00Z"): {
            "play_count": 0,
            "last_play_seconds": [],
            "events_seen": 1,
        },
    },
    last_window=PLAY_SECONDS.last_window,
    min_records=PLAY_SECONDS.min_records,
    hand_written=play_seconds_last_k_reference,
    host_specs=PLAY_SECONDS.host_specs,
    container_specs=PLAY_SECONDS.container_specs,
)


def distinct_content_reference(
    events: list[InteractionEventV1], user_id: str, observation: datetime
) -> dict[str, object]:
    """Play count, the distinct content played and the events seen, without the spec machinery."""
    start = observation - timedelta(hours=1)
    unique: dict[object, InteractionEventV1] = {}
    for event in events:
        unique.setdefault(event.event_id, event)
    plays = [
        event
        for event in unique.values()
        if event.user_id == user_id
        and event.event_type == "play"
        and start < event.event_time <= observation
    ]
    return {
        "play_count": len(plays),
        "distinct_content": len({event.content_id for event in plays}),
        "events_seen": events_seen_reference(events, user_id, observation),
    }


def distinct_window(plays: int, distinct: int, seen: int) -> dict[str, object]:
    return {"play_count": plays, "distinct_content": distinct, "events_seen": seen}


PLAY_DISTINCT_CONTENT = FeatureCase(
    spec_file="user_distinct_content_1h.yaml",
    fixture_file="user_distinct_content_1h_v1.jsonl",
    fixture_lines=9,
    users=frozenset({"user000001", "user000002", "user000003"}),
    required_windows={
        ("user000001", "2026-01-01T10:00:00Z"): distinct_window(1, 1, 1),
        ("user000001", "2026-01-01T10:20:00Z"): distinct_window(3, 2, 3),
        ("user000001", "2026-01-01T10:30:00Z"): distinct_window(4, 3, 4),
        ("user000001", "2026-01-01T10:40:00Z"): distinct_window(4, 3, 5),
        ("user000001", "2026-01-01T11:00:00Z"): distinct_window(3, 3, 4),
        ("user000001", "2026-01-01T11:10:00Z"): distinct_window(3, 3, 4),
        ("user000001", "2026-01-01T11:21:00Z"): distinct_window(2, 2, 3),
        ("user000001", "2026-01-01T11:31:00Z"): distinct_window(1, 1, 2),
        ("user000001", "2026-01-01T11:41:00Z"): distinct_window(1, 1, 1),
        ("user000001", "2026-01-01T12:05:00Z"): distinct_window(1, 1, 1),
        ("user000002", "2026-01-01T10:15:00Z"): distinct_window(1, 1, 1),
        ("user000002", "2026-01-01T10:16:00Z"): distinct_window(2, 1, 2),
        ("user000002", "2026-01-01T11:15:00Z"): distinct_window(1, 1, 1),
        ("user000003", "2026-01-01T10:30:00Z"): distinct_window(0, 0, 1),
        ("user000003", "2026-01-01T11:29:00Z"): distinct_window(0, 0, 1),
    },
    last_window=("user000001", "2026-01-01T12:05:00Z"),
    min_records=240,
    hand_written=distinct_content_reference,
    host_specs=ROOT / "fixtures" / "specs",
    container_specs="/opt/flink/fixture-specs",
)


def run_command(*arguments: str) -> str:
    result = subprocess.run(
        arguments,
        check=True,
        capture_output=True,
        text=True,
        timeout=120,
    )
    return result.stdout + result.stderr


def flink_api(path: str) -> dict:
    with urlopen(f"http://127.0.0.1:8081/{path}", timeout=10) as response:
        return json.load(response)


def wait_for_job_terminal(job_id: str, timeout: float = 120.0) -> None:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = flink_api(f"jobs/{job_id}")
        if last["state"] in {"CANCELED", "FAILED", "FINISHED"}:
            return
        time.sleep(1)
    raise AssertionError(f"Job {job_id} did not reach a terminal state; last={last['state']}")


def job_root_cause(job_id: str) -> str:
    try:
        exceptions = flink_api(f"jobs/{job_id}/exceptions")
    except OSError as error:
        return f"<could not read job exceptions: {error}>"
    entries = exceptions.get("exceptionHistory", {}).get("entries", [])
    root = exceptions.get("root-exception")
    if not root and entries:
        root = entries[0].get("stacktrace")
    lines = (root or "<no exception recorded>").splitlines()
    relevant = [line for line in lines if not line.lstrip().startswith(("at ", "..."))]
    return "\n".join(relevant)[:6000]


def cancel_job(job_id: str) -> None:
    result = subprocess.run(
        (
            "docker",
            "compose",
            "exec",
            "-T",
            "jobmanager",
            "/opt/flink/bin/flink",
            "cancel",
            job_id,
        ),
        check=False,
        capture_output=True,
        text=True,
        timeout=120,
    )
    print(result.stdout + result.stderr)
    if flink_api(f"jobs/{job_id}")["state"] == "FAILED":
        print(f"Job {job_id} root cause:\n{job_root_cause(job_id)}")


def fresh_taskmanager(timeout: float = 180.0) -> None:
    previous = {manager["id"] for manager in flink_api("taskmanagers")["taskmanagers"]}
    run_command(
        "docker",
        "compose",
        "up",
        "-d",
        "--force-recreate",
        "--no-deps",
        "taskmanager",
    )
    deadline = time.monotonic() + timeout
    managers = None
    while time.monotonic() < deadline:
        try:
            managers = flink_api("taskmanagers")["taskmanagers"]
        except OSError:
            time.sleep(2)
            continue
        ids = {manager["id"] for manager in managers}
        free = sum(manager["freeSlots"] for manager in managers)
        if ids and not ids & previous and free >= 1:
            return
        time.sleep(2)
    raise AssertionError(f"No fresh TaskManager registered; taskmanagers={managers}")


def create_topic(topic: str) -> None:
    run_command(
        "docker",
        "compose",
        "exec",
        "-T",
        "kafka",
        "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server",
        "kafka:29092",
        "--create",
        "--topic",
        topic,
        "--partitions",
        "1",
        "--replication-factor",
        "1",
        "--config",
        "message.timestamp.type=LogAppendTime",
    )


def delete_topics(topics: list[str]) -> None:
    for topic in topics:
        subprocess.run(
            (
                "docker",
                "compose",
                "exec",
                "-T",
                "kafka",
                "/opt/kafka/bin/kafka-topics.sh",
                "--bootstrap-server",
                "kafka:29092",
                "--delete",
                "--topic",
                topic,
            ),
            check=False,
            capture_output=True,
            text=True,
            timeout=60,
        )


@pytest.mark.parametrize(
    "case",
    [
        pytest.param(SKIP_RATE, id="user_skip_rate_24h"),
        pytest.param(PLAY_COUNT, id="user_play_count_1h"),
        pytest.param(PLAY_SECONDS, id="user_play_seconds_1h"),
        pytest.param(PLAY_SECONDS_DERIVED, id="user_play_seconds_derived_1h"),
        pytest.param(PLAY_SECONDS_EXTREMES, id="user_play_seconds_extremes_1h"),
        pytest.param(PLAY_SECONDS_LAST_K, id="user_play_seconds_last2_1h"),
        pytest.param(PLAY_DISTINCT_CONTENT, id="user_distinct_content_1h"),
    ],
)
def test_generic_job_reproduces_golden_fixture(case: FeatureCase) -> None:
    from confluent_kafka import Consumer, Producer, TopicPartition

    spec = load_spec(case.host_specs / case.spec_file)
    lines = [
        line
        for line in (FIXTURES / case.fixture_file).read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    events = [InteractionEventV1.model_validate_json(line) for line in lines]
    assert len(lines) == case.fixture_lines

    ordered = sorted(lines, key=lambda line: json.loads(line)["event_time"])

    fresh_taskmanager()

    namespace = uuid4().hex
    prefix = f"test.spec-job.{namespace}"
    input_topic = f"{prefix}.input"
    output_topic = f"{prefix}.features"
    late_topic = f"{prefix}.late"
    topics = [input_topic, output_topic, late_topic]
    for topic in topics:
        create_topic(topic)

    progress = InteractionEventV1.model_validate(
        {
            "event_id": uuid4(),
            "event_time": datetime(2026, 1, 5, tzinfo=UTC),
            "ingested_at": datetime(2026, 1, 5, tzinfo=UTC),
            "user_id": f"progress_{namespace}",
            "content_id": "content_spec_job_test",
            "event_type": "impression",
            "play_seconds": 0,
            "source": "web",
            "schema_version": "v1",
        }
    )

    producer = Producer(
        {
            "bootstrap.servers": "127.0.0.1:9092",
            "broker.address.family": "v4",
            "enable.idempotence": True,
            "message.timeout.ms": 30000,
        }
    )
    consumer = Consumer(
        {
            "bootstrap.servers": "127.0.0.1:9092",
            "broker.address.family": "v4",
            "group.id": prefix,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "allow.auto.create.topics": False,
        }
    )

    records: dict[tuple[str, str], dict] = {}
    duplicates: list[tuple[str, str]] = []

    def collect(timeout: float) -> bool:
        message = consumer.poll(timeout)
        if message is None:
            return False
        assert message.error() is None, str(message.error())
        record = json.loads(message.value())
        if record["user_id"] not in case.users:
            return True
        key = (record["user_id"], record["observation_time"])
        if key in records:
            duplicates.append(key)
        records[key] = record
        return True

    job_id = None
    try:
        consumer.assign([TopicPartition(output_topic, 0, 0)])

        submission = run_command(
            "docker",
            "compose",
            "exec",
            "-T",
            "jobmanager",
            "/opt/flink/bin/flink",
            "run",
            "--detached",
            "--parallelism",
            "1",
            "--python",
            "/opt/flink/jobs/feature_from_spec.py",
            "--spec",
            f"{case.container_specs}/{case.spec_file}",
            "--input-topic",
            input_topic,
            "--feature-topic",
            output_topic,
            "--late-topic",
            late_topic,
            "--group-id",
            prefix,
            "--job-name",
            prefix,
            "--no-restart",
        )
        print(submission)
        match = re.search(r"JobID\s+([0-9a-fA-F]{32})", submission)
        assert match is not None, submission
        job_id = match.group(1)

        deadline = time.monotonic() + 240
        while True:
            job = flink_api(f"jobs/{job_id}")
            assert job["state"] not in {"FAILED", "CANCELED", "FINISHED"}, (
                f"{job}\nroot cause:\n{job_root_cause(job_id)}"
            )
            vertices = job.get("vertices", [])
            if (
                job["state"] == "RUNNING"
                and vertices
                and all(vertex["status"] == "RUNNING" for vertex in vertices)
            ):
                break
            assert time.monotonic() < deadline, job
            time.sleep(1)

        errors: list[str] = []

        def delivered(error, message):
            if error is not None:
                errors.append(str(error))

        for payload in [*ordered, progress.model_dump_json()]:
            producer.produce(input_topic, value=payload, on_delivery=delivered)
        assert producer.flush(35) == 0, "Producer delivery timed out"
        assert not errors, errors

        deadline = time.monotonic() + 240
        while case.last_window not in records:
            if not collect(1.0):
                state = flink_api(f"jobs/{job_id}")["state"]
                if state in {"FAILED", "CANCELED", "FINISHED"}:
                    raise AssertionError(
                        f"Job {job_id} is {state}; root cause:\n{job_root_cause(job_id)}"
                    )
            assert time.monotonic() < deadline, (
                f"Last window not emitted; {len(records)} records collected"
            )

        quiet_until = time.monotonic() + 5
        while time.monotonic() < quiet_until:
            if collect(0.5):
                quiet_until = time.monotonic() + 5

        assert not duplicates, duplicates[:5]
        assert len(records) > case.min_records, len(records)

        for window, values in case.required_windows.items():
            assert window in records, f"Missing window {window}"
            for name, value in values.items():
                assert records[window][name] == value, records[window]

        for (user_id, observation_text), record in records.items():
            observation = datetime.fromisoformat(observation_text)
            expected = evaluate_spec(
                spec,
                events,
                entity={"user_id": user_id},
                observation_time=observation,
            )
            assert record["feature_schema_version"] == "v1", record
            assert record["feature_name"] == spec.name, record
            seen_fields = (
                {"events_seen"} if spec.online.update_policy == "window_replace" else set()
            )
            assert set(record) == BASE_FIELDS | set(expected.values) | seen_fields, record
            for name, value in expected.values.items():
                assert record[name] == pytest.approx(value), record
            for name, value in case.hand_written(events, user_id, observation).items():
                assert record[name] == pytest.approx(value), record
            assert (
                datetime.fromisoformat(record["window_start_exclusive"])
                == expected.window_start_exclusive
            ), record

        low, high = consumer.get_watermark_offsets(
            TopicPartition(late_topic, 0), timeout=10, cached=False
        )
        assert low == high, f"Unexpected late events: offsets {low}..{high}"
        assert flink_api(f"jobs/{job_id}")["state"] == "RUNNING"
    finally:
        consumer.close()
        if job_id is not None:
            cancel_job(job_id)
            wait_for_job_terminal(job_id)
        delete_topics(topics)
