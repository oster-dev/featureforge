"""The generic job stays correct with several Kafka partitions and a parallelism above one."""

import json
import re
import subprocess
import time
from datetime import UTC, datetime, timedelta
from urllib.request import urlopen
from uuid import uuid4

import pytest

from featureforge.streaming.contracts.events import InteractionEventV1
from featureforge.streaming.reference.user_play_count import count_user_plays_1h

pytestmark = pytest.mark.integration

BOOTSTRAP_SERVERS = "127.0.0.1:9092"
SPEC = "/opt/flink/specs/user_play_count_1h.yaml"
USER = "user_000001"
TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
EARLY = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
LATE = EARLY + timedelta(hours=4)
END = datetime(2026, 1, 1, 20, 0, tzinfo=UTC)

Stage = list[tuple[int, InteractionEventV1]]


def run_command(*arguments: str) -> str:
    result = subprocess.run(arguments, check=False, capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, (
        f"{' '.join(arguments)} exited with {result.returncode}\n{result.stdout}{result.stderr}"
    )
    return result.stdout + result.stderr


def flink_api(path: str) -> dict:
    with urlopen(f"http://127.0.0.1:8081/{path}", timeout=10) as response:
        return json.load(response)


def fresh_taskmanager(timeout: float = 180.0) -> None:
    previous = {m["id"] for m in flink_api("taskmanagers")["taskmanagers"]}
    run_command("docker", "compose", "up", "-d", "--force-recreate", "--no-deps", "taskmanager")
    deadline = time.monotonic() + timeout
    managers = None
    while time.monotonic() < deadline:
        try:
            managers = flink_api("taskmanagers")["taskmanagers"]
        except OSError:
            time.sleep(2)
            continue
        ids = {m["id"] for m in managers}
        if ids and not ids & previous and sum(m["freeSlots"] for m in managers) >= 2:
            return
        time.sleep(2)
    raise AssertionError(f"No fresh TaskManager registered; taskmanagers={managers}")


def create_topic(topic: str, partitions: int) -> None:
    run_command(
        "docker", "compose", "exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server", "kafka:29092", "--create", "--topic", topic,
        "--partitions", str(partitions), "--replication-factor", "1",
        "--config", "message.timestamp.type=LogAppendTime",
    )  # fmt: skip


def delete_topics(topics: list[str]) -> None:
    for topic in topics:
        subprocess.run(
            ("docker", "compose", "exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh",
             "--bootstrap-server", "kafka:29092", "--delete", "--topic", topic),
            check=False, capture_output=True, text=True, timeout=60,
        )  # fmt: skip


def cancel_job(job_id: str) -> None:
    subprocess.run(
        ("docker", "compose", "exec", "-T", "jobmanager", "/opt/flink/bin/flink", "cancel", job_id),
        check=False, capture_output=True, text=True, timeout=120,
    )  # fmt: skip


def make(user: str, kind: str, at: datetime) -> InteractionEventV1:
    assert at.second == 0
    return InteractionEventV1(
        event_id=uuid4(),
        event_time=at,
        ingested_at=at + timedelta(seconds=1),
        user_id=user,
        content_id="content_000001",
        event_type=kind,
        play_seconds=30 if kind == "play" else 0,
        source="web",
        schema_version="v1",
    )


def expected_windows(plays: list[InteractionEventV1]) -> dict[str, datetime]:
    windows: dict[str, datetime] = {}
    for play in plays:
        for minute in range(60):
            end = play.event_time + timedelta(minutes=minute)
            windows[end.strftime(TIME_FORMAT)] = end
    return windows


def run_scenario(
    stages: list[Stage],
    plays: list[InteractionEventV1],
    partitions: int,
    parallelism: int,
    wait: float = 120.0,
    source_parallelism: int = 1,
    idle_timeout: float | None = None,
    pause: float = 6.0,
    extra_windows: frozenset[str] = frozenset(),
    extra_job_options: tuple[str, ...] = (),
    settle: float = 0.0,
) -> tuple[dict[str, dict], int]:
    from confluent_kafka import Consumer, Producer, TopicPartition

    prefix = f"partitions-{uuid4().hex[:8]}"
    input_topic, features_topic, late_topic = (
        f"{prefix}-{name}" for name in ("input", "features", "late")
    )
    expected = set(expected_windows(plays)) | extra_windows
    records: dict[str, dict] = {}
    job_id = None
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "broker.address.family": "v4",
            "group.id": f"{prefix}-check",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    try:
        fresh_taskmanager()
        create_topic(input_topic, partitions)
        create_topic(features_topic, 1)
        create_topic(late_topic, 1)
        consumer.assign([TopicPartition(features_topic, 0, 0)])

        job_options = ["--source-parallelism", str(source_parallelism)]
        if idle_timeout is not None:
            job_options += ["--idle-timeout-seconds", str(idle_timeout)]
        job_options += extra_job_options
        submission = run_command(
            "docker", "compose", "exec", "-T", "jobmanager", "/opt/flink/bin/flink", "run",
            "--detached", "--parallelism", str(parallelism),
            "--python", "/opt/flink/jobs/feature_from_spec.py",
            "--spec", SPEC, "--input-topic", input_topic,
            "--feature-topic", features_topic, "--late-topic", late_topic,
            "--group-id", prefix, "--job-name", prefix, "--no-restart", *job_options,
        )  # fmt: skip
        match = re.search(r"JobID\s+([0-9a-fA-F]{32})", submission)
        assert match is not None, submission
        job_id = match.group(1)

        deadline = time.monotonic() + 240
        while True:
            job = flink_api(f"jobs/{job_id}")
            assert job["state"] not in {"FAILED", "CANCELED", "FINISHED"}, job
            vertices = job.get("vertices", [])
            if (
                job["state"] == "RUNNING"
                and vertices
                and all(vertex["status"] == "RUNNING" for vertex in vertices)
            ):
                break
            assert time.monotonic() < deadline, job
            time.sleep(1)
        used = {vertex["parallelism"] for vertex in vertices}
        assert parallelism in used, f"asked for parallelism {parallelism}, the job runs with {used}"

        producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS, "broker.address.family": "v4"})
        errors: list[str] = []

        def delivered(error, message):
            if error is not None:
                errors.append(str(error))

        for index, stage in enumerate(stages):
            if index:
                time.sleep(pause)
            for partition, event in stage:
                producer.produce(
                    input_topic,
                    value=event.model_dump_json(),
                    partition=partition,
                    on_delivery=delivered,
                )
            assert producer.flush(35) == 0, "Producer delivery timed out"
        assert not errors, errors

        deadline = time.monotonic() + wait
        while time.monotonic() < deadline and not expected <= set(records):
            message = consumer.poll(1.0)
            if message is None or message.error():
                continue
            record = json.loads(message.value())
            if record["user_id"] == USER:
                records[record["observation_time"]] = record

        settle_until = time.monotonic() + settle
        while time.monotonic() < settle_until:
            message = consumer.poll(1.0)
            if message is None or message.error():
                continue
            record = json.loads(message.value())
            if record["user_id"] == USER:
                records[record["observation_time"]] = record

        low, high = consumer.get_watermark_offsets(
            TopicPartition(late_topic, 0), timeout=10, cached=False
        )
        return records, high - low
    finally:
        consumer.close()
        if job_id is not None:
            cancel_job(job_id)
        delete_topics([input_topic, features_topic, late_topic])


def assert_matches_reference(
    plays: list[InteractionEventV1], records: dict[str, dict], late: int
) -> None:
    windows = expected_windows(plays)
    missing = sorted(set(windows) - set(records))
    wrong = {
        key: (
            records[key]["play_count"],
            count_user_plays_1h(plays, user_id=USER, observation_time=end),
        )
        for key, end in windows.items()
        if key in records
        and records[key]["play_count"]
        != count_user_plays_1h(plays, user_id=USER, observation_time=end)
    }
    assert not missing, (
        f"{len(missing)} of {len(windows)} windows missing, first {missing[:3]}; "
        f"{late} records in the late topic"
    )
    assert not wrong, f"play_count differs from the reference (got, expected): {wrong}"
    assert late == 0, f"{late} records in the late topic"


def test_partitions_with_different_event_times_lose_no_window() -> None:
    first = [make(USER, "play", EARLY), make(USER, "play", LATE)]
    second = [
        make(USER, "play", EARLY + timedelta(hours=2)),
        make(USER, "play", LATE + timedelta(hours=2)),
    ]
    stages: list[Stage] = [
        [(0, event) for event in first] + [(0, make("user_progress", "impression", END))],
        [(1, event) for event in second] + [(1, make("user_progress", "impression", END))],
    ]
    records, late = run_scenario(
        stages, [*first, *second], partitions=2, parallelism=1, source_parallelism=2
    )
    assert_matches_reference([*first, *second], records, late)


def test_an_idle_subtask_does_not_hold_back_the_windows() -> None:
    plays = [make(USER, "play", EARLY), make(USER, "play", EARLY + timedelta(minutes=30))]
    stages: list[Stage] = [
        [(0, play) for play in plays] + [(0, make("user_progress", "impression", END))]
    ]
    records, late = run_scenario(
        stages, plays, partitions=1, parallelism=2, source_parallelism=2, idle_timeout=5
    )
    assert_matches_reference(plays, records, late)


def test_a_window_that_becomes_empty_gets_a_closing_record() -> None:
    play = make(USER, "play", EARLY)
    closing = EARLY + timedelta(hours=1)
    key = closing.strftime(TIME_FORMAT)
    stages: list[Stage] = [[(0, play), (0, make("user_progress", "impression", END))]]
    records, late = run_scenario(
        stages,
        [play],
        partitions=1,
        parallelism=1,
        wait=40.0,
        extra_windows=frozenset({key}),
        extra_job_options=("--close-empty-windows",),
    )
    assert_matches_reference([play], records, late)
    assert key in records, f"no closing record at {key}; last is {max(records)}"
    expected = count_user_plays_1h([play], user_id=USER, observation_time=closing)
    assert records[key]["play_count"] == expected == 0


def test_closing_records_follow_every_burst_of_activity_and_nothing_else() -> None:
    plays = [make(USER, "play", EARLY), make(USER, "play", EARLY + timedelta(hours=2))]
    closings = {(play.event_time + timedelta(hours=1)).strftime(TIME_FORMAT) for play in plays}
    stages: list[Stage] = [
        [(0, play) for play in plays] + [(0, make("user_progress", "impression", END))]
    ]
    records, late = run_scenario(
        stages,
        plays,
        partitions=1,
        parallelism=1,
        wait=40.0,
        extra_windows=frozenset(closings),
        extra_job_options=("--close-empty-windows",),
    )
    assert_matches_reference(plays, records, late)
    assert closings <= set(records), f"missing closing records {sorted(closings - set(records))}"
    assert all(records[key]["play_count"] == 0 for key in closings)
    unexpected = set(records) - set(expected_windows(plays)) - closings
    assert not unexpected, f"records for windows without events: {sorted(unexpected)}"


def test_a_late_firing_after_a_closing_record_does_not_close_the_key_again() -> None:
    play = make(USER, "play", EARLY)
    late_play = make(USER, "play", EARLY - timedelta(minutes=15))
    closing_key = (EARLY + timedelta(hours=1)).strftime(TIME_FORMAT)
    stages: list[Stage] = [
        [(0, play), (0, make("user_progress", "impression", EARLY + timedelta(minutes=75)))],
        [(0, late_play)],
        [(0, make("user_progress", "impression", END))],
    ]
    records, _ = run_scenario(
        stages,
        [play],
        partitions=1,
        parallelism=1,
        wait=40.0,
        settle=15.0,
        extra_windows=frozenset({closing_key}),
        extra_job_options=("--close-empty-windows",),
    )
    assert set(expected_windows([play])) <= set(records), "a window of the first play is missing"
    assert closing_key in records, f"no closing record at {closing_key}"
    assert records[closing_key]["play_count"] == 0
    zeros = sorted(
        key for key, record in records.items() if record["play_count"] == 0 and key != closing_key
    )
    assert not zeros, f"records with 0 for windows that hold an event: {zeros}"
