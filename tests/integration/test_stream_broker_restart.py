"""Drills: the stream commands across a restart and an outage of the Kafka broker.

The broker restarts with its data volume kept. The drill records what the writer does and how
long it needs to catch up. Start the broker first: docker compose up -d kafka
Run it alone, because it restarts the shared broker.
"""

import contextlib
import json
import os
import socket
import subprocess
import sys
import time
import urllib.request
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from redis import Redis

from featureforge.spec.loader import load_spec
from featureforge.spec.reference import evaluate_expression
from featureforge.streaming.contracts.feature_record import parse_feature_record, stamp
from featureforge.streaming.event_log import EventLog
from featureforge.streaming.history import open_local_catalog
from featureforge.streaming.spec_store import RedisSpecStore

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[2]
BOOTSTRAP_SERVERS = "127.0.0.1:9092"
BATCH = 50
RECORDS = "featureforge_stream_records_total"
COMMITTED = "featureforge_stream_committed_offset"
LAST_POLL = "featureforge_stream_last_poll_timestamp_seconds"


def payload(number: int) -> str:
    return json.dumps(
        {
            "event_id": f"00000000-0000-4000-8000-{number:012d}",
            "event_time": "2026-01-01T10:00:00Z",
            "ingested_at": "2026-01-01T10:01:00Z",
            "user_id": "user_000001",
            "content_id": "content_000001",
            "event_type": "play",
            "play_seconds": 30,
            "source": "web",
            "schema_version": "v1",
        }
    )


def create_topic(topic: str) -> None:
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    futures = admin.create_topics(
        [NewTopic(topic, num_partitions=1, replication_factor=1)],
        request_timeout=15,
        operation_timeout=15,
    )
    futures[topic].result(timeout=30)


def delete_topic(topic: str) -> None:
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    with contextlib.suppress(Exception):
        admin.delete_topics([topic], operation_timeout=15)[topic].result(timeout=30)


def produce(topic: str, payloads: list[str]) -> None:
    errors: list[str] = []

    def on_delivery(error, _message) -> None:
        if error is not None:
            errors.append(str(error))

    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    for value in payloads:
        producer.produce(topic, value=value.encode("utf-8"), on_delivery=on_delivery)
    assert producer.flush(15) == 0, "Kafka producer still has pending messages"
    assert not errors, f"Kafka delivery failed: {errors}"


def produce_when_possible(topic: str, payloads: list[str], timeout: float) -> float:
    started = time.monotonic()
    while True:
        try:
            produce(topic, payloads)
        except (AssertionError, KafkaException):
            if time.monotonic() - started > timeout:
                raise
            time.sleep(1)
        else:
            return time.monotonic() - started


def broker_answers() -> bool:
    try:
        AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS}).list_topics(timeout=3)
    except KafkaException:
        return False
    return True


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def metric(port: int, name: str, topic: str, outcome: str | None = None) -> float | None:
    try:
        url = f"http://127.0.0.1:{port}/metrics"
        text = urllib.request.urlopen(url, timeout=2).read().decode()  # noqa: S310
    except OSError:
        return None
    total = None
    for line in text.splitlines():
        if not line.startswith(f"{name}{{") or f'topic="{topic}"' not in line:
            continue
        if outcome is not None and f'outcome="{outcome}"' not in line:
            continue
        total = (total or 0.0) + float(line.rsplit(" ", 1)[1])
    return total


def start_writer(topic: str, group_id: str, root: Path, port: int, log: Path):
    return subprocess.Popen(  # noqa: S603
        [
            sys.executable,
            "-m",
            "featureforge.streaming.event_writer",
            "--bootstrap-servers",
            BOOTSTRAP_SERVERS,
            "--topic",
            topic,
            "--group-id",
            group_id,
            "--events-root",
            str(root),
            "--metrics-port",
            str(port),
        ],
        stdout=subprocess.DEVNULL,
        stderr=log.open("w"),
    )


def wait_for(predicate, timeout, what, writer, log, tick=None) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if tick is not None:
            tick()
        if predicate():
            return
        if writer.poll() is not None:
            pytest.fail(
                f"the event writer ended with code {writer.returncode} while waiting for "
                f"{what}\n{log.read_text()[-2000:]}"
            )
        time.sleep(0.5)
    pytest.fail(f"timeout while waiting for {what}\n{log.read_text()[-2000:]}")


def test_the_event_writer_catches_up_after_a_broker_restart(tmp_path):
    run_id = uuid4().hex
    topic = f"events.drill-broker-restart.{run_id}"
    log = tmp_path / "writer.log"
    port = free_port()
    ages: list[float] = []

    def tick() -> None:
        stamp = metric(port, LAST_POLL, topic)
        if stamp:
            ages.append(time.time() - stamp)

    def appended() -> float:
        return metric(port, RECORDS, topic, "appended") or 0.0

    create_topic(topic)
    produce(topic, [payload(n) for n in range(1, BATCH + 1)])
    writer = start_writer(topic, f"drill-{run_id}", tmp_path, port, log)
    try:
        wait_for(lambda: appended() >= BATCH, 90, "the first batch", writer, log, tick)

        restart = time.monotonic()
        subprocess.run(  # noqa: S603
            ["docker", "compose", "restart", "kafka"],  # noqa: S607
            cwd=ROOT,
            check=True,
            timeout=180,
        )
        wait_for(broker_answers, 120, "the broker", writer, log, tick)
        broker_back = time.monotonic() - restart

        produce_delay = produce_when_possible(
            topic, [payload(n) for n in range(BATCH + 1, 2 * BATCH + 1)], 60
        )
        caught_up = time.monotonic()
        wait_for(lambda: appended() >= 2 * BATCH, 120, "the second batch", writer, log, tick)
        recovery = time.monotonic() - caught_up
        wait_for(
            lambda: (metric(port, COMMITTED, topic) or 0.0) >= 2 * BATCH,
            60,
            "the committed offset",
            writer,
            log,
            tick,
        )
        measurements = {
            "writer_survived": writer.poll() is None,
            "broker_back_seconds": round(broker_back, 1),
            "second_batch_produced_after_seconds": round(produce_delay, 1),
            "recovery_after_produce_seconds": round(recovery, 1),
            "max_poll_age_seconds": round(max(ages), 1) if ages else None,
            "appended": metric(port, RECORDS, topic, "appended"),
            "duplicate": metric(port, RECORDS, topic, "duplicate") or 0.0,
            "committed_offset": metric(port, COMMITTED, topic),
        }
        print(json.dumps(measurements, indent=2))  # noqa: T201
    finally:
        if writer.poll() is None:
            writer.terminate()
            try:
                writer.wait(30)
            except subprocess.TimeoutExpired:
                writer.kill()
        delete_topic(topic)

    rows = EventLog(open_local_catalog(tmp_path)).table.scan().to_arrow().to_pylist()
    ids = [row["event_id"] for row in rows]
    assert len(ids) == len(set(ids)) == 2 * BATCH


BROKERS_UP = "featureforge_stream_brokers_up"
OUTAGE_SECONDS = 130


def compose(*arguments: str, check: bool = True) -> None:
    subprocess.run(  # noqa: S603
        ["docker", "compose", *arguments],  # noqa: S607
        cwd=ROOT,
        check=check,
        timeout=180,
    )


def wait_for_broker(timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while not broker_answers():
        assert time.monotonic() < deadline, "the broker does not answer"
        time.sleep(1)


def sample_outage(writer, port: int, topic: str, seconds: float):
    ages: list[float] = []
    brokers: list[float] = []
    started = time.monotonic()
    while time.monotonic() - started < seconds:
        if writer.poll() is not None:
            return ages, brokers, time.monotonic() - started
        stamp = metric(port, LAST_POLL, topic)
        if stamp:
            ages.append(time.time() - stamp)
        up = metric(port, BROKERS_UP, topic)
        if up is not None:
            brokers.append(up)
        time.sleep(1)
    return ages, brokers, None


def stop_writer(writer) -> None:
    if writer.poll() is None:
        writer.terminate()
        try:
            writer.wait(30)
        except subprocess.TimeoutExpired:
            writer.kill()


def test_the_event_writer_after_an_outage_longer_than_the_poll_alert(tmp_path):
    run_id = uuid4().hex
    topic = f"events.drill-broker-outage.{run_id}"
    group_id = f"drill-{run_id}"
    first_log = tmp_path / "writer.log"
    port = free_port()
    create_topic(topic)
    produce(topic, [payload(n) for n in range(1, BATCH + 1)])
    writer = start_writer(topic, group_id, tmp_path, port, first_log)
    writers = [writer]
    log = first_log
    try:
        wait_for(
            lambda: (metric(port, COMMITTED, topic) or 0.0) >= BATCH,
            90,
            "the first batch",
            writer,
            log,
        )

        compose("stop", "kafka")
        ages, brokers, ended_after = sample_outage(writer, port, topic, OUTAGE_SECONDS)
        compose("up", "-d", "--wait", "kafka")
        wait_for_broker(120)

        ended = writer.poll() is not None
        returncode = writer.returncode
        if ended:
            port = free_port()
            log = tmp_path / "writer-restarted.log"
            writer = start_writer(topic, group_id, tmp_path, port, log)
            writers.append(writer)

        gauge_wait_started = time.monotonic()
        wait_for(
            lambda: metric(port, BROKERS_UP, topic) == 1.0,
            60,
            "the gauge of the brokers",
            writer,
            log,
        )
        gauge_back_after = time.monotonic() - gauge_wait_started

        produce_when_possible(topic, [payload(n) for n in range(BATCH + 1, 2 * BATCH + 1)], 60)
        wait_for(
            lambda: (metric(port, COMMITTED, topic) or 0.0) >= 2 * BATCH,
            120,
            "the committed offset",
            writer,
            log,
        )
        last_lines = first_log.read_text().strip().splitlines()[-1:]
        seconds_until_zero = next((i for i, value in enumerate(brokers) if value == 0.0), None)
        measurements = {
            "outage_seconds": OUTAGE_SECONDS,
            "writer_ended": ended,
            "writer_ended_after_seconds": None if ended_after is None else round(ended_after, 1),
            "returncode": returncode,
            "first_writer_last_log_line": last_lines[0][:200] if last_lines else None,
            "polls_sampled": len(ages),
            "brokers_up_samples": len(brokers),
            "seconds_until_zero_brokers": seconds_until_zero,
            "gauge_back_after_seconds": round(gauge_back_after, 1),
            "max_poll_age_seconds": round(max(ages), 1) if ages else None,
            "committed_offset": metric(port, COMMITTED, topic),
            "duplicate": metric(port, RECORDS, topic, "duplicate") or 0.0,
        }
        print(json.dumps(measurements, indent=2))  # noqa: T201
        if not ended:
            assert seconds_until_zero is not None
            assert seconds_until_zero < 30
            assert all(value == 0.0 for value in brokers[seconds_until_zero:])
    finally:
        for process in writers:
            stop_writer(process)
        compose("up", "-d", "--wait", "kafka", check=False)
        delete_topic(topic)

    rows = EventLog(open_local_catalog(tmp_path)).table.scan().to_arrow().to_pylist()
    ids = [row["event_id"] for row in rows]
    assert len(ids) == len(set(ids)) == 2 * BATCH


SPEC_PATH = ROOT / "feature_repo" / "specs" / "content_play_count_1h.yaml"
REDIS_URL = os.environ.get("FEATUREFORGE_REDIS_URL", "redis://127.0.0.1:6379/0")
OBSERVATION = datetime(2026, 1, 2, 12, tzinfo=UTC)


def feature_record(spec, entity: str, counts: dict[str, int], *, minutes: int = 0) -> str:
    observation = OBSERVATION + timedelta(minutes=minutes)
    data = {
        "feature_schema_version": "v1",
        "feature_name": spec.name,
        spec.keys[0]: entity,
        "observation_time": stamp(observation),
        "window_start_exclusive": stamp(observation - spec.window.size),
        **counts,
    }
    for name, expression in spec.derived.items():
        data[name] = evaluate_expression(expression, counts)
    return json.dumps(data, sort_keys=True, separators=(",", ":"))


def create_feature_topic(topic: str) -> None:
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    futures = admin.create_topics(
        [
            NewTopic(
                topic,
                num_partitions=1,
                replication_factor=1,
                config={"message.timestamp.type": "LogAppendTime"},
            )
        ],
        request_timeout=15,
        operation_timeout=15,
    )
    futures[topic].result(timeout=30)


def start_materializer(topic: str, group_id: str, key_prefix: str, port: int, log: Path):
    return subprocess.Popen(  # noqa: S603
        [
            sys.executable,
            "-m",
            "featureforge.streaming.materialize_spec",
            "--spec",
            str(SPEC_PATH),
            "--bootstrap-servers",
            BOOTSTRAP_SERVERS,
            "--redis-url",
            REDIS_URL,
            "--topic",
            topic,
            "--group-id",
            group_id,
            "--key-prefix",
            key_prefix,
            "--commit-every",
            "1",
            "--metrics-port",
            str(port),
        ],
        stdout=subprocess.DEVNULL,
        stderr=log.open("w"),
    )


def test_the_materializer_after_a_broker_outage_longer_than_the_poll_alert(tmp_path):
    spec = load_spec(SPEC_PATH)
    run_id = uuid4().hex
    topic = f"featureforge-stream.drill-broker-outage.{run_id}"
    key_prefix = f"featureforge-stream:drill:broker-outage:{run_id}"
    group_id = f"drill-materializer-{run_id}"
    first_log = tmp_path / "materializer.log"
    log = first_log
    port = free_port()
    after_outage = [
        feature_record(spec, "content_000001", {"play_count": 4}, minutes=1),
        feature_record(spec, "content_000002", {"play_count": 7}),
    ]
    create_feature_topic(topic)
    produce(topic, [feature_record(spec, "content_000001", {"play_count": 1})])
    process = start_materializer(topic, group_id, key_prefix, port, log)
    processes = [process]
    client = Redis.from_url(
        REDIS_URL, decode_responses=True, socket_connect_timeout=3, socket_timeout=3
    )
    try:
        wait_for(
            lambda: (
                (metric(port, COMMITTED, topic) or 0.0) >= 1
                and metric(port, BROKERS_UP, topic) == 1.0
            ),
            90,
            "the first record and a gauge of 1",
            process,
            log,
        )

        compose("stop", "kafka")
        ages, brokers, ended_after = sample_outage(process, port, topic, OUTAGE_SECONDS)
        compose("up", "-d", "--wait", "kafka")
        wait_for_broker(120)

        ended = process.poll() is not None
        returncode = process.returncode
        if ended:
            port = free_port()
            log = tmp_path / "materializer-restarted.log"
            process = start_materializer(topic, group_id, key_prefix, port, log)
            processes.append(process)

        gauge_wait_started = time.monotonic()
        wait_for(
            lambda: metric(port, BROKERS_UP, topic) == 1.0,
            60,
            "the gauge of the brokers",
            process,
            log,
        )
        gauge_back_after = time.monotonic() - gauge_wait_started

        produce_when_possible(topic, after_outage, 60)
        wait_for(
            lambda: (metric(port, COMMITTED, topic) or 0.0) >= 3,
            120,
            "the committed offset",
            process,
            log,
        )

        seconds_until_zero = next((i for i, value in enumerate(brokers) if value == 0.0), None)
        last_lines = first_log.read_text().strip().splitlines()[-1:]
        measurements = {
            "component": "materializer",
            "outage_seconds": OUTAGE_SECONDS,
            "process_ended": ended,
            "ended_after_seconds": None if ended_after is None else round(ended_after, 1),
            "returncode": returncode,
            "first_process_last_log_line": last_lines[0][:200] if last_lines else None,
            "polls_sampled": len(ages),
            "max_poll_age_seconds": round(max(ages), 1) if ages else None,
            "brokers_up_samples": len(brokers),
            "seconds_until_zero_brokers": seconds_until_zero,
            "gauge_back_after_seconds": round(gauge_back_after, 1),
            "committed_offset": metric(port, COMMITTED, topic),
            "written": metric(port, RECORDS, topic, "written"),
        }
        print(json.dumps(measurements, indent=2))  # noqa: T201
        if not ended:
            assert seconds_until_zero is not None
            assert seconds_until_zero < 30
            assert all(value == 0.0 for value in brokers[seconds_until_zero:])
            assert measurements["written"] == 3.0

        store = RedisSpecStore(client, spec, key_prefix=key_prefix)
        assert store.read("content_000001") == parse_feature_record(after_outage[0], spec)
        assert store.read("content_000002") == parse_feature_record(after_outage[1], spec)
    finally:
        for running in processes:
            stop_writer(running)
        compose("up", "-d", "--wait", "kafka", check=False)
        keys = list(client.scan_iter(match=f"{key_prefix}:*"))
        if keys:
            client.delete(*keys)
        client.close()
        delete_topic(topic)
