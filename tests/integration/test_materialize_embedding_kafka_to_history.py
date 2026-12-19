"""The embedding materializer from Kafka to Redis and the history table (ADR-030)."""

import contextlib
import json
import math
import os
import signal
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from redis import Redis

from featureforge.spec.embedding_model import load_embedding_spec
from featureforge.streaming.contracts.embedding_record import EmbeddingRecord
from featureforge.streaming.embedding_history import EmbeddingHistory
from featureforge.streaming.embedding_store import RedisEmbeddingStore
from featureforge.streaming.history import open_local_catalog

pytestmark = pytest.mark.integration

BOOTSTRAP_SERVERS = "127.0.0.1:9092"
REDIS_URL = os.environ.get("FEATUREFORGE_REDIS_URL", "redis://127.0.0.1:6379/0")
SPEC_PATH = (
    Path(__file__).resolve().parents[2] / "feature_repo" / "embeddings" / "user_embedding.yaml"
)
SPEC = load_embedding_spec(SPEC_PATH)
OBSERVATION = datetime(2026, 1, 2, 12, tzinfo=UTC)


def unit_vector(seed):
    raw = [i + 1 + seed for i in range(SPEC.embedding.dim)]
    norm = math.sqrt(sum(value * value for value in raw))
    return tuple(value / norm for value in raw)


def record_json(entity, seed, observation):
    return EmbeddingRecord(
        feature_name=SPEC.name,
        entity_key=SPEC.entity,
        entity_value=entity,
        model_version=SPEC.embedding.model_version,
        observation_time=observation,
        vector=unit_vector(seed),
    ).to_json()


def create_topic(topic):
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    futures = admin.create_topics(
        [NewTopic(topic, num_partitions=1, replication_factor=1)],
        request_timeout=15,
        operation_timeout=15,
    )
    futures[topic].result(timeout=30)


def delete_topic(topic):
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    with contextlib.suppress(Exception):
        admin.delete_topics([topic], operation_timeout=15)[topic].result(timeout=30)


def produce(topic, payloads):
    errors = []

    def on_delivery(error, message):
        if error is not None:
            errors.append(str(error))

    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    for value in payloads:
        producer.produce(topic, value=value.encode("utf-8"), on_delivery=on_delivery)
    assert producer.flush(15) == 0, "Kafka producer still has pending messages"
    assert not errors, f"Kafka delivery failed: {errors}"


def committed_offset(topic, group_id):
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP_SERVERS, "group.id": group_id})
    try:
        return consumer.committed([TopicPartition(topic, 0)], timeout=10)[0].offset
    finally:
        consumer.close()


def run_materializer(topic, key_prefix, group_id, history_root):
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "featureforge.streaming.materialize_embedding",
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
            "--history-root",
            str(history_root),
            "--bounded",
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert completed.returncode == 0, (
        f"materializer failed\nstdout={completed.stdout}\nstderr={completed.stderr}"
    )
    return json.loads(completed.stdout)["store_results"]


def history_rows(history):
    rows = history.table.scan().to_arrow().to_pylist()
    return sorted(rows, key=lambda row: (row[SPEC.entity], row["observation_time"]))


def test_vectors_reach_redis_and_history_and_survive_a_replay(tmp_path):
    run_id = uuid4().hex
    topic = f"embeddings.test-history.{run_id}.v1"
    key_prefix = f"featureforge-stream:test:embedding:{run_id}"
    group_id = f"embedding-materializer-{run_id}"
    later = OBSERVATION + timedelta(minutes=5)
    older = OBSERVATION - timedelta(hours=1)

    create_topic(topic)
    redis_client = Redis.from_url(REDIS_URL, decode_responses=True)
    try:
        produce(
            topic,
            [
                record_json("user_000001", 0.0, OBSERVATION),
                record_json("user_000002", 2.0, OBSERVATION),
                record_json("user_000001", 1.0, later),
                record_json("user_000001", 5.0, older),
            ],
        )

        first = run_materializer(topic, key_prefix, group_id, tmp_path)

        assert first == {"written": 3, "stale": 1}
        assert committed_offset(topic, group_id) == 4

        store = RedisEmbeddingStore(redis_client, SPEC, key_prefix=key_prefix)
        newest = store.read("user_000001")
        assert newest is not None
        assert newest.observation_time == later
        assert newest.vector == pytest.approx(unit_vector(1.0), rel=1e-6)
        other = store.read("user_000002")
        assert other is not None
        assert other.vector == pytest.approx(unit_vector(2.0), rel=1e-6)

        history = EmbeddingHistory(open_local_catalog(tmp_path), SPEC)
        rows = history_rows(history)
        assert [(row[SPEC.entity], row["observation_time"]) for row in rows] == [
            ("user_000001", OBSERVATION),
            ("user_000001", later),
            ("user_000002", OBSERVATION),
        ]
        assert all(row["published_at"].tzinfo is not None for row in rows)
        as_of = history.read_as_of(["user_000001"], datetime.now(UTC) + timedelta(minutes=1))
        assert as_of["user_000001"].observation_time == later

        restart = run_materializer(topic, key_prefix, group_id, tmp_path)

        assert restart == {}
        assert committed_offset(topic, group_id) == 4
        assert len(history_rows(history)) == 3

        replay = run_materializer(topic, key_prefix, f"{group_id}-replay", tmp_path)

        assert replay == {"stale": 2, "unchanged": 2}
        assert len(history_rows(history)) == 3
    finally:
        for key in redis_client.scan_iter(match=f"{key_prefix}:*"):
            redis_client.delete(key)
        redis_client.close()
        delete_topic(topic)


def start_materializer(topic, key_prefix, group_id, history_root, *extra):
    return subprocess.Popen(
        [
            sys.executable,
            "-m",
            "featureforge.streaming.materialize_embedding",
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
            "--history-root",
            str(history_root),
            *extra,
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def wait_for(condition, timeout=40.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.5)
    return False


def stop_materializer(process):
    process.send_signal(signal.SIGTERM)
    stdout, stderr = process.communicate(timeout=30)
    assert process.returncode == 0, f"materializer failed\nstdout={stdout}\nstderr={stderr}"


@pytest.mark.parametrize(
    ("extra", "stop_first"),
    [
        (["--commit-every", "1000", "--commit-interval-seconds", "1"], False),
        (["--commit-every", "1000", "--commit-interval-seconds", "3600"], True),
    ],
    ids=["interval-settles-an-idle-run", "sigterm-settles-pending-work"],
)
def test_a_running_materializer_settles_history_and_offset(tmp_path, extra, stop_first):
    run_id = uuid4().hex
    topic = f"embeddings.test-settle.{run_id}.v1"
    key_prefix = f"featureforge-stream:test:embedding:{run_id}"
    group_id = f"embedding-materializer-{run_id}"

    create_topic(topic)
    redis_client = Redis.from_url(REDIS_URL, decode_responses=True)
    process = None
    try:
        produce(
            topic,
            [
                record_json("user_000001", 0.0, OBSERVATION),
                record_json("user_000002", 2.0, OBSERVATION),
            ],
        )
        process = start_materializer(topic, key_prefix, group_id, tmp_path, *extra)
        store = RedisEmbeddingStore(redis_client, SPEC, key_prefix=key_prefix)
        assert wait_for(lambda: store.read("user_000002") is not None)

        if stop_first:
            assert committed_offset(topic, group_id) < 0
            stop_materializer(process)
        else:
            assert wait_for(lambda: committed_offset(topic, group_id) == 2)

        assert committed_offset(topic, group_id) == 2
        history = EmbeddingHistory(open_local_catalog(tmp_path), SPEC)
        assert [row[SPEC.entity] for row in history_rows(history)] == ["user_000001", "user_000002"]
    finally:
        if process is not None and process.poll() is None:
            stop_materializer(process)
        for key in redis_client.scan_iter(f"{key_prefix}*"):
            redis_client.delete(key)
        redis_client.close()
        delete_topic(topic)
