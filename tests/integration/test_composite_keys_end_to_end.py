"""Prove that a spec with several entity keys reaches Redis and the service (ADR-022).

user_content_play_count_1h keys its records by user_id and content_id. Events go through the
validation job, the generic spec-driven Flink job and the generic materializer. The values are
read back through the generic store and through the feature service.
"""

import contextlib
import json
import os
import subprocess
import sys
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from pyspark.sql import functions as F
from redis import Redis

from featureforge.feature_service import FeatureRef, FeatureServer
from featureforge.spec.entity_key import encode_entity_value
from featureforge.spec.loader import load_spec
from featureforge.spec.spark_backfill import backfill_spec, observations_to_frame
from featureforge.streaming.contracts.events import InteractionEventV1
from featureforge.streaming.event_log import open_event_table, pinned_events_snapshot_id
from featureforge.streaming.events_spark import read_events
from featureforge.streaming.history import open_local_catalog
from featureforge.streaming.published_spark import create_history_session
from featureforge.streaming.spec_store import RedisSpecStore

pytestmark = pytest.mark.integration

BOOTSTRAP_SERVERS = "127.0.0.1:9092"
KAFKA_IN_COMPOSE = "kafka:29092"
REDIS_URL = os.environ.get("FEATUREFORGE_REDIS_URL", "redis://127.0.0.1:6379/0")
SPEC_PATH = (
    Path(__file__).resolve().parents[2] / "fixtures" / "specs" / "user_content_play_count_1h.yaml"
)
CONTAINER_SPEC = "/opt/flink/fixture-specs/user_content_play_count_1h.yaml"


def compose(*arguments, timeout=600):
    return subprocess.run(
        ["docker", "compose", *arguments],
        check=False,
        text=True,
        capture_output=True,
        timeout=timeout,
    )


def run_in_jobmanager(script, arguments, description):
    completed = compose(
        "exec", "-T", "jobmanager", "python", f"/opt/flink/jobs/{script}", *arguments
    )
    assert completed.returncode == 0, (
        f"{description} failed:\nstdout:\n{completed.stdout}\nstderr:\n{completed.stderr}"
    )


def create_topics(topics):
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    futures = admin.create_topics(
        [
            NewTopic(
                topic,
                num_partitions=1,
                replication_factor=1,
                config={"message.timestamp.type": "LogAppendTime"},
            )
            for topic in topics
        ]
    )
    for topic, future in futures.items():
        try:
            future.result()
        except Exception as error:
            if "TOPIC_ALREADY_EXISTS" not in str(error):
                raise RuntimeError(f"Could not create topic {topic!r}") from error


def publish(topic, events):
    errors = []

    def delivered(error, message):
        if error is not None:
            errors.append(str(error))

    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    for event in events:
        producer.produce(
            topic, value=event.model_dump_json().encode("utf-8"), on_delivery=delivered
        )
    assert producer.flush(15) == 0
    assert not errors, errors


def play(user_id, content_id, hour, minute, event_id=None):
    moment = datetime(2026, 1, 1, hour, minute, tzinfo=UTC)
    return InteractionEventV1(
        event_id=event_id or uuid.uuid4(),
        event_time=moment,
        ingested_at=moment,
        user_id=user_id,
        content_id=content_id,
        event_type="play",
        play_seconds=0,
        source="web",
        schema_version="v1",
    )


def run_materializer(topic, key_prefix, group_id):
    completed = subprocess.run(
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
            "--bounded",
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert completed.returncode == 0, (
        f"materializer failed\nstdout={completed.stdout}\nstderr={completed.stderr}"
    )
    return json.loads(completed.stdout)["store_results"]


def test_a_spec_with_two_entity_keys_reaches_redis_and_the_service():
    spec = load_spec(SPEC_PATH)
    run_id = uuid.uuid4().hex
    topics = {
        kind: f"featureforge-stream.integration.composite.{kind}.{run_id}"
        for kind in ("input", "validated", "rejected", "features", "late")
    }
    namespace = f"featureforge-stream:integration:composite:{run_id}"
    key_prefix = f"{namespace}:v{spec.version}:{spec.name}"

    duplicated = play("user_000002", "content_000001", 11, 40)
    events = [
        play("user_000001", "content_000001", 11, 30),
        play("user_000001", "content_000002", 11, 30),
        duplicated,
        duplicated,
    ]

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})

    with Redis.from_url(
        REDIS_URL,
        decode_responses=True,
        socket_connect_timeout=3,
        socket_timeout=3,
    ) as client:
        try:
            create_topics(list(topics.values()))
            publish(topics["input"], events)

            run_in_jobmanager(
                "validate_and_route_events.py",
                [
                    "--bootstrap-servers",
                    KAFKA_IN_COMPOSE,
                    "--input-topic",
                    topics["input"],
                    "--validated-topic",
                    topics["validated"],
                    "--rejected-topic",
                    topics["rejected"],
                    "--group-id",
                    f"validation-{run_id}",
                    "--bounded",
                ],
                "validation job",
            )
            run_in_jobmanager(
                "feature_from_spec.py",
                [
                    "--spec",
                    CONTAINER_SPEC,
                    "--bootstrap-servers",
                    KAFKA_IN_COMPOSE,
                    "--input-topic",
                    topics["validated"],
                    "--feature-topic",
                    topics["features"],
                    "--late-topic",
                    topics["late"],
                    "--group-id",
                    f"user-content-play-count-{run_id}",
                    "--job-name",
                    f"user-content-play-count-{run_id}",
                    "--bounded",
                ],
                "generic spec-driven job",
            )

            results = run_materializer(topics["features"], key_prefix, f"composite-{run_id}")

            # Three entities of 60 windows each: (u1, c1) and (u1, c2) from 11:30 to 12:29,
            # (u2, c1) from 11:40 to 12:39.
            assert set(results) <= {"written", "unchanged", "stale"}
            assert sum(results.values()) == 180

            store = RedisSpecStore(client, spec, key_prefix=key_prefix, composite_keys=True)

            def read(user, content):
                parts = {"user_id": user, "content_id": content}
                return store.read(encode_entity_value(spec.keys, parts))

            first = read("user_000001", "content_000001")
            assert first is not None
            assert first.counts == {"play_count": 1}
            assert first.observation_time == datetime(2026, 1, 1, 12, 29, tzinfo=UTC)

            other_content = read("user_000001", "content_000002")
            assert other_content is not None
            assert other_content.observation_time == datetime(2026, 1, 1, 12, 29, tzinfo=UTC)

            other_user = read("user_000002", "content_000001")
            assert other_user is not None
            assert other_user.counts == {"play_count": 1}
            assert other_user.observation_time == datetime(2026, 1, 1, 12, 39, tzinfo=UTC)

            assert read("user_000002", "content_000002") is None

            server = FeatureServer.for_redis(client, [spec], namespace=namespace)
            feature = [FeatureRef(spec.name)]
            known = [
                {"user_id": "user_000001", "content_id": "content_000001"},
                {"user_id": "user_000001", "content_id": "content_000002"},
                {"user_id": "user_000002", "content_id": "content_000002"},
            ]
            served = server.lookup(
                feature, known, reference_time=datetime(2026, 1, 1, 12, 30, tzinfo=UTC)
            )
            assert [entry.status for entry in served.entries] == ["ok", "ok", "missing"]
            assert [dict(entry.entity) for entry in served.entries] == known
            assert served.entries[0].values == {"play_count": 1}

            late = server.lookup(
                feature,
                [{"user_id": "user_000002", "content_id": "content_000001"}],
                reference_time=datetime(2026, 1, 1, 12, 40, tzinfo=UTC),
            )
            assert [entry.status for entry in late.entries] == ["ok"]

            assert run_materializer(topics["features"], key_prefix, f"composite-{run_id}") == {}

            replay = run_materializer(topics["features"], key_prefix, f"composite-replay-{run_id}")
            assert replay == {"stale": 177, "unchanged": 3}
            assert read("user_000001", "content_000001") == first
        finally:
            keys = list(client.scan_iter(match=f"{namespace}:*"))
            if keys:
                client.delete(*keys)
            with contextlib.suppress(Exception):
                for future in admin.delete_topics(
                    list(topics.values()), operation_timeout=15
                ).values():
                    future.result(timeout=30)


def micros(moment):
    return (moment - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(microseconds=1)


def publish_raw(topic, values):
    errors = []

    def delivered(error, message):
        if error is not None:
            errors.append(str(error))

    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    for value in values:
        producer.produce(topic, value=value, on_delivery=delivered)
    assert producer.flush(15) == 0
    assert not errors, errors


def run_event_writer(topic, group_id, root):
    completed = subprocess.run(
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
            "--bounded",
        ],
        check=False,
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert completed.returncode == 0, (
        f"event writer failed\nstdout={completed.stdout}\nstderr={completed.stderr}"
    )
    return json.loads(completed.stdout)["event_results"]


def test_redis_values_of_two_keys_equal_the_event_table_evaluation(tmp_path):
    spec = load_spec(SPEC_PATH)
    run_id = uuid.uuid4().hex
    topics = {
        kind: f"featureforge-stream.integration.composite-parity.{kind}.{run_id}"
        for kind in ("input", "validated", "rejected", "features", "late")
    }
    key_prefix = f"featureforge-stream:integration:composite-parity:{run_id}"

    shared = play("user_2", "content_a", 11, 45)
    events = [
        play("user_1", "content_a", 11, 30),
        play("user_1", "content_a", 11, 30),
        play("user_1", "content_b", 11, 30),
        play("user_2", "content_a", 10, 15),
        shared,
        shared,
        play("user_2", "content_b", 11, 30),
        play("user_2", "content_b", 11, 30),
        play("user_2", "content_b", 11, 30),
    ]
    payloads = [event.model_dump_json().encode("utf-8") for event in events]
    payloads.append(b"{not valid json")
    payloads.append(json.dumps({"event_id": str(uuid.uuid4())}).encode("utf-8"))

    expected = {
        ("user_1", "content_a"): (2, datetime(2026, 1, 1, 12, 29, tzinfo=UTC)),
        ("user_1", "content_b"): (1, datetime(2026, 1, 1, 12, 29, tzinfo=UTC)),
        ("user_2", "content_a"): (1, datetime(2026, 1, 1, 12, 44, tzinfo=UTC)),
        ("user_2", "content_b"): (3, datetime(2026, 1, 1, 12, 29, tzinfo=UTC)),
    }

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    with Redis.from_url(
        REDIS_URL,
        decode_responses=True,
        socket_connect_timeout=3,
        socket_timeout=3,
    ) as client:
        try:
            create_topics(list(topics.values()))
            publish_raw(topics["input"], payloads)

            run_in_jobmanager(
                "validate_and_route_events.py",
                [
                    "--bootstrap-servers",
                    KAFKA_IN_COMPOSE,
                    "--input-topic",
                    topics["input"],
                    "--validated-topic",
                    topics["validated"],
                    "--rejected-topic",
                    topics["rejected"],
                    "--group-id",
                    f"validation-{run_id}",
                    "--bounded",
                ],
                "validation job",
            )
            run_in_jobmanager(
                "feature_from_spec.py",
                [
                    "--spec",
                    CONTAINER_SPEC,
                    "--bootstrap-servers",
                    KAFKA_IN_COMPOSE,
                    "--input-topic",
                    topics["validated"],
                    "--feature-topic",
                    topics["features"],
                    "--late-topic",
                    topics["late"],
                    "--group-id",
                    f"user-content-parity-{run_id}",
                    "--job-name",
                    f"user-content-parity-{run_id}",
                    "--bounded",
                ],
                "generic spec-driven job",
            )
            run_materializer(topics["features"], key_prefix, f"composite-parity-{run_id}")

            store = RedisSpecStore(client, spec, key_prefix=key_prefix, composite_keys=True)
            redis_values = {
                pair: store.read(
                    encode_entity_value(spec.keys, dict(zip(spec.keys, pair, strict=True)))
                )
                for pair in expected
            }
            for pair, (count, observed) in expected.items():
                value = redis_values[pair]
                assert value is not None, pair
                assert value.counts == {"play_count": count}, pair
                assert value.observation_time == observed, pair

            results = run_event_writer(topics["input"], f"composite-writer-{run_id}", tmp_path)
            assert results.get("duplicate") == 1, results
            assert results.get("rejected_invalid_json") == 1, results
            assert results.get("rejected_event_contract_violation") == 1, results

            table = open_event_table(open_local_catalog(tmp_path))
            assert table.scan().to_arrow().num_rows == 8
            snapshot = pinned_events_snapshot_id(table)

            spark = create_history_session(tmp_path)
            try:
                observations = observations_to_frame(
                    spark,
                    spec,
                    [
                        (dict(zip(spec.keys, pair, strict=True)), value.observation_time)
                        for pair, value in redis_values.items()
                    ],
                )
                frame = backfill_spec(spec, read_events(spark, snapshot), observations).withColumn(
                    "observation_us", F.unix_micros("observation_time")
                )
                from_table = {
                    (row["user_id"], row["content_id"], row["observation_us"]): row["play_count"]
                    for row in frame.collect()
                }
            finally:
                spark.stop()

            for (user, content), value in redis_values.items():
                key = (user, content, micros(value.observation_time))
                assert from_table[key] == value.counts["play_count"], (user, content, from_table)
        finally:
            keys = list(client.scan_iter(match=f"{key_prefix}:*"))
            if keys:
                client.delete(*keys)
            with contextlib.suppress(Exception):
                for future in admin.delete_topics(
                    list(topics.values()), operation_timeout=15
                ).values():
                    future.result(timeout=30)
