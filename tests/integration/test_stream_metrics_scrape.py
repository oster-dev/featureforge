"""A running materializer serves its metrics, and they match what it did (E1-1)."""

import contextlib
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from prometheus_client.parser import text_string_to_metric_families
from redis import Redis

from featureforge.spec.loader import load_spec
from featureforge.spec.reference import evaluate_expression
from featureforge.streaming.contracts.feature_record import stamp

pytestmark = pytest.mark.integration

BOOTSTRAP_SERVERS = "127.0.0.1:9092"
REDIS_URL = os.environ.get("FEATUREFORGE_REDIS_URL", "redis://127.0.0.1:6379/0")
SPEC_PATH = (
    Path(__file__).resolve().parents[2] / "feature_repo" / "specs" / "content_play_count_1h.yaml"
)
OBSERVATION = datetime(2026, 1, 2, 12, tzinfo=UTC)


def record_json(spec, entity, counts, *, minutes=0):
    import json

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


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def scrape(port):
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=2) as response:
        text = response.read().decode()
    return {
        (sample.name, tuple(sorted(sample.labels.items()))): sample.value
        for family in text_string_to_metric_families(text)
        for sample in family.samples
    }


def wait_for_progress(process, port, topic, stderr, timeout=90):
    deadline = time.monotonic() + timeout
    samples = {}
    while time.monotonic() < deadline:
        assert process.poll() is None, "materializer stopped"
        with contextlib.suppress(OSError):
            samples = scrape(port)
            key = (
                "featureforge_stream_committed_offset",
                (("component", "materializer"), ("topic", topic)),
            )
            lag_key = ("featureforge_stream_consumer_lag_records", key[1])
            if samples.get(key) == 6 and samples.get(lag_key) == 0:
                return samples
        time.sleep(0.5)
    stderr.seek(0)
    raise AssertionError(
        f"no progress in {timeout}s\nsamples={samples}\nstderr={stderr.read().decode()}"
    )


def test_the_materializer_serves_metrics_that_match_its_work():
    spec = load_spec(SPEC_PATH)
    run_id = uuid4().hex
    topic = f"featureforge-stream.integration.stream-metrics.{run_id}"
    key_prefix = f"featureforge-stream:integration:stream-metrics:{run_id}"
    port = free_port()
    messages = [
        record_json(spec, "content_000001", {"play_count": 1}),
        record_json(spec, "content_000001", {"play_count": 2}),
        record_json(spec, "content_000001", {"play_count": 2}),
        record_json(spec, "content_000002", {"play_count": 7}),
        record_json(spec, "content_000001", {"play_count": 1}, minutes=1),
        record_json(spec, "content_000001", {"play_count": 9}),
    ]
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    process = None
    started = time.time()

    with (
        Redis.from_url(REDIS_URL, decode_responses=True, socket_connect_timeout=3) as client,
        tempfile.TemporaryFile() as stderr,
    ):
        try:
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
            for future in futures.values():
                future.result(timeout=30)
            producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
            for text in messages:
                producer.produce(topic, value=text.encode("utf-8"))
            assert producer.flush(15) == 0

            process = subprocess.Popen(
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
                    f"stream-metrics-{run_id}",
                    "--key-prefix",
                    key_prefix,
                    "--commit-every",
                    "1",
                    "--metrics-port",
                    str(port),
                ],
                stdout=subprocess.DEVNULL,
                stderr=stderr,
            )
            samples = wait_for_progress(process, port, topic, stderr)
        finally:
            if process is not None:
                process.terminate()
                with contextlib.suppress(Exception):
                    process.wait(timeout=10)
                if process.poll() is None:
                    process.kill()
            keys = list(client.scan_iter(match=f"{key_prefix}:*"))
            if keys:
                client.delete(*keys)
            with contextlib.suppress(Exception):
                for future in admin.delete_topics([topic], operation_timeout=15).values():
                    future.result(timeout=30)

    base = (("component", "materializer"), ("topic", topic))
    records = "featureforge_stream_records_total"
    assert (
        samples[
            (records, (("component", "materializer"), ("outcome", "written"), ("topic", topic)))
        ]
        == 4
    )
    assert (
        samples[
            (records, (("component", "materializer"), ("outcome", "unchanged"), ("topic", topic)))
        ]
        == 1
    )
    assert (
        samples[(records, (("component", "materializer"), ("outcome", "stale"), ("topic", topic)))]
        == 1
    )
    assert samples[("featureforge_stream_consumer_lag_records", base)] == 0
    assert (
        started - 5
        <= samples[("featureforge_stream_last_record_timestamp_seconds", base)]
        <= time.time() + 5
    )
    assert 0 <= samples[("featureforge_stream_record_age_seconds", base)] < 300
