"""A running event writer serves its metrics, and they match what it did (E1-1)."""

import contextlib
import json
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from uuid import uuid4

import pytest
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from prometheus_client.parser import text_string_to_metric_families

pytestmark = pytest.mark.integration

BOOTSTRAP_SERVERS = "127.0.0.1:9092"
COMPONENT = (("component", "event_writer"),)


def payload(number):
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


def wait_for_commit(process, port, topic, offset, stderr, timeout=90):
    base = (*COMPONENT, ("topic", topic))
    deadline = time.monotonic() + timeout
    samples = {}
    while time.monotonic() < deadline:
        assert process.poll() is None, "event writer stopped"
        with contextlib.suppress(OSError):
            samples = scrape(port)
            lag = samples.get(("featureforge_stream_consumer_lag_records", base))
            if samples.get(("featureforge_stream_committed_offset", base)) == offset and lag == 0:
                return samples
        time.sleep(0.5)
    stderr.seek(0)
    raise AssertionError(
        f"no progress in {timeout}s\nsamples={samples}\nstderr={stderr.read().decode()}"
    )


def stop(process):
    process.terminate()
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()


def test_the_event_writer_serves_metrics_that_match_its_work(tmp_path):
    topic = f"events.test-writer-metrics.{uuid4().hex}"
    port = free_port()
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    process = None
    started = time.time()

    with tempfile.TemporaryFile() as stderr:
        try:
            futures = admin.create_topics(
                [NewTopic(topic, num_partitions=1, replication_factor=1)],
                request_timeout=15,
                operation_timeout=15,
            )
            futures[topic].result(timeout=30)
            producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
            for value in [payload(1), payload(2), "{not json", payload(3)]:
                producer.produce(topic, value=value.encode("utf-8"))
            assert producer.flush(15) == 0

            process = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "featureforge.streaming.event_writer",
                    "--bootstrap-servers",
                    BOOTSTRAP_SERVERS,
                    "--topic",
                    topic,
                    "--group-id",
                    f"event-writer-metrics-{uuid4().hex}",
                    "--events-root",
                    str(tmp_path),
                    "--metrics-port",
                    str(port),
                ],
                stdout=subprocess.DEVNULL,
                stderr=stderr,
            )
            samples = wait_for_commit(process, port, topic, 4, stderr)
        finally:
            if process is not None:
                stop(process)
            with contextlib.suppress(Exception):
                admin.delete_topics([topic], operation_timeout=15)[topic].result(timeout=30)

    base = (*COMPONENT, ("topic", topic))
    records = "featureforge_stream_records_total"
    appended = (records, (*COMPONENT, ("outcome", "appended"), ("topic", topic)))
    rejected = (records, (*COMPONENT, ("outcome", "rejected_invalid_json"), ("topic", topic)))
    assert samples[appended] == 3
    assert samples[rejected] == 1
    assert (
        started - 5
        <= samples[("featureforge_stream_last_record_timestamp_seconds", base)]
        <= time.time() + 5
    )
    assert 0 <= samples[("featureforge_stream_record_age_seconds", base)] < 300
