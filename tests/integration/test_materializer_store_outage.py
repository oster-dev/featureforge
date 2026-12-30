"""Drills: the materializer across a stopped online store.

The materializer ends at its first failed write, and nothing restarts it. The drill records how
fast it ends and how, and what the next run does with the offset that was committed.
Start Kafka and the store first: docker compose up -d kafka redis, or
docker compose --profile cassandra up -d cassandra.
Run it alone, because it stops the shared store.
Set FEATUREFORGE_DRILL_ALERT=1 to run the materializer on the scrape port 9101 of Prometheus and to
measure when StreamCommandStopped fires. The alert then stays active for a day, because it ends
one day after the last scrape.
"""

import contextlib
import json
import os
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import pytest
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from redis import Redis

from featureforge.spec.loader import load_spec
from featureforge.spec.reference import evaluate_expression
from featureforge.streaming.cassandra_connection import open_session
from featureforge.streaming.cassandra_schema import TABLE
from featureforge.streaming.contracts.feature_record import stamp
from featureforge.streaming.spec_store import RedisSpecStore

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[2]
BOOTSTRAP_SERVERS = "127.0.0.1:9092"
REDIS_URL = "redis://127.0.0.1:6379/0"
CASSANDRA_HOST = os.environ.get("FEATUREFORGE_CASSANDRA_HOST", "127.0.0.1")
SPEC_PATH = ROOT / "feature_repo" / "specs" / "content_play_count_1h.yaml"
OBSERVATION = datetime(2026, 1, 2, 12, tzinfo=UTC)
COMMIT_EVERY = 100
BEFORE = 650
AFTER = 400
ENDS_WITHIN = 60.0
PROMETHEUS_URL = os.environ.get("FEATUREFORGE_PROMETHEUS_URL", "http://127.0.0.1:9090")
SCRAPE_PORT = 9101
ALERT_WAIT = 300


def record_json(spec, entity):
    counts = {"play_count": 1}
    data = {
        "feature_schema_version": "v1",
        "feature_name": spec.name,
        spec.keys[0]: entity,
        "observation_time": stamp(OBSERVATION),
        "window_start_exclusive": stamp(OBSERVATION - spec.window.size),
        **counts,
    }
    for name, expression in spec.derived.items():
        data[name] = evaluate_expression(expression, counts)
    return json.dumps(data, sort_keys=True, separators=(",", ":"))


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

    def on_delivery(error, _message):
        if error is not None:
            errors.append(str(error))

    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    for value in payloads:
        producer.produce(topic, value=value.encode("utf-8"), on_delivery=on_delivery)
    assert producer.flush(15) == 0, "Kafka producer still has pending messages"
    assert not errors, f"Kafka delivery failed: {errors}"


def prometheus(path):
    with urllib.request.urlopen(f"{PROMETHEUS_URL}{path}", timeout=5) as response:  # noqa: S310
        return json.load(response)["data"]


def scraped_up():
    query = urllib.parse.quote('up{job="materializer"}')
    result = prometheus(f"/api/v1/query?query={query}")["result"]
    return any(item["value"][1] == "1" for item in result)


def stopped_alert_state():
    alerts = prometheus("/api/v1/alerts")["alerts"]
    states = [a["state"] for a in alerts if a["labels"].get("alertname") == "StreamCommandStopped"]
    if "firing" in states:
        return "firing"
    return "pending" if states else None


class Store:
    """The online store of one backend: reading it, stopping it and starting it."""

    def __init__(self, backend, spec, keyspace):
        self.backend = backend
        self.spec = spec
        self.keyspace = keyspace
        self.profile = ["--profile", "cassandra"] if backend == "cassandra" else []
        self.client = None
        self.keys = None
        self.session = None
        self._session_context = None

    def connect(self):
        self.close()
        if self.backend == "redis":
            self.client = Redis.from_url(REDIS_URL, socket_timeout=3, socket_connect_timeout=3)
            self.client.ping()
            self.keys = RedisSpecStore(self.client, self.spec)
        else:
            self._session_context = open_session(CASSANDRA_HOST)
            self.session = self._session_context.__enter__()

    def close(self):
        with contextlib.suppress(Exception):
            if self._session_context is not None:
                self._session_context.__exit__(None, None, None)
        with contextlib.suppress(Exception):
            if self.client is not None:
                self.client.close()
        self.client = self.keys = self.session = self._session_context = None

    def present(self, entity):
        try:
            if self.backend == "redis":
                return bool(self.client.exists(self.keys.key_for(entity)))
            row = self.session.execute(
                f"SELECT payload FROM {self.keyspace}.{TABLE} "
                "WHERE entity_key = %s AND entity_value = %s AND feature = %s",
                (self.spec.keys[0], entity, f"v{self.spec.version}:{self.spec.name}"),
            ).one()
        except Exception:
            return False
        return row is not None

    def compose(self, *arguments):
        subprocess.run(  # noqa: S603
            ["docker", "compose", *self.profile, *arguments],  # noqa: S607
            cwd=ROOT,
            check=True,
            timeout=180,
        )

    def stop(self):
        self.close()
        self.compose("stop", "-t", "60", self.backend)

    def start(self):
        self.compose("start", self.backend)

    def wait_ready(self, timeout):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                self.connect()
            except Exception:
                time.sleep(1)
            else:
                return
        pytest.fail(f"the {self.backend} store did not answer within {timeout} s")


def wait_until(predicate, timeout, what, process, log):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        if process.poll() is not None:
            pytest.fail(
                f"the materializer ended with code {process.returncode} while waiting for "
                f"{what}\n{log.read_text()[-2000:]}"
            )
        time.sleep(0.5)
    pytest.fail(f"timeout while waiting for {what}\n{log.read_text()[-2000:]}")


@pytest.mark.parametrize("backend", ["redis", "cassandra"])
def test_the_materializer_ends_at_a_stopped_store_and_resumes_at_its_offset(backend, tmp_path):
    run_id = uuid4().hex
    text = SPEC_PATH.read_text()
    assert text.count("store: redis") == 1, "the spec must name redis exactly once"
    spec_file = tmp_path / SPEC_PATH.name
    spec_file.write_text(
        text if backend == "redis" else text.replace("store: redis", "store: cassandra")
    )
    spec = load_spec(spec_file)
    topic = f"featureforge-stream.drill.materializer-store-outage.{backend}.{run_id}"
    keyspace = f"ff_drill_{run_id[:12]}"
    entities = [f"drill_{run_id[:8]}_{n:05d}" for n in range(BEFORE + AFTER)]
    log = tmp_path / "materializer.log"
    arguments = [
        sys.executable,
        "-m",
        "featureforge.streaming.materialize_spec",
        "--spec",
        str(spec_file),
        "--bootstrap-servers",
        BOOTSTRAP_SERVERS,
        "--topic",
        topic,
        "--group-id",
        f"drill-store-outage-{run_id}",
        "--commit-every",
        str(COMMIT_EVERY),
        "--cassandra-host",
        CASSANDRA_HOST,
        "--keyspace",
        keyspace,
    ]
    store = Store(backend, spec, keyspace)
    measure_alert = bool(os.environ.get("FEATUREFORGE_DRILL_ALERT"))
    first_arguments = (
        [*arguments, "--metrics-port", str(SCRAPE_PORT), "--metrics-host", "0.0.0.0"]  # noqa: S104
        if measure_alert
        else arguments
    )
    process = None
    try:
        store.connect()
        create_topic(topic)
        produce(topic, [record_json(spec, entity) for entity in entities[:BEFORE]])
        process = subprocess.Popen(  # noqa: S603
            first_arguments, stdout=subprocess.DEVNULL, stderr=log.open("w")
        )
        wait_until(lambda: store.present(entities[BEFORE - 1]), 90, "the first batch", process, log)

        if measure_alert:
            wait_until(scraped_up, 90, "Prometheus to scrape the materializer", process, log)
            wait_until(
                lambda: stopped_alert_state() is None,
                60,
                "the alert from earlier runs to resolve",
                process,
                log,
            )
        store.stop()
        stopped = time.monotonic()
        produce(topic, [record_json(spec, entity) for entity in entities[BEFORE:]])
        while process.poll() is None and time.monotonic() - stopped < 120:
            time.sleep(0.2)
        ended_after = time.monotonic() - stopped
        assert process.poll() is not None, "the materializer still runs 120 s after the stop"
        assert process.returncode != 0
        assert "Materialization failed" in log.read_text()
        alert = {}
        if measure_alert:
            while time.monotonic() - stopped < ALERT_WAIT:
                state = stopped_alert_state()
                if state is not None and state not in alert:
                    alert[state] = round(time.monotonic() - stopped, 1)
                if state == "firing":
                    break
                time.sleep(2)
            assert "firing" in alert, (
                f"StreamCommandStopped did not fire in {ALERT_WAIT} s: {alert}"
            )

        store.start()
        started = time.monotonic()
        store.wait_ready(180)
        store_back = time.monotonic() - started

        completed = subprocess.run(  # noqa: S603
            [*arguments, "--bounded"],
            capture_output=True,
            text=True,
            check=False,
            timeout=180,
        )
        assert completed.returncode == 0, completed.stderr[-2000:]
        results = json.loads(completed.stdout)["store_results"]
        missing = [entity for entity in entities if not store.present(entity)]

        sys.stderr.write(
            json.dumps(
                {
                    "backend": backend,
                    "ended_after_s": round(ended_after, 1),
                    "exit_code": process.returncode,
                    "error": log.read_text().strip().splitlines()[-1][:200],
                    "store_back_s": round(store_back, 1),
                    "second_run": results,
                    "replays_expected": 0,
                    "alert_after_stop_s": alert,
                    "missing": len(missing),
                }
            )
            + "\n"
        )
        assert ended_after < ENDS_WITHIN
        assert not missing, f"{len(missing)} entities are missing, for example {missing[:3]}"
        # The failed write settles the offset, so the second run replays nothing.
        assert results == {"written": AFTER}, results
    finally:
        if process is not None and process.poll() is None:
            process.kill()
        with contextlib.suppress(Exception):
            store.start()
            store.wait_ready(180)
            if backend == "cassandra":
                store.session.execute(f"DROP KEYSPACE IF EXISTS {keyspace}")
            else:
                store.client.delete(*[store.keys.key_for(entity) for entity in entities])
        store.close()
        delete_topic(topic)
