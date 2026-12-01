"""Prometheus scrapes the Flink metrics of the JobManager and the TaskManager.

Needs the default Compose stack: docker compose up -d --build
"""

import json
import time
import urllib.parse
import urllib.request

import pytest

pytestmark = pytest.mark.integration

PROMETHEUS = "http://127.0.0.1:9090"


def _query(expression: str) -> list[dict]:
    url = f"{PROMETHEUS}/api/v1/query?" + urllib.parse.urlencode({"query": expression})
    with urllib.request.urlopen(url, timeout=5) as response:
        return json.load(response)["data"]["result"]


def _wait_for(expression: str, seconds: float = 120.0) -> list[dict]:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            result = _query(expression)
        except OSError:
            result = []
        if result:
            return result
        time.sleep(3)
    return []


@pytest.mark.parametrize("job", ["flink-jobmanager", "flink-taskmanager"])
def test_prometheus_scrapes_the_reporter_of_the_service(job):
    assert _wait_for(f'up{{job="{job}"}} == 1'), f"Prometheus does not scrape {job}"


def test_the_jobmanager_reports_the_number_of_running_jobs():
    assert _wait_for("flink_jobmanager_numRunningJobs"), "no flink_jobmanager_numRunningJobs"


def test_the_taskmanager_reports_its_memory():
    assert _wait_for("flink_taskmanager_Status_JVM_Memory_Heap_Used"), (
        "no TaskManager memory metric"
    )
