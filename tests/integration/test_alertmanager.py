"""Prometheus sends its alerts to the Alertmanager, and the Alertmanager delivers them.

The second test posts an alert to the Alertmanager and waits until the alert sink of the
Compose stack has received the notification. A changed Prometheus configuration needs
docker compose restart prometheus.

Needs the default Compose stack: docker compose up -d --build
"""

import json
import time
import urllib.request
import uuid
from datetime import datetime, timedelta, timezone

import pytest

pytestmark = pytest.mark.integration

PROMETHEUS = "http://127.0.0.1:9090"
ALERTMANAGER = "http://127.0.0.1:9093"
SINK = "http://127.0.0.1:9095"


def _get(url: str):
    with urllib.request.urlopen(url, timeout=5) as response:
        return json.load(response)


def _wait(check, seconds: float, message: str):
    deadline = time.monotonic() + seconds
    while True:
        try:
            value = check()
            if value:
                return value
        except OSError:
            pass
        if time.monotonic() > deadline:
            raise AssertionError(message)
        time.sleep(2)


def test_prometheus_lists_the_alertmanager_as_active():
    def active():
        data = _get(f"{PROMETHEUS}/api/v1/alertmanagers")["data"]["activeAlertmanagers"]
        return [a["url"] for a in data if "alertmanager:9093" in a["url"]]

    _wait(
        active, 60, "Prometheus has no active Alertmanager. Run: docker compose restart prometheus"
    )


def test_alertmanager_delivers_a_firing_alert_to_the_sink():
    name = f"IntegrationTest{uuid.uuid4().hex[:8]}"
    now = datetime.now(timezone.utc)
    alert = {
        "labels": {"alertname": name, "severity": "warning"},
        "annotations": {"summary": "Integration test of the alert pipeline"},
        "startsAt": now.isoformat(),
        "endsAt": (now + timedelta(minutes=2)).isoformat(),
    }
    request = urllib.request.Request(
        f"{ALERTMANAGER}/api/v2/alerts",
        data=json.dumps([alert]).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    urllib.request.urlopen(request, timeout=5).close()

    def delivered():
        for payload in _get(f"{SINK}/alerts"):
            for item in payload.get("alerts", []):
                if item["labels"].get("alertname") == name and item["status"] == "firing":
                    return item
        return None

    item = _wait(delivered, 60, f"The alert sink did not receive {name}")
    assert item["labels"]["severity"] == "warning"
