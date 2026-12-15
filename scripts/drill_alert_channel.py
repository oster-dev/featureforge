"""Drill: the Alertmanager delivers a firing and a resolved alert to Slack and to the sink.

    docker compose -f docker-compose.yml -f docker/compose.alerts.yml up -d alertmanager alert-sink
    python scripts/drill_alert_channel.py

The proof is the notification counter of the Alertmanager for the slack integration and the
payloads that the alert sink received. The script prints a JSON report and exits with 1 if a
check fails. It sends one synthetic alert and does not touch the other services.
"""

from __future__ import annotations

import json
import re
import sys
import time
import urllib.request
import uuid
from datetime import UTC, datetime

ALERTMANAGER = "http://127.0.0.1:9093"
SINK = "http://127.0.0.1:9095"


def get(url: str) -> str:
    with urllib.request.urlopen(url, timeout=5) as response:
        return response.read().decode()


def counter(name: str, integration: str) -> float:
    pattern = rf'^{name}\{{[^}}]*integration="{integration}"[^}}]*\}} ([0-9.e+]+)$'
    match = re.search(pattern, get(f"{ALERTMANAGER}/metrics"), re.M)
    return float(match.group(1)) if match else 0.0


def post(alert: dict) -> None:
    request = urllib.request.Request(
        f"{ALERTMANAGER}/api/v2/alerts",
        data=json.dumps([alert]).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    urllib.request.urlopen(request, timeout=5).read()


def wait(check, seconds: float) -> float | None:
    start = time.monotonic()
    while time.monotonic() - start < seconds:
        try:
            if check():
                return round(time.monotonic() - start, 1)
        except OSError:
            pass
        time.sleep(1)
    return None


def sink_has(name: str, status: str) -> bool:
    payloads = json.loads(get(f"{SINK}/alerts"))
    return any(
        p.get("status") == status
        and any(a.get("labels", {}).get("alertname") == name for a in p.get("alerts", []))
        for p in payloads
    )


def main() -> int:
    name = f"DrillAlertChannel{uuid.uuid4().hex[:6]}"
    base = {
        "labels": {"alertname": name, "severity": "warning"},
        "annotations": {"summary": "Drill: delivery of a firing and a resolved alert"},
    }
    sent0 = counter("alertmanager_notifications_total", "slack")
    failed0 = counter("alertmanager_notifications_failed_total", "slack")
    started = datetime.now(UTC)
    post({**base, "startsAt": started.isoformat()})
    firing_s = wait(lambda: counter("alertmanager_notifications_total", "slack") > sent0, 90)
    sent1 = counter("alertmanager_notifications_total", "slack")
    sink_firing = wait(lambda: sink_has(name, "firing"), 30)

    post({**base, "startsAt": started.isoformat(), "endsAt": datetime.now(UTC).isoformat()})
    resolved_s = wait(lambda: counter("alertmanager_notifications_total", "slack") > sent1, 120)
    sink_resolved = wait(lambda: sink_has(name, "resolved"), 30)
    failed1 = counter("alertmanager_notifications_failed_total", "slack")

    report = {
        "alertname": name,
        "slack_firing_after_s": firing_s,
        "slack_resolved_after_s": resolved_s,
        "sink_firing_after_s": sink_firing,
        "sink_resolved_after_s": sink_resolved,
        "slack_failed_notifications": failed1 - failed0,
    }
    ok = None not in (firing_s, resolved_s, sink_firing, sink_resolved) and failed1 == failed0
    report["result"] = "ok" if ok else "failed"
    print(json.dumps(report, indent=2))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
