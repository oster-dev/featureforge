"""Prometheus has loaded every alert rule of docker/prometheus/alerts.yml.

A container that started before a rule was added or changed keeps its old rules, and the alert
never fires. Fix: docker compose restart prometheus

Needs the default Compose stack: docker compose up -d --build
"""

import json
import re
import time
import urllib.request
from pathlib import Path

import pytest
import yaml

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[2]
PROMETHEUS = "http://127.0.0.1:9090"
UNITS = {"s": 1, "m": 60, "h": 3600}


def _seconds(duration: str | None) -> float:
    if not duration:
        return 0.0
    return float(sum(int(n) * UNITS[unit] for n, unit in re.findall(r"(\d+)([smh])", duration)))


def _declared() -> dict[str, float]:
    text = (ROOT / "docker" / "prometheus" / "alerts.yml").read_text()
    groups = yaml.safe_load(text)["groups"]
    return {
        rule["alert"]: _seconds(rule.get("for"))
        for group in groups
        for rule in group["rules"]
        if "alert" in rule
    }


def _loaded(seconds: float = 60.0) -> dict[str, dict]:
    deadline = time.monotonic() + seconds
    while True:
        try:
            with urllib.request.urlopen(
                f"{PROMETHEUS}/api/v1/rules?type=alert", timeout=5
            ) as response:
                groups = json.load(response)["data"]["groups"]
            return {r["name"]: r for g in groups for r in g["rules"]}
        except OSError:
            if time.monotonic() > deadline:
                raise
            time.sleep(3)


def test_prometheus_loaded_every_alert_rule_of_the_repository():
    missing = sorted(set(_declared()) - set(_loaded()))
    assert not missing, f"Prometheus did not load {missing}. Run: docker compose restart prometheus"


def test_the_loaded_rules_wait_as_long_as_the_declared_ones():
    loaded = _loaded()
    differing = {
        name: (declared, loaded[name]["duration"])
        for name, declared in _declared().items()
        if name in loaded and loaded[name]["duration"] != declared
    }
    assert not differing, (
        f"for: differs (declared, loaded): {differing}. Run: docker compose restart prometheus"
    )


def test_no_loaded_rule_fails_to_evaluate():
    broken = {name: r.get("lastError") for name, r in _loaded().items() if r["health"] == "err"}
    assert not broken, f"rules with an evaluation error: {broken}"
