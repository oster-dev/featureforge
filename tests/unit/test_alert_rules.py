"""The alert rules must be consistent with the service, the runbooks and their unit tests."""

import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
RULES = ROOT / "docker" / "prometheus" / "alerts.yml"
RULE_TESTS = ROOT / "docker" / "prometheus" / "alerts_test.yml"
RUNBOOK_BASE = "https://github.com/oster-dev/featureforge/blob/main/"


def _rules() -> list[dict]:
    config = yaml.safe_load(RULES.read_text())
    return [rule for group in config["groups"] for rule in group["rules"]]


def test_every_alert_has_a_severity_and_the_annotations_of_a_reader():
    for rule in _rules():
        assert rule["labels"]["severity"] in {"critical", "warning"}, rule["alert"]
        assert {"summary", "description", "runbook_url"} <= set(rule["annotations"]), rule["alert"]


def test_every_runbook_link_points_to_a_file_that_names_the_alert():
    for rule in _rules():
        url = rule["annotations"]["runbook_url"]
        assert url.startswith(RUNBOOK_BASE), rule["alert"]
        path = ROOT / url.removeprefix(RUNBOOK_BASE)
        assert path.is_file(), f"{rule['alert']}: {path} does not exist"
        assert rule["alert"] in path.read_text(), f"{path.name} does not name {rule['alert']}"


def test_every_metric_in_a_rule_is_exported_by_the_service():
    source = "".join(
        (ROOT / "src" / "featureforge" / name).read_text()
        for name in (
            "service_metrics.py",
            "streaming/metrics.py",
            "streaming/maintenance_metrics.py",
        )
    )
    for rule in _rules():
        for name in re.findall(r"featureforge_[a-z_]+", rule["expr"]):
            base = re.sub(r"_bucket$", "", name)
            assert f'"{base}"' in source, f"{rule['alert']} uses {name}, which is not exported"


def test_prometheus_loads_the_rules():
    prometheus = (ROOT / "docker" / "prometheus" / "prometheus.yml").read_text()
    compose = (ROOT / "docker-compose.yml").read_text()

    assert "/etc/prometheus/alerts.yml" in prometheus
    assert "./docker/prometheus/alerts.yml:/etc/prometheus/alerts.yml:ro" in compose


def test_every_alert_has_a_unit_test_that_makes_it_fire():
    tests = yaml.safe_load(RULE_TESTS.read_text())["tests"]
    firing = {
        case["alertname"]
        for group in tests
        for case in group["alert_rule_test"]
        if case["exp_alerts"]
    }

    assert {rule["alert"] for rule in _rules()} <= firing
