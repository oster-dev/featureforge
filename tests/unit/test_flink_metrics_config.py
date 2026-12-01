"""Flink exports its built-in metrics, and Prometheus scrapes both services."""

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]


def test_both_flink_services_enable_the_prometheus_reporter():
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
    factory = "org.apache.flink.metrics.prometheus.PrometheusReporterFactory"

    for service in ("jobmanager", "taskmanager"):
        properties = compose["services"][service]["environment"]["FLINK_PROPERTIES"]
        assert "metrics.reporters: prom" in properties, service
        assert f"metrics.reporter.prom.factory.class: {factory}" in properties, service
        assert "metrics.reporter.prom.port: 9249" in properties, service


def test_the_image_checks_that_the_base_image_ships_the_prometheus_reporter():
    dockerfile = (ROOT / "docker" / "flink" / "Dockerfile").read_text()

    assert "/opt/flink/plugins/metrics-prometheus/flink-metrics-prometheus-" in dockerfile


def test_prometheus_scrapes_both_flink_services():
    config = yaml.safe_load((ROOT / "docker" / "prometheus" / "prometheus.yml").read_text())
    targets = {
        job["job_name"]: job["static_configs"][0]["targets"] for job in config["scrape_configs"]
    }

    assert targets["flink-jobmanager"] == ["jobmanager:9249"]
    assert targets["flink-taskmanager"] == ["taskmanager:9249"]
