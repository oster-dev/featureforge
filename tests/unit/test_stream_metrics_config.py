"""Prometheus scrapes the streaming commands on the ports that the documentation names."""

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]


def test_prometheus_scrapes_the_streaming_commands_on_the_host():
    config = yaml.safe_load((ROOT / "docker" / "prometheus" / "prometheus.yml").read_text())
    targets = {
        job["job_name"]: job["static_configs"][0]["targets"] for job in config["scrape_configs"]
    }

    assert targets["materializer"] == ["host.docker.internal:9101"]
    assert targets["event-writer"] == ["host.docker.internal:9102"]
