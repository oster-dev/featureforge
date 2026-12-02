"""Every alert rule is listed in docs/observability.md."""

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]


def _alert_names() -> list[str]:
    groups = yaml.safe_load((ROOT / "docker" / "prometheus" / "alerts.yml").read_text())["groups"]
    return [rule["alert"] for group in groups for rule in group["rules"]]


def test_every_alert_is_listed_in_the_observability_document():
    document = (ROOT / "docs" / "observability.md").read_text()
    missing = [name for name in _alert_names() if f"`{name}`" not in document]

    assert not missing, f"alerts missing in docs/observability.md: {missing}"
