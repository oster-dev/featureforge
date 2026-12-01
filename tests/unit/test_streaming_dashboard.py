"""The streaming dashboard shows only metrics that something exports."""

import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DASHBOARD = ROOT / "docker" / "grafana" / "dashboards" / "streaming.json"


def _panels():
    return json.loads(DASHBOARD.read_text())["panels"]


def _expressions():
    return [target["expr"] for panel in _panels() for target in panel["targets"]]


def test_every_streaming_metric_in_the_dashboard_is_exported():
    source = (ROOT / "src" / "featureforge" / "streaming" / "metrics.py").read_text()
    for expr in _expressions():
        for name in re.findall(r"featureforge_stream_[a-z_]+", expr):
            assert f'"{name}"' in source, f"{expr} uses {name}, which is not exported"


def test_every_flink_metric_in_the_dashboard_is_checked_by_the_integration_test():
    source = (ROOT / "tests" / "integration" / "test_flink_metrics.py").read_text()
    for expr in _expressions():
        for name in re.findall(r"flink_[A-Za-z_]+", expr):
            assert name in source, f"{expr} uses {name}, which no test verified"


def test_panel_ids_and_titles_are_unique():
    panels = _panels()

    assert len({panel["id"] for panel in panels}) == len(panels)
    assert len({panel["title"] for panel in panels}) == len(panels)
