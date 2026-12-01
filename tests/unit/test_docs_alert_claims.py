"""The documents must not deny that alert rules exist."""

import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
DOCUMENTS = [
    ROOT / "README.md",
    ROOT / "ARCHITECTURE.md",
    ROOT / "CONTRIBUTING.md",
    ROOT / "STATUS.md",
    *sorted((ROOT / "docs").glob("*.md")),
]


def test_alert_rules_exist():
    groups = yaml.safe_load((ROOT / "docker" / "prometheus" / "alerts.yml").read_text())["groups"]

    assert any(group["rules"] for group in groups)


def test_no_document_says_that_there_are_no_alert_rules():
    pattern = re.compile(r"\bno alert rules\b", re.IGNORECASE)
    offenders = [
        str(path.relative_to(ROOT))
        for path in DOCUMENTS
        if pattern.search(re.sub(r"\s+", " ", path.read_text()))
    ]

    assert not offenders, f"these documents deny the alert rules: {offenders}"
