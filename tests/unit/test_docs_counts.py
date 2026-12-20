"""The counts that the documents state equal the counts in the repository."""

from __future__ import annotations

import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
ALERTS = ROOT / "docker" / "prometheus" / "alerts.yml"
DRILLS = ROOT / "docs" / "drills"
RUNBOOKS = ROOT / "docs" / "runbooks"
DOCUMENTS = [
    "README.md",
    "STATUS.md",
    "ARCHITECTURE.md",
    "CHANGELOG.md",
    "docs/observability.md",
    "docs/PLATFORM_BLUEPRINT.md",
    "docs/drills/README.md",
    "docs/images/hero.svg",
    "docs/images/header-observability.svg",
]
WORDS = {
    word: value
    for value, word in enumerate(
        "one two three four five six seven eight nine ten eleven twelve thirteen "
        "fourteen fifteen sixteen seventeen eighteen nineteen twenty".split(),
        start=1,
    )
}
RULE_PATTERNS = [
    r"\b(\w+)\s*alert\s*rules\b",
    r"\b(\w+) rules in \[`alerts\.yml`",
    r"alerts\.yml` holds (\w+) rules",
    r"\b(\w+) rules, each with a runbook",
]
DRILL_PATTERNS = [
    r"\b(\w+) recovery drills\b",
    r"Recovery drills<br/>(\w+) reports",
    r"\b(\w+) reports, one laptop",
]
RUNBOOK_PATTERNS = [r"\b(\w+) runbooks \("]


def number(token: str) -> int | None:
    token = token.lower()
    return int(token) if token.isdigit() else WORDS.get(token)


def mentions(name: str, patterns: list[str]) -> list[tuple[int, str, int]]:
    text = (ROOT / name).read_text(encoding="utf-8")
    found = []
    for pattern in patterns:
        for match in re.finditer(pattern, text, flags=re.IGNORECASE):
            value = number(match.group(1))
            if value is not None:
                line = text.count("\n", 0, match.start()) + 1
                found.append((line, match.group(1), value))
    return found


def rule_count() -> int:
    groups = yaml.safe_load(ALERTS.read_text(encoding="utf-8"))["groups"]
    return sum(len(group["rules"]) for group in groups)


def drill_count() -> int:
    return len([path for path in DRILLS.glob("*.md") if path.name != "README.md"])


def runbook_count() -> int:
    return len([path for path in RUNBOOKS.glob("*.md") if path.name != "README.md"])


@pytest.mark.parametrize("name", DOCUMENTS)
def test_alert_rule_counts_match_alerts_yml(name):
    expected = rule_count()
    wrong = [
        (line, token) for line, token, value in mentions(name, RULE_PATTERNS) if value != expected
    ]
    assert not wrong, f"{name}: alerts.yml has {expected} rules, the text says {wrong}"


@pytest.mark.parametrize("name", DOCUMENTS)
def test_drill_counts_match_the_reports(name):
    expected = drill_count()
    wrong = [
        (line, token) for line, token, value in mentions(name, DRILL_PATTERNS) if value != expected
    ]
    assert not wrong, f"{name}: docs/drills has {expected} reports, the text says {wrong}"


@pytest.mark.parametrize("name", DOCUMENTS)
def test_runbook_counts_match_the_files(name):
    expected = runbook_count()
    wrong = [
        (line, token)
        for line, token, value in mentions(name, RUNBOOK_PATTERNS)
        if value != expected
    ]
    assert not wrong, f"{name}: docs/runbooks has {expected} runbooks, the text says {wrong}"


def test_the_patterns_still_find_mentions():
    rules = sum(len(mentions(name, RULE_PATTERNS)) for name in DOCUMENTS)
    drills = sum(len(mentions(name, DRILL_PATTERNS)) for name in DOCUMENTS)
    runbooks = sum(len(mentions(name, RUNBOOK_PATTERNS)) for name in DOCUMENTS)
    assert rules >= 8 and drills >= 4 and runbooks >= 1, (rules, drills, runbooks)
