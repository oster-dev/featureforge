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
WORKFLOW = ROOT / ".github" / "workflows" / "ci.yml"
FLINK_MODULES = ROOT / "scripts" / "ci" / "run_flink_integration.sh"
DOCUMENTS = [
    "README.md",
    "STATUS.md",
    "ARCHITECTURE.md",
    "CHANGELOG.md",
    "docs/DESIGN.md",
    "docs/demo.md",
    "docs/observability.md",
    "docs/PLATFORM_BLUEPRINT.md",
    "docs/drills/README.md",
    "docs/images/hero.svg",
    "docs/images/header-observability.svg",
    "docs/images/recovery-drills.svg",
]
# The changelog keeps the numbers of older releases.
CURRENT_DOCUMENTS = [name for name in DOCUMENTS if name != "CHANGELOG.md"]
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
    r"\b(\w+) drill reports\b",
    r"\b(\w+) drills have a report\b",
    r"\b(\w+) drills, each with a report\b",
    r"\balerts, (\w+) drills\b",
]
JOB_PATTERNS = [
    r"\b(\w+) CI jobs\b",
    r"\b(\w+) GitHub Actions jobs\b",
    r"\*\*CI\*\* \| (\w+) jobs\b",
    r"\*\*CI\.\*\* (\w+) jobs\b",
]
MODULE_PATTERNS = [
    r"\b(\d+) test modules in three shards",
    r"\b(\d+) modules \(three parallel shards\)",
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


def job_count() -> int:
    return len(yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))["jobs"])


def module_count() -> int:
    script = FLINK_MODULES.read_text(encoding="utf-8")
    modules = script.split("MODULES=(", 1)[1].split("\n)", 1)[0]
    return len(re.findall(r"^\s*tests/integration/\S+\.py\s*$", modules, flags=re.MULTILINE))


@pytest.mark.parametrize("name", CURRENT_DOCUMENTS)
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


@pytest.mark.parametrize("name", CURRENT_DOCUMENTS)
def test_ci_job_counts_match_the_workflow(name):
    expected = job_count()
    wrong = [
        (line, token) for line, token, value in mentions(name, JOB_PATTERNS) if value != expected
    ]
    assert not wrong, f"{name}: ci.yml has {expected} jobs, the text says {wrong}"


@pytest.mark.parametrize("name", CURRENT_DOCUMENTS)
def test_flink_module_counts_match_the_script(name):
    expected = module_count()
    wrong = [
        (line, token) for line, token, value in mentions(name, MODULE_PATTERNS) if value != expected
    ]
    assert not wrong, f"{name}: the Flink script has {expected} modules, the text says {wrong}"


def test_the_patterns_still_find_mentions():
    rules = sum(len(mentions(name, RULE_PATTERNS)) for name in DOCUMENTS)
    drills = sum(len(mentions(name, DRILL_PATTERNS)) for name in DOCUMENTS)
    runbooks = sum(len(mentions(name, RUNBOOK_PATTERNS)) for name in DOCUMENTS)
    jobs = sum(len(mentions(name, JOB_PATTERNS)) for name in CURRENT_DOCUMENTS)
    modules = sum(len(mentions(name, MODULE_PATTERNS)) for name in CURRENT_DOCUMENTS)
    assert rules >= 8 and drills >= 9 and runbooks >= 1, (rules, drills, runbooks)
    assert jobs >= 4 and modules >= 2, (jobs, modules)
