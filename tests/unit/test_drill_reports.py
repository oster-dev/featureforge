import re
from pathlib import Path

import pytest

DRILLS = Path(__file__).resolve().parents[2] / "docs" / "drills"
REPORTS = sorted(p for p in DRILLS.glob("*.md") if p.name != "README.md")
REQUIRED = ["Setup", "Result", "What it shows", "What it does not show"]


def _headings(path: Path) -> list[str]:
    return re.findall(r"^## (.+?)\s*$", path.read_text(), flags=re.MULTILINE)


def test_there_are_drill_reports():
    assert REPORTS, "docs/drills has no report"


@pytest.mark.parametrize("report", REPORTS, ids=lambda p: p.stem)
def test_report_has_the_required_sections(report):
    found = _headings(report)
    missing = [r for r in REQUIRED if not any(h.startswith(r) for h in found)]
    assert not missing, f"{report.name} lacks the sections {missing}"


def test_the_index_lists_every_report():
    index = (DRILLS / "README.md").read_text()
    missing = [p.name for p in REPORTS if f"({p.name})" not in index]
    assert not missing, f"docs/drills/README.md does not link {missing}"
