"""The documents that index the ADRs must name every ADR."""

import re
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def _adr_files() -> list[Path]:
    return sorted((ROOT / "docs" / "adr").glob("ADR-*.md"))


def test_every_adr_is_in_the_architecture_table():
    architecture = (ROOT / "ARCHITECTURE.md").read_text()
    missing = [path.name for path in _adr_files() if f"docs/adr/{path.name}" not in architecture]

    assert not missing, f"ADRs missing in the ARCHITECTURE table: {missing}"


def test_the_readme_names_the_range_of_the_adrs():
    readme = (ROOT / "README.md").read_text()
    last = _adr_files()[-1].name[:7]

    assert f"ADR-001 to {last}" in readme


ADR_DATE = re.compile(r"^Status:.*\((\d{4}-\d{2}-\d{2})\)", re.MULTILINE)
STATUS_DATE = re.compile(r"Last updated: (\d{4}-\d{2}-\d{2})")


def _adr_dates() -> dict[str, date]:
    dates = {}
    for path in _adr_files():
        match = ADR_DATE.search(path.read_text())
        if match:
            dates[path.name] = date.fromisoformat(match.group(1))
    return dates


def test_the_status_date_is_not_older_than_the_newest_adr():
    adr_dates = _adr_dates()
    assert adr_dates, "no ADR carries a date in its Status line"
    newest_name, newest = max(adr_dates.items(), key=lambda item: item[1])

    match = STATUS_DATE.search((ROOT / "STATUS.md").read_text())
    assert match, "STATUS.md has no 'Last updated' date"
    updated = date.fromisoformat(match.group(1))

    assert updated >= newest, f"STATUS.md says {updated}, but {newest_name} is from {newest}"


def test_the_status_header_links_every_adr_from_adr_008_on():
    status = (ROOT / "STATUS.md").read_text()
    expected = [path.name for path in _adr_files() if int(path.name[4:7]) >= 8]
    missing = [name for name in expected if f"docs/adr/{name}" not in status]

    assert not missing, f"ADRs missing in the STATUS header: {missing}"


def test_the_design_documents_name_every_adr_from_adr_008_on():
    expected = [path.name[:7] for path in _adr_files() if int(path.name[4:7]) >= 8]
    for document in ("docs/DESIGN.md", "docs/PLATFORM_BLUEPRINT.md"):
        text = (ROOT / document).read_text()
        missing = [name for name in expected if name not in text]

        assert not missing, f"ADRs missing in {document}: {missing}"
