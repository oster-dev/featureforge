"""The documents that index the ADRs must name every ADR."""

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
