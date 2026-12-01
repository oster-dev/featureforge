"""The hygiene files exist, are linked, and the templates keep their sections."""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

PULL_REQUEST_SECTIONS = [
    "Problem",
    "Change",
    "Contract impact",
    "Validation",
    "Operational impact",
    "Documentation and ADRs",
    "Follow-up work",
]


def test_the_security_policy_and_the_changelog_are_linked_from_the_readme():
    readme = (ROOT / "README.md").read_text()

    for name in ("SECURITY.md", "CHANGELOG.md"):
        assert (ROOT / name).is_file(), name
        assert f"]({name})" in readme, f"README.md does not link {name}"


def test_the_issue_templates_exist_and_do_not_allow_blank_issues():
    folder = ROOT / ".github" / "ISSUE_TEMPLATE"
    names = {path.name for path in folder.iterdir()}

    assert {"bug_report.md", "change_proposal.md", "config.yml"} <= names
    assert "blank_issues_enabled: false" in (folder / "config.yml").read_text()


def test_the_pull_request_template_has_every_section():
    template = (ROOT / ".github" / "pull_request_template.md").read_text()
    missing = [name for name in PULL_REQUEST_SECTIONS if f"## {name}" not in template]

    assert not missing, f"the pull request template lacks: {missing}"
