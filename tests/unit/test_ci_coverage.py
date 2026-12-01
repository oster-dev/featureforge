"""Every integration test module must be named in a CI list.

A test with the integration marker that no CI job runs only looks like proof.
"""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
CI_FILES = (
    ROOT / ".github" / "workflows" / "ci.yml",
    ROOT / "scripts" / "ci" / "run_flink_integration.sh",
)
INTEGRATION_DIR = ROOT / "tests" / "integration"


def _ci_text() -> str:
    return "\n".join(path.read_text() for path in CI_FILES)


def _has_integration_marker(path: Path) -> bool:
    return re.search(r"pytest\.mark\.integration", path.read_text()) is not None


def test_every_integration_test_module_is_in_a_ci_list():
    ci_text = _ci_text()
    missing = [
        path.name
        for path in sorted(INTEGRATION_DIR.glob("test_*.py"))
        if _has_integration_marker(path)
        and re.search(rf"(?<!\w){re.escape(path.stem)}\.py", ci_text) is None
    ]

    assert not missing, f"integration tests that no CI job runs: {missing}"


def test_every_module_named_in_a_ci_list_exists():
    names = set(re.findall(r"tests/integration/(test_\w+\.py)", _ci_text()))
    missing = [name for name in sorted(names) if not (INTEGRATION_DIR / name).exists()]

    assert not missing, f"CI names modules that do not exist: {missing}"


SCRIPT = ROOT / "scripts" / "ci" / "run_flink_integration.sh"
CONTRIBUTING = ROOT / "CONTRIBUTING.md"


def _script_modules() -> list[str]:
    block = re.search(r"MODULES=\((.*?)\n\)", SCRIPT.read_text(), re.S)
    assert block is not None
    return re.findall(r"tests/integration/(test_\w+\.py)", block.group(1))


def test_contributing_lists_the_streaming_modules_of_the_script():
    text = CONTRIBUTING.read_text()
    section = re.search(r"Full streaming selection.*?```bash\n(.*?)```", text, re.S)
    assert section is not None
    documented = re.findall(r"tests/integration/(test_\w+\.py)", section.group(1))
    count = re.search(r"identical to CI \((\d+) modules\)", text)

    assert documented == _script_modules()
    assert count is not None
    assert int(count.group(1)) == len(documented)
