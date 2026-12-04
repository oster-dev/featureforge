"""The shards of the streaming CI job must cover every module exactly once."""

import os
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "ci" / "run_flink_integration.sh"
SHARDS = 3


def _run(**variables: str) -> subprocess.CompletedProcess[str]:
    env = {key: value for key, value in os.environ.items() if not key.startswith("FLINK_")}
    env.update({"FLINK_DRY_RUN": "1", **variables})
    return subprocess.run(
        ["bash", str(SCRIPT)], capture_output=True, text=True, env=env, cwd=ROOT, check=False
    )


def _all_modules() -> list[str]:
    block = re.search(r"MODULES=\((.*?)\n\)", SCRIPT.read_text(), re.S)
    assert block is not None
    return re.findall(r"tests/integration/test_\w+\.py", block.group(1))


def test_the_shards_cover_every_module_exactly_once():
    selected = []
    for shard in range(SHARDS):
        run = _run(FLINK_SHARD=str(shard), FLINK_SHARDS=str(SHARDS))
        assert run.returncode == 0, run.stderr
        selected.extend(run.stdout.split())

    assert sorted(selected) == sorted(_all_modules())


def test_without_shard_variables_the_script_selects_every_module():
    run = _run()

    assert run.returncode == 0, run.stderr
    assert run.stdout.split() == _all_modules()


def test_an_invalid_shard_is_refused():
    run = _run(FLINK_SHARD=str(SHARDS), FLINK_SHARDS=str(SHARDS))

    assert run.returncode == 2


def test_the_ci_job_runs_as_many_shards_as_these_tests_assume():
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text()

    assert f'FLINK_SHARDS: "{SHARDS}"' in ci
    assert f"shard: [{', '.join(str(index) for index in range(SHARDS))}]" in ci
