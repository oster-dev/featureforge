"""Without Java a local run skips the Spark tests and says why; CI fails instead."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize("ci, outcome", [(None, "skipped"), ("true", "error")])
def test_spark_tests_without_java(ci: str | None, outcome: str, tmp_path: Path) -> None:
    env = {k: v for k, v in os.environ.items() if k not in ("CI", "JAVA_HOME")}
    env["PATH"] = str(tmp_path)  # no java on it
    if ci:
        env["CI"] = ci

    run = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "-rs", "-p", "no:cacheprovider"]
        + ["tests/unit/test_spark_features.py"],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )

    summary = run.stdout.strip().splitlines()[-1]
    assert outcome in summary, run.stdout[-2000:]
    assert (run.returncode == 0) is (ci is None)
