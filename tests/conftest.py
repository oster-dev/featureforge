"""Shared setup: without a Java runtime, Spark tests are skipped with a reason."""

from __future__ import annotations

import os
import shutil
import subprocess
from collections.abc import Iterator

import pytest


def _java_runs() -> bool:
    """True when the JVM that PySpark would start runs. macOS has a stub without a JDK."""
    home = os.environ.get("JAVA_HOME")
    java = os.path.join(home, "bin", "java") if home else shutil.which("java")
    if not java:
        return False
    try:
        return subprocess.run([java, "-version"], capture_output=True).returncode == 0
    except OSError:
        return False


@pytest.fixture(autouse=True, scope="session")
def skip_spark_without_java() -> Iterator[None]:
    """Skip the Spark tests on a machine without Java. CI never skips them."""
    if os.environ.get("CI") or _java_runs():
        yield
        return
    try:
        from pyspark import SparkContext
    except ImportError:
        yield
        return

    def skip(*args: object, **kwargs: object) -> None:
        pytest.skip("Spark needs a Java 17 runtime, see CONTRIBUTING.md")

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(SparkContext, "_ensure_initialized", skip)
        yield
