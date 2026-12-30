"""CI and the images install the versions of uv.lock, and the lock holds the current majors."""

from __future__ import annotations

import os
import re
import tomllib
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
CI = (ROOT / ".github" / "workflows" / "ci.yml").read_text()
LOCK = tomllib.loads((ROOT / "uv.lock").read_text())


def _locked(name: str) -> str:
    versions = {p["version"] for p in LOCK["package"] if p["name"] == name}
    assert len(versions) == 1, f"{name} has several versions in uv.lock: {versions}"
    return versions.pop()


def _release(text: str) -> tuple[int, ...]:
    return tuple(int(part) for part in text.split(".")[:3])


@pytest.mark.parametrize(
    "name, floor, below",
    [
        # A cap on a shared dependency once made the resolver fall back to Feast 0.58
        # and redis-py 4.6 without any error.
        ("feast", "0.67.0", "1.0.0"),
        ("redis", "5.0.2", "6.0.0"),
        ("pyarrow", "23.0.1", "25.0.0"),
    ],
)
def test_the_lock_holds_current_versions(name: str, floor: str, below: str) -> None:
    assert _release(floor) <= _release(_locked(name)) < _release(below)


@pytest.mark.parametrize("name", ["feast", "redis", "pyarrow"])
def test_ci_runs_the_locked_versions(name: str) -> None:
    if not os.environ.get("CI"):
        pytest.skip("local environments may install without the lock")
    try:
        installed = version(name)
    except PackageNotFoundError:
        pytest.skip(f"{name} is not installed in this job")
    assert installed == _locked(name)


def test_ci_installs_the_project_only_through_the_lock() -> None:
    assert not re.findall(r"pip install[^\n]*(?:-e|\.\[)", CI)
    assert "scripts/ci/install_locked.sh" in CI


@pytest.mark.parametrize("image", ["service", "materializer"])
def test_the_python_images_install_from_the_lock(image: str) -> None:
    dockerfile = (ROOT / "docker" / image / "Dockerfile").read_text()

    assert "uv.lock" in dockerfile
    assert "uv export --locked" in dockerfile
    assert "pip install --no-deps ." in dockerfile


def test_both_python_images_use_the_same_uv_version() -> None:
    found = {
        re.search(r"astral-sh/uv:(\S+) AS uv", (ROOT / "docker" / n / "Dockerfile").read_text())[1]
        for n in ("service", "materializer")
    }
    assert len(found) == 1


def test_the_flink_image_installs_pinned_and_checked_files() -> None:
    dockerfile = (ROOT / "docker" / "flink" / "Dockerfile").read_text()
    pins = (ROOT / "docker" / "flink" / "requirements.txt").read_text()

    assert "--require-hashes" in dockerfile
    assert "apache-flink==1.20.3" in pins and "--hash=sha256:" in pins
    # Every download of the image is checked.
    assert dockerfile.count("curl --fail") == dockerfile.count("sha256sum --check")


def test_the_mlflow_image_tag_names_the_version_of_its_base_image() -> None:
    base = re.search(
        r"mlflow/mlflow:v(\S+)", (ROOT / "docker" / "mlflow" / "Dockerfile").read_text()
    )
    tag = re.search(r"featureforge-mlflow:(\S+)", (ROOT / "docker-compose.yml").read_text())

    assert base and tag and base[1] == tag[1]
