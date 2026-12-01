"""Dependabot must watch every Dockerfile directory of the repository."""

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]


def test_every_dockerfile_directory_is_watched_by_dependabot():
    config = yaml.safe_load((ROOT / ".github" / "dependabot.yml").read_text())
    watched = {
        update["directory"]
        for update in config["updates"]
        if update["package-ecosystem"] == "docker"
    }
    found = {
        "/" + str(path.parent.relative_to(ROOT)) for path in (ROOT / "docker").glob("*/Dockerfile")
    }

    assert found <= watched, (
        f"Dockerfile directories that Dependabot does not watch: {sorted(found - watched)}"
    )
