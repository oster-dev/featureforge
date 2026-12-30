"""Every long-running service of the Compose stack comes back after a crash."""

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
# creates the buckets of the ML storage once and then ends
ONE_SHOT = {"ml-create-buckets"}


def test_every_long_running_service_has_a_restart_policy() -> None:
    services = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))["services"]
    without = [
        name
        for name, service in services.items()
        if name not in ONE_SHOT and service.get("restart") not in {"unless-stopped", "on-failure"}
    ]

    assert not without, f"services without a restart policy: {without}"
