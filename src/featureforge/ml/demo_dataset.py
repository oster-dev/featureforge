"""Build a training dataset from simulated events with the platform's own command (ADR-018)."""

import argparse
import subprocess
import sys
import tempfile
from pathlib import Path

from featureforge.ml.simulation import (
    SimulationConfig,
    simulate_events,
    simulate_observations,
    write_events,
    write_observations,
)

REPO_ROOT = Path(__file__).resolve().parents[3]
FEATURE_SPECS = ("user_play_count_1h.yaml", "user_skip_rate_24h.yaml")
LABEL_SPEC = "completed_within_7d.yaml"


def build_demo_dataset(
    output: Path, config: SimulationConfig | None = None, repo_root: Path = REPO_ROOT
) -> Path:
    """Simulate events and observations, then run build-training-dataset in event_time mode."""
    config = config or SimulationConfig()
    with tempfile.TemporaryDirectory() as folder:
        events = Path(folder) / "events.jsonl"
        observations = Path(folder) / "observations.jsonl"
        write_events(events, simulate_events(config))
        write_observations(observations, simulate_observations(config))
        command = [sys.executable, "-m", "featureforge.cli", "build-training-dataset"]
        for name in FEATURE_SPECS:
            command += ["--feature-spec", str(repo_root / "feature_repo" / "specs" / name)]
        command += [
            "--label-spec",
            str(repo_root / "feature_repo" / "labels" / LABEL_SPEC),
            "--events",
            str(events),
            "--observations",
            str(observations),
            "--mode",
            "event_time",
            "--data-end",
            config.end.isoformat(),
            "--output",
            str(output),
        ]
        completed = subprocess.run(
            command, check=False, capture_output=True, text=True, timeout=900
        )
    if completed.returncode != 0:
        raise RuntimeError(
            f"build-training-dataset failed ({completed.returncode}):\n"
            f"{completed.stdout}\n{completed.stderr}"
        )
    return output


def main() -> None:
    parser = argparse.ArgumentParser(description="Build a dataset from simulated events.")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--users", type=int, default=SimulationConfig.num_users)
    parser.add_argument("--days", type=int, default=SimulationConfig.days)
    parser.add_argument("--observations", type=int, default=SimulationConfig.num_observations)
    parser.add_argument("--seed", type=int, default=SimulationConfig.seed)
    arguments = parser.parse_args()
    config = SimulationConfig(
        seed=arguments.seed,
        num_users=arguments.users,
        days=arguments.days,
        num_observations=arguments.observations,
    )
    print(f"dataset written to {build_demo_dataset(arguments.output, config)}")


if __name__ == "__main__":
    main()
