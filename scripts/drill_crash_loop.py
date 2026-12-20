#!/usr/bin/env python
"""Drill: the embedding materializer in a restart loop (ADR-030).

    python scripts/drill_crash_loop.py --dry-run
    python scripts/drill_crash_loop.py --control --observe 300
    python scripts/drill_crash_loop.py

The script starts Kafka, Redis, Prometheus and the Compose service embedding-materializer in a
Compose project of its own, sends valid records and waits until Prometheus scrapes the service. Then
it writes one record into the topic that the parser refuses. The service stops at that record and
the restart policy starts it again at the same offset. The script observes the service for
--observe seconds, reads the start and die events of the container from Docker, and the series up
and the state of the alert StreamCommandStopped from Prometheus. With --control it stops the service
with docker compose stop instead, which the alert must report. The report goes to output/drills/.
Run it alone: it uses the ports 9090 and 9092 of the host.
"""

from __future__ import annotations

import argparse
import csv
import json
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
OUTPUT_DIR = ROOT / "output" / "drills"
SPEC = ROOT / "feature_repo" / "embeddings" / "user_embedding.yaml"
PROJECT = "featureforge-drill"
SERVICE = "embedding-materializer"
JOB = "embedding-materializer"
ALERT = "StreamCommandStopped"
PROMETHEUS = "http://127.0.0.1:9090"
INVALID_RECORD = '{"not": "an embedding record"}'
STEP = 5.0

Points = list[tuple[float, float]]
Event = tuple[float, str, int | None]


def parse_events(text: str) -> list[Event]:
    events: list[Event] = []
    for line in text.splitlines():
        parts = line.split()
        if len(parts) < 2 or not parts[0].isdigit():
            continue
        code = int(parts[2]) if len(parts) > 2 and parts[2].lstrip("-").isdigit() else None
        events.append((int(parts[0]) / 1e9, parts[1], code))
    return sorted(events)


def lives(events: list[Event]) -> list[dict[str, Any]]:
    """One entry per start event, closed by the next die event. A die without a start is skipped."""
    result: list[dict[str, Any]] = []
    current: dict[str, Any] | None = None
    for moment, action, code in events:
        if action == "start":
            if current is not None:
                result.append(current)
            current = {"start": moment, "end": None, "exit_code": None}
        elif action == "die" and current is not None and current["end"] is None:
            current["end"], current["exit_code"] = moment, code
            result.append(current)
            current = None
    if current is not None:
        result.append(current)
    return result


def longest_run(points: Points, value: float, step: float = STEP) -> float:
    best = run = 0.0
    for _, sample in points:
        run = run + step if sample == value else 0.0
        best = max(best, run)
    return best


def share(points: Points, value: float) -> float | None:
    return sum(1 for _, sample in points if sample == value) / len(points) if points else None


def changes(points: Points) -> int:
    return sum(1 for a, b in zip(points, points[1:], strict=False) if a[1] != b[1])


def first_after(points: Points, moment: float) -> float | None:
    return points[0][0] - moment if points else None


def evaluate(
    events: list[Event],
    up_points: Points,
    pending_points: Points,
    firing_points: Points,
    injected_at: float,
) -> dict[str, Any]:
    runs = lives(events)
    return {
        "starts": len(runs),
        "uptimes": [r["end"] - r["start"] for r in runs if r["end"] is not None],
        "delays": [
            b["start"] - a["end"]
            for a, b in zip(runs, runs[1:], strict=False)
            if a["end"] is not None
        ],
        "exit_codes": sorted({r["exit_code"] for r in runs if r["exit_code"] is not None}),
        "still_running": bool(runs) and runs[-1]["end"] is None,
        "up_samples": len(up_points),
        "up_share": share(up_points, 1.0),
        "up_changes": changes(up_points),
        "longest_down_seconds": longest_run(up_points, 0.0),
        "longest_up_seconds": longest_run(up_points, 1.0),
        "first_pending_after": first_after(pending_points, injected_at),
        "pending_seconds": len(pending_points) * STEP,
        "first_firing_after": first_after(firing_points, injected_at),
        "firing_seconds": len(firing_points) * STEP,
    }


def compose(*arguments: str, check: bool = True, input_text: str | None = None) -> str:
    done = subprocess.run(
        ["docker", "compose", "-p", PROJECT, "--profile", "materializer", *arguments],
        cwd=ROOT,
        check=False,
        text=True,
        capture_output=True,
        input=input_text,
        timeout=300,
    )
    if check and done.returncode != 0:
        raise RuntimeError(f"docker compose {arguments} failed:\n{done.stdout}\n{done.stderr}")
    return done.stdout


def api(path: str, **params: str) -> Any:
    query = urllib.parse.urlencode(params)
    with urllib.request.urlopen(f"{PROMETHEUS}/api/v1/{path}?{query}", timeout=10) as reply:
        return json.load(reply)["data"]


def instant(query: str) -> float | None:
    try:
        result = api("query", query=query)["result"]
    except (OSError, ValueError, KeyError):
        return None
    return float(result[0]["value"][1]) if result else None


def alert_state() -> str:
    try:
        alerts = api("alerts")["alerts"]
    except (OSError, ValueError, KeyError):
        return "unknown"
    states = {
        a["state"]
        for a in alerts
        if a["labels"].get("alertname") == ALERT and a["labels"].get("job") == JOB
    }
    return "firing" if "firing" in states else "pending" if "pending" in states else "inactive"


def series(query: str, begin: float, end: float, **labels: str) -> Points:
    result = api(
        "query_range", query=query, start=f"{begin:.3f}", end=f"{end:.3f}", step=str(STEP)
    )["result"]
    for entry in result:
        if all(entry["metric"].get(key) == value for key, value in labels.items()):
            return [(float(t), float(v)) for t, v in entry["values"]]
    return []


def wait_for_up(timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if instant(f'up{{job="{JOB}"}}') == 1.0:
            return
        time.sleep(2)
    raise TimeoutError(f"Prometheus did not scrape {JOB} within {timeout:.0f} s")


def observe(seconds: float, injected: float) -> None:
    deadline = time.monotonic() + seconds
    next_line = 0.0
    while time.monotonic() < deadline:
        if time.monotonic() >= next_line:
            up = instant(f'up{{job="{JOB}"}}')
            print(f"+{time.time() - injected:5.0f} s  up={up}  alert={alert_state()}", flush=True)
            next_line = time.monotonic() + 30
        time.sleep(1)


def watch_events(container: str) -> tuple[subprocess.Popen[str], Any]:
    """Record the start and die events while the drill runs. The daemon keeps little history."""
    handle = tempfile.TemporaryFile("w+")
    process = subprocess.Popen(
        [
            "docker", "events", "--filter", f"container={container}",
            "--filter", "event=start", "--filter", "event=die",
            "--format", '{{.TimeNano}} {{.Action}} {{index .Actor.Attributes "exitCode"}}',
        ],
        stdout=handle,
        stderr=subprocess.DEVNULL,
        text=True,
    )  # fmt: skip
    time.sleep(1)
    return process, handle


def stop_events(watcher: tuple[subprocess.Popen[str], Any]) -> str:
    process, handle = watcher
    process.terminate()
    process.wait(timeout=10)
    handle.seek(0)
    text = handle.read()
    handle.close()
    return text


def run(args: argparse.Namespace) -> dict[str, Any]:
    from featureforge.spec.embedding_model import load_embedding_spec
    from featureforge.streaming import produce_embedding

    topic = load_embedding_spec(SPEC).source
    compose("down", "-v", "--remove-orphans", check=False)
    compose("up", "-d", "--wait", "kafka", "redis")
    compose(
        "exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server", "kafka:29092", "--create", "--if-not-exists",
        "--topic", topic, "--partitions", "1", "--replication-factor", "1",
    )  # fmt: skip
    compose("up", "-d", "--build", "--wait", SERVICE)
    compose("up", "-d", "--wait", "prometheus")

    code = produce_embedding.main(
        ["--spec", str(SPEC), "--entities", "3", "--updates", "2", "--seed", "7"]
    )
    if code != 0:
        raise RuntimeError("the producer did not deliver its records")
    wait_for_up(90)
    time.sleep(args.warmup)

    container = compose("ps", "-q", SERVICE).strip()
    watcher = watch_events(container)
    injected = time.time()
    if args.control:
        compose("stop", SERVICE)
    else:
        compose(
            "exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh",
            "--bootstrap-server", "kafka:29092", "--topic", topic,
            input_text=INVALID_RECORD + "\n",
        )  # fmt: skip
    observe(args.observe, injected)
    ended = time.time()

    events = stop_events(watcher)
    up_points = series(f'up{{job="{JOB}"}}', injected, ended)
    alerts = f'ALERTS{{alertname="{ALERT}",job="{JOB}"}}'
    pending = series(alerts, injected, ended, alertstate="pending")
    firing = series(alerts, injected, ended, alertstate="firing")
    result = evaluate(parse_events(events), up_points, pending, firing, injected)
    final = subprocess.run(
        ["docker", "inspect", "-f", "{{.State.Status}} exit={{.State.ExitCode}} restarts={{.RestartCount}}", container],
        check=False, text=True, capture_output=True,
    ).stdout.strip()  # fmt: skip
    result |= {
        "mode": "control" if args.control else "crash-loop",
        "observe_seconds": args.observe,
        "final_state": final,
        "log_tail": compose("logs", "--no-color", "--tail", "25", SERVICE, check=False),
        "date": time.strftime("%Y-%m-%d", time.gmtime(injected)),
    }
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    name = "crash-loop-control" if args.control else "crash-loop"
    (OUTPUT_DIR / f"{name}.json").write_text(json.dumps(result, indent=2) + "\n")
    with (OUTPUT_DIR / f"{name}-up.csv").open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["seconds_after_injection", "up"])
        writer.writerows((round(t - injected, 1), v) for t, v in up_points)
    return result


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Drill: the embedding materializer in a restart loop."
    )
    parser.add_argument("--observe", type=float, default=600.0, help="seconds after the fault")
    parser.add_argument("--warmup", type=float, default=30.0, help="seconds of a healthy service")
    parser.add_argument("--control", action="store_true", help="stop the service instead")
    parser.add_argument("--keep", action="store_true", help="leave the stack running")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    if args.dry_run:
        fault = "docker compose stop" if args.control else "one record the parser refuses"
        print(f"project {PROJECT}, service {SERVICE}, fault: {fault}")
        print(f"warm-up {args.warmup:.0f} s, observation {args.observe:.0f} s, step {STEP:.0f} s")
        return 0
    try:
        result = run(args)
    finally:
        if not args.keep:
            compose("down", "-v", "--remove-orphans", check=False)
    summary = {k: v for k, v in result.items() if k != "log_tail"}
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
