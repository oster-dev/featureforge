#!/usr/bin/env python
"""Drill: skip a record that the parser refuses, for the embedding materializer (ADR-030).

    python scripts/drill_poison_record.py --dry-run
    python scripts/drill_poison_record.py --unsettled 0
    python scripts/drill_poison_record.py --unsettled 3

The script starts the stack of drill_crash_loop.py and lets the embedding materializer run healthy.
With --unsettled N it then sends N valid records and the refused record right after each other, so
the N records are written to Redis before the failure but are not settled. The service stops at the
refused record and the restart policy starts it again in a loop. After --loop-seconds the script
reads the offset from the log and the committed offset from the group, stops the service, waits until
the group is empty, sets the committed offset behind the refused record with kafka-consumer-groups,
sends --after valid records, starts the service and measures the time until it is healthy and has
caught up. It compares the rows of the history table with the number of valid records that were
sent. The report goes to output/drills/. Run it alone: it uses the ports 9090 and 9092 of the host.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import re
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location(
    "drill_crash_loop", ROOT / "scripts" / "drill_crash_loop.py"
)
assert _spec is not None and _spec.loader is not None
base = importlib.util.module_from_spec(_spec)
sys.modules["drill_crash_loop"] = base
_spec.loader.exec_module(base)

OUTPUT_DIR = ROOT / "output" / "drills"
GROUP = "featureforge-embedding-materializer"
GROUPS_TOOL = "/opt/kafka/bin/kafka-consumer-groups.sh"
INITIAL = 6
STATES = {"Stable", "Empty", "Dead", "PreparingRebalance", "CompletingRebalance"}
FAILED = re.compile(r"Materialization failed at partition=(\d+) offset=(\d+)")
HISTORY_ROWS = """\
from pathlib import Path

from featureforge.spec.embedding_model import load_embedding_spec
from featureforge.streaming.embedding_history import EmbeddingHistory
from featureforge.streaming.history import open_local_catalog

spec = load_embedding_spec(Path("/app/embeddings/user_embedding.yaml"))
history = EmbeddingHistory(open_local_catalog(Path("/var/lib/featureforge/history")), spec)
print("history rows:", history.table.scan().to_arrow().num_rows)
"""


def parse_failed_offset(log: str) -> tuple[int, int] | None:
    """The partition and offset of the last failure that the service logged."""
    found = FAILED.findall(log)
    return (int(found[-1][0]), int(found[-1][1])) if found else None


def _number(token: str) -> int | None:
    return int(token) if token.lstrip("-").isdigit() else None


def parse_describe(text: str, topic: str, partition: int) -> dict[str, int | None] | None:
    for line in text.splitlines():
        parts = line.split()
        if len(parts) >= 6 and parts[1] == topic and parts[2] == str(partition):
            return {
                "current": _number(parts[3]),
                "log_end": _number(parts[4]),
                "lag": _number(parts[5]),
            }
    return None


def parse_state(text: str) -> str | None:
    for line in text.splitlines():
        for token in line.split():
            if token in STATES:
                return token
    return None


def parse_reset_plan(text: str, topic: str, partition: int) -> int | None:
    """The new offset of the partition. The tool prints the header and the row on one line."""
    parts = text.split()
    for index, token in enumerate(parts[:-2]):
        if token == topic and parts[index + 1] == str(partition):
            return _number(parts[index + 2])
    return None


def history_missing(expected: int, observed: int) -> int:
    return expected - observed


def kafka_groups(*arguments: str) -> tuple[int, str]:
    done = subprocess.run(
        [
            "docker", "compose", "-p", base.PROJECT, "--profile", "materializer",
            "exec", "-T", "kafka", GROUPS_TOOL, "--bootstrap-server", "kafka:29092", *arguments,
        ],
        cwd=ROOT, text=True, capture_output=True, timeout=120, check=False,
    )  # fmt: skip
    return done.returncode, done.stdout + done.stderr


def produce(entities: int, seed: int) -> None:
    from featureforge.streaming import produce_embedding

    code = produce_embedding.main(
        [
            "--spec",
            str(base.SPEC),
            "--entities",
            str(entities),
            "--updates",
            "1",
            "--seed",
            str(seed),
        ]
    )
    if code != 0:
        raise RuntimeError("the producer did not deliver its records")


def wait_until(check, timeout: float, pause: float = 2.0) -> float | None:
    begin = time.monotonic()
    while time.monotonic() - begin < timeout:
        if check():
            return time.monotonic() - begin
        time.sleep(pause)
    return None


def history_rows() -> int:
    output = base.compose("exec", "-T", base.SERVICE, "python", "-", input_text=HISTORY_ROWS)
    return int(output.strip().rsplit(": ", 1)[1])


def run(args: argparse.Namespace) -> dict[str, Any]:
    from featureforge.spec.embedding_model import load_embedding_spec

    topic = load_embedding_spec(base.SPEC).source
    compose = base.compose
    compose("down", "-v", "--remove-orphans", check=False)
    compose("up", "-d", "--wait", "kafka", "redis")
    compose(
        "exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server", "kafka:29092", "--create", "--if-not-exists",
        "--topic", topic, "--partitions", "1", "--replication-factor", "1",
    )  # fmt: skip
    compose("up", "-d", "--build", "--wait", base.SERVICE)
    compose("up", "-d", "--wait", "prometheus")

    produce(3, 7)
    base.wait_for_up(90)
    time.sleep(args.warmup)
    rows_before = history_rows()

    if args.unsettled:
        produce(args.unsettled, 8)
    compose(
        "exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh",
        "--bootstrap-server", "kafka:29092", "--topic", topic,
        input_text=base.INVALID_RECORD + "\n",
    )  # fmt: skip
    time.sleep(args.loop_seconds)

    failed = parse_failed_offset(
        compose("logs", "--no-color", "--tail", "400", base.SERVICE, check=False)
    )
    if failed is None:
        raise RuntimeError("the log does not name the offset of a failure")
    partition, bad_offset = failed
    _, text = kafka_groups("--describe", "--group", GROUP)
    in_loop = parse_describe(text, topic, partition)

    compose("stop", base.SERVICE)
    stopped = time.monotonic()
    empty_after = wait_until(
        lambda: parse_state(kafka_groups("--describe", "--group", GROUP, "--state")[1]) == "Empty",
        args.empty_timeout,
        5.0,
    )
    scope = (f"{topic}:{partition}", "--to-offset", str(bad_offset + 1))
    _, plan_text = kafka_groups(
        "--reset-offsets", "--group", GROUP, "--topic", scope[0], *scope[1:], "--dry-run"
    )
    planned = parse_reset_plan(plan_text, topic, partition)
    code, execute_text = kafka_groups(
        "--reset-offsets", "--group", GROUP, "--topic", scope[0], *scope[1:], "--execute"
    )
    executed = parse_reset_plan(execute_text, topic, partition)
    reset_seconds = time.monotonic() - stopped

    produce(args.after, 9)
    started = time.monotonic()
    compose("up", "-d", "--wait", base.SERVICE)
    healthy = time.monotonic() - started

    def caught_up() -> bool:
        state = parse_describe(kafka_groups("--describe", "--group", GROUP)[1], topic, partition)
        return state is not None and state["lag"] == 0 and state["current"] == state["log_end"]

    caught = wait_until(caught_up, args.catch_up_timeout, 2.0)
    time.sleep(args.settle_wait)
    rows_after = history_rows()
    expected = rows_before + args.unsettled + args.after
    final = parse_describe(kafka_groups("--describe", "--group", GROUP)[1], topic, partition)
    result = {
        "unsettled": args.unsettled,
        "after": args.after,
        "loop_seconds": args.loop_seconds,
        "bad_offset_from_log": bad_offset,
        "state_in_loop": in_loop,
        "committed_in_loop": in_loop["current"] if in_loop else None,
        "unsettled_before_bad": (bad_offset - in_loop["current"])
        if in_loop and in_loop["current"] is not None
        else None,
        "seconds_until_group_empty": empty_after,
        "stop_to_reset_seconds": reset_seconds,
        "reset_plan_raw": plan_text,
        "reset_execute_raw": execute_text,
        "reset_planned": planned,
        "reset_executed": executed,
        "reset_exit_code": code,
        "seconds_until_healthy": healthy,
        "seconds_until_caught_up": (time.monotonic() - started) if caught is not None else None,
        "final_state": final,
        "history_rows_before": rows_before,
        "history_rows_after": rows_after,
        "history_rows_expected_if_nothing_lost": expected,
        "history_rows_missing": history_missing(expected, rows_after),
        "date": time.strftime("%Y-%m-%d", time.gmtime()),
    }
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    (OUTPUT_DIR / f"poison-record-unsettled-{args.unsettled}.json").write_text(
        json.dumps(result, indent=2) + "\n"
    )
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description="Drill: skip a record that the parser refuses.")
    parser.add_argument("--unsettled", type=int, default=0, help="valid records right before it")
    parser.add_argument("--after", type=int, default=3, help="valid records behind the skip")
    parser.add_argument("--loop-seconds", type=float, default=60.0)
    parser.add_argument("--warmup", type=float, default=30.0)
    parser.add_argument("--empty-timeout", type=float, default=180.0)
    parser.add_argument("--catch-up-timeout", type=float, default=120.0)
    parser.add_argument("--settle-wait", type=float, default=8.0)
    parser.add_argument("--keep", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    if args.dry_run:
        print(
            f"project {base.PROJECT}, group {GROUP}, {args.unsettled} valid records before the fault"
        )
        print(
            f"loop {args.loop_seconds:.0f} s, then stop, reset behind the record, {args.after} valid records"
        )
        return 0
    try:
        result = run(args)
    finally:
        if not args.keep:
            base.compose("down", "-v", "--remove-orphans", check=False)
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
