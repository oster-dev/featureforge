"""Drill: records that the parser refuses, for the embedding materializer (ADR-031).

    python scripts/drill_poison_record.py --dry-run
    python scripts/drill_poison_record.py --rejected 1
    python scripts/drill_poison_record.py --rejected 3 --spacing 20

The script starts the stack of drill_crash_loop.py and lets the embedding materializer run healthy.
It then sends --before valid records, --rejected refused records (--spacing seconds apart) and
--after valid records. The service counts and skips the refused records. The script measures whether
the service keeps running (one start, no failure in the log), the count in Prometheus, the state of
the alert StreamRecordsRejected, the time until the group has caught up, and compares the rows of the
history table with the number of valid records that were sent. The report goes to output/drills/.
Run it alone: it uses the ports 9090 and 9092 of the host.

Before ADR-031 the service stopped at a refused record, and an earlier version of this script
measured the way out with an offset reset (report of 2026-12-20, ADR-030).
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import re
import subprocess
import sys
import time
import urllib.parse
import urllib.request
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
PROMETHEUS = "http://127.0.0.1:9090"
COUNT_QUERY = 'sum(featureforge_stream_records_total{outcome=~"rejected_.*"})'
ALERT_QUERY = 'ALERTS{alertname="StreamRecordsRejected"}'
REJECTED = re.compile(r"Record rejected: reason=(\w+) partition=(\d+) offset=(\d+)")
STARTS = re.compile(r"\bStart: spec=")
FAILED = "Materialization failed"
WARM_RECORDS = 3
HISTORY_ROWS = """\
from pathlib import Path

from featureforge.spec.embedding_model import load_embedding_spec
from featureforge.streaming.embedding_history import EmbeddingHistory
from featureforge.streaming.history import open_local_catalog

spec = load_embedding_spec(Path("/app/embeddings/user_embedding.yaml"))
history = EmbeddingHistory(open_local_catalog(Path("/var/lib/featureforge/history")), spec)
print("history rows:", history.table.scan().to_arrow().num_rows)
"""


def parse_rejected(log: str) -> list[tuple[str, int, int]]:
    """Reason, partition and offset of each record that the service rejected, in log order."""
    return [(reason, int(part), int(offset)) for reason, part, offset in REJECTED.findall(log)]


def count_starts(log: str) -> int:
    return len(STARTS.findall(log))


def count_failures(log: str) -> int:
    return log.count(FAILED)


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


def parse_vector(payload: dict[str, Any]) -> float | None:
    """The sum of an instant vector of Prometheus, or None when it is empty."""
    results = payload.get("data", {}).get("result", [])
    if not results:
        return None
    return sum(float(item["value"][1]) for item in results)


def alert_states(payload: dict[str, Any]) -> list[str]:
    results = payload.get("data", {}).get("result", [])
    return sorted(item["metric"].get("alertstate", "") for item in results)


def history_missing(expected: int, observed: int) -> int:
    return expected - observed


def prometheus(query: str) -> dict[str, Any]:
    url = f"{PROMETHEUS}/api/v1/query?{urllib.parse.urlencode({'query': query})}"
    try:
        with urllib.request.urlopen(url, timeout=10) as response:
            return json.load(response)
    except (OSError, ValueError):
        return {}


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


def send_invalid(topic: str) -> None:
    base.compose(
        "exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh",
        "--bootstrap-server", "kafka:29092", "--topic", topic,
        input_text=base.INVALID_RECORD + "\n",
    )  # fmt: skip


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

    produce(WARM_RECORDS, 7)
    base.wait_for_up(90)
    time.sleep(args.warmup)
    rows_before = history_rows()

    if args.before:
        produce(args.before, 8)
    for index in range(args.rejected):
        if index:
            time.sleep(args.spacing)
        send_invalid(topic)
    produce(args.after, 9)
    sent = time.monotonic()

    def caught_up() -> bool:
        state = parse_describe(kafka_groups("--describe", "--group", GROUP)[1], topic, 0)
        return state is not None and state["lag"] == 0 and state["current"] == state["log_end"]

    caught = wait_until(caught_up, args.catch_up_timeout, 2.0)
    caught_seconds = (time.monotonic() - sent) if caught is not None else None

    def counted() -> bool:
        value = parse_vector(prometheus(COUNT_QUERY))
        return value is not None and value >= args.rejected

    counted_after = wait_until(counted, args.metric_wait, 5.0)
    count = parse_vector(prometheus(COUNT_QUERY))
    time.sleep(args.alert_wait)
    states = alert_states(prometheus(ALERT_QUERY))

    log = compose("logs", "--no-color", "--tail", "2000", base.SERVICE, check=False)
    rejected = parse_rejected(log)
    time.sleep(args.settle_wait)
    rows_after = history_rows()
    expected = rows_before + args.before + args.after
    final = parse_describe(kafka_groups("--describe", "--group", GROUP)[1], topic, 0)
    result = {
        "before": args.before,
        "rejected": args.rejected,
        "spacing_seconds": args.spacing,
        "after": args.after,
        "rejected_in_log": [
            {"reason": reason, "partition": part, "offset": offset}
            for reason, part, offset in rejected
        ],
        "service_starts": count_starts(log),
        "failures_in_log": count_failures(log),
        "seconds_until_caught_up_after_the_last_send": caught_seconds,
        "final_state": final,
        "expected_log_end": WARM_RECORDS + args.before + args.rejected + args.after,
        "rejected_count_in_prometheus": count,
        "seconds_until_counted_after_caught_up": counted_after,
        "alert_wait_seconds": args.alert_wait,
        "alert_states": states,
        "history_rows_before": rows_before,
        "history_rows_after": rows_after,
        "history_rows_expected_if_nothing_lost": expected,
        "history_rows_missing": history_missing(expected, rows_after),
        "date": time.strftime("%Y-%m-%d", time.gmtime()),
    }
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    (OUTPUT_DIR / f"poison-record-rejected-{args.rejected}.json").write_text(
        json.dumps(result, indent=2) + "\n"
    )
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description="Drill: records that the parser refuses.")
    parser.add_argument(
        "--before", type=int, default=3, help="valid records before the first fault"
    )
    parser.add_argument("--rejected", type=int, default=1, help="refused records")
    parser.add_argument("--spacing", type=float, default=20.0, help="seconds between refused ones")
    parser.add_argument("--after", type=int, default=3, help="valid records behind the last fault")
    parser.add_argument("--warmup", type=float, default=30.0)
    parser.add_argument("--catch-up-timeout", type=float, default=120.0)
    parser.add_argument("--metric-wait", type=float, default=60.0)
    parser.add_argument("--alert-wait", type=float, default=45.0)
    parser.add_argument("--settle-wait", type=float, default=8.0)
    parser.add_argument("--keep", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    if args.rejected < 1:
        parser.error("--rejected must be at least 1")
    if args.dry_run:
        print(f"project {base.PROJECT}, group {GROUP}")
        print(
            f"{args.before} valid records, {args.rejected} refused ones {args.spacing:.0f} s apart, "
            f"{args.after} valid records, then {args.alert_wait:.0f} s for the alert"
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
