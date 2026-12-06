"""Soak: the generic job for user_play_count_1h runs for hours at a constant rate.

    python scripts/soak_stream_job.py --dry-run
    python scripts/soak_stream_job.py --minutes 20 --spec /opt/flink/specs/<spec with a short ttl>
    caffeinate -dimsu python scripts/soak_stream_job.py --minutes 1800

The script submits the job with parallelism 1, sends events with a constant rate to one partition
and stamps every event with the wall clock, so that the windows, the watermark and the dedupe
timers (processing time) behave as in production. Every --redeliver-every events the same event
is sent again 30 seconds later. A thread reads the feature topic while the run goes on and folds
the records into a sum, so that the memory of the script stays constant.

At the end a progress event closes the last windows. The sum of the last play_count of every
(user, window) must equal 60 times the number of unique events: an event belongs to exactly 60
windows (1 hour window, slide 1 minute). Samples go to output/soak/ while the run goes on, the
report at the end. The run is a measurement on one laptop, not a guarantee.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import re
import statistics
import subprocess
import sys
import threading
import time
from collections import deque
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parent))
from drill_taskmanager_loss import (  # noqa: E402
    BOOTSTRAP,
    DELIVERY_ERRORS,
    TOPIC_CONFIG,
    compose,
    flink_api,
    make_event,
    publish,
    wait_for,
)

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "output" / "soak"
SPEC = "/opt/flink/specs/user_play_count_1h.yaml"
WINDOWS_PER_EVENT = 60
REDELIVERY_DELAY_S = 30.0
FIELDS = [
    "t",
    "sent",
    "job_state",
    "restarts",
    "checkpoints",
    "checkpoint_ms",
    "state_bytes",
    "heap_mb",
    "container_mb",
    "lag",
    "freshness_s",
    "open_windows",
    "sample_errors",
]
UNIT_MB = {
    "B": 1 / 1048576,
    "KiB": 1 / 1024,
    "kB": 1 / 1024,
    "MiB": 1,
    "MB": 1,
    "GiB": 1024,
    "GB": 1024,
}


class WindowFold:
    """Sum of the last count of every (user, window), in constant memory."""

    def __init__(self, users: set[str], keep_seconds: float) -> None:
        self.users = users
        self.keep = keep_seconds
        self.open: dict[tuple[str, int], int] = {}
        self.total = 0
        self.records = 0
        self.skipped = 0
        self.max_observation = 0
        self.lock = threading.Lock()

    def add(self, user: str, observation: int, count: int) -> bool:
        with self.lock:
            if user not in self.users:
                self.skipped += 1
                return False
            self.records += 1
            key = (user, observation)
            if count > self.open.get(key, -1):
                self.open[key] = count
            self.max_observation = max(self.max_observation, observation)
            return True

    def flush(self, *, final: bool = False) -> None:
        with self.lock:
            cutoff = self.max_observation - self.keep
            for key in [k for k in self.open if final or k[1] < cutoff]:
                self.total += self.open.pop(key)


def last_observation(last_event: float) -> int:
    """Largest minute boundary t with last_event <= t < last_event + 1 hour."""
    return (math.ceil((last_event + 3600) / 60) - 1) * 60


def probe(state: dict[str, Any], function, default: Any = "") -> Any:
    try:
        return function()
    except Exception:
        state["errors"] += 1
        return default


def container_mb(service: str) -> float | str:
    ids = compose("ps", "-q", service).stdout.split()
    out = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", ids[0]],
        check=True,
        text=True,
        capture_output=True,
        timeout=30,
    ).stdout
    match = re.fullmatch(r"([\d.]+)\s*([A-Za-z]+)", out.split("/")[0].strip())
    if match is None or match.group(2) not in UNIT_MB:
        return ""
    return round(float(match.group(1)) * UNIT_MB[match.group(2)], 1)


def submit(run: str, topics: dict[str, str], spec: str) -> str:
    done = compose(
        "exec", "-T", "jobmanager", "/opt/flink/bin/flink", "run", "--detached",
        "--parallelism", "1",
        "--python", "/opt/flink/jobs/feature_from_spec.py",
        "--spec", spec,
        "--input-topic", topics["input"],
        "--feature-topic", topics["features"],
        "--late-topic", topics["late"],
        "--group-id", f"soak-group-{run}",
        "--job-name", f"soak-{run}",
    )  # fmt: skip
    match = re.search(r"JobID\s+([0-9a-fA-F]{32})", f"{done.stdout}\n{done.stderr}")
    if match is None:
        raise RuntimeError(f"No job id in the output:\n{done.stdout}\n{done.stderr}")
    return match.group(1)


def read_features(topic: str, fold: WindowFold, state: dict[str, Any], stop) -> None:
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"soak-reader-{uuid4().hex}",
            "enable.auto.commit": False,
        }
    )
    consumer.assign([TopicPartition(topic, 0, 0)])
    try:
        while not stop.is_set():
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error() is not None:
                state["reader_errors"] += 1
                continue
            try:
                record = json.loads(message.value())
                if record.get("feature_name") != "user_play_count_1h":
                    continue
                moment = datetime.fromisoformat(record["observation_time"])
                observation = int(moment.timestamp())
                if fold.add(record["user_id"], observation, int(record["play_count"])):
                    state["latest_observation"] = max(state["latest_observation"], observation)
            except (KeyError, ValueError, TypeError):
                state["reader_errors"] += 1
    finally:
        consumer.close()


def sample(job_id, topic, group, t0, state, fold, rows, handle, stop, args) -> None:
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {"bootstrap.servers": BOOTSTRAP, "group.id": group, "enable.auto.commit": False}
    )
    partition = TopicPartition(topic, 0)
    writer = csv.DictWriter(handle, fieldnames=FIELDS, restval="")
    writer.writeheader()
    every = max(1, round(60 / args.sample))
    n = 0

    def lag() -> int:
        committed = consumer.committed([partition], timeout=5)[0].offset
        high = consumer.get_watermark_offsets(partition, timeout=5, cached=False)[1]
        return high - max(committed, 0)

    def restarts() -> Any:
        metric = flink_api(f"jobs/{job_id}/metrics?get=numRestarts")
        return int(metric[0]["value"]) if metric else ""

    def heap() -> Any:
        manager = flink_api("taskmanagers")["taskmanagers"][0]["id"]
        metric = flink_api(f"taskmanagers/{manager}/metrics?get=Status.JVM.Memory.Heap.Used")
        return round(float(metric[0]["value"]) / 1048576, 1) if metric else ""

    try:
        while not stop.is_set():
            row: dict[str, Any] = {"t": round(time.monotonic() - t0, 1), "sent": state["sent"]}
            row["job_state"] = probe(state, lambda: flink_api(f"jobs/{job_id}")["state"])
            row["restarts"] = probe(state, restarts)
            stats = probe(state, lambda: flink_api(f"jobs/{job_id}/checkpoints"), {})
            done = (stats.get("latest") or {}).get("completed") or {}
            row["checkpoints"] = (stats.get("counts") or {}).get("completed", "")
            row["checkpoint_ms"] = done.get("end_to_end_duration", "")
            row["state_bytes"] = done.get("state_size", "")
            row["heap_mb"] = probe(state, heap)
            row["lag"] = probe(state, lag)
            if state["latest_observation"]:
                row["freshness_s"] = round(time.time() - state["latest_observation"], 1)
            if n % every == 0:
                row["container_mb"] = probe(state, lambda: container_mb("taskmanager"))
            fold.flush()
            row["open_windows"] = len(fold.open)
            row["sample_errors"] = state["errors"]
            rows.append(row)
            writer.writerow(row)
            handle.flush()
            n += 1
            stop.wait(args.sample)
    finally:
        consumer.close()


def numbers(rows: list[dict[str, Any]], key: str) -> list[tuple[float, float]]:
    return [(r["t"], float(r[key])) for r in rows if r.get(key) not in (None, "")]


def summary(points: list[tuple[float, float]]) -> dict[str, Any]:
    values = sorted(v for _, v in points)
    if not values:
        return {}
    return {
        "min": values[0],
        "median": statistics.median(values),
        "p99": values[int(0.99 * (len(values) - 1))],
        "max": values[-1],
    }


def slope_per_hour(points: list[tuple[float, float]], since: float) -> float | None:
    chosen = [(t, v) for t, v in points if t >= since]
    if len(chosen) < 10:
        return None
    mean_t = statistics.fmean(t for t, _ in chosen)
    mean_v = statistics.fmean(v for _, v in chosen)
    spread = sum((t - mean_t) ** 2 for t, _ in chosen)
    if spread == 0:
        return None
    return round(sum((t - mean_t) * (v - mean_v) for t, v in chosen) / spread * 3600, 3)


def analyse(rows: list[dict[str, Any]], duration: float) -> dict[str, Any]:
    rows = [r for r in rows if r["t"] <= duration]
    out: dict[str, Any] = {}
    for key in ("lag", "checkpoint_ms", "freshness_s"):
        out[key] = summary(numbers(rows, key))
    for key in ("heap_mb", "container_mb", "state_bytes"):
        points = numbers(rows, key)
        out[key] = {
            **summary(points),
            "slope_per_hour_after_1h": slope_per_hour(points, 3600),
            "slope_per_hour_last_4h": slope_per_hour(points, max(0.0, duration - 4 * 3600)),
        }
    states = [r.get("job_state") for r in rows if r.get("job_state") not in (None, "")]
    out["samples"] = len(rows)
    out["samples_not_running"] = sum(1 for s in states if s != "RUNNING")
    restarts = [int(r["restarts"]) for r in rows if r.get("restarts") not in (None, "")]
    out["max_restarts"] = max(restarts) if restarts else None
    return out


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--rate", type=int, default=10, help="events per second")
    parser.add_argument("--minutes", type=float, default=20, help="minutes of load")
    parser.add_argument("--users", type=int, default=1000)
    parser.add_argument("--spec", default=SPEC, help="spec path inside the jobmanager container")
    parser.add_argument("--redeliver-every", type=int, default=50, help="0 disables redelivery")
    parser.add_argument("--sample", type=int, default=10, help="seconds between samples")
    parser.add_argument("--wait", type=int, default=900, help="seconds to wait for the last window")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    duration = args.minutes * 60
    total = int(args.rate * duration)
    users = [f"soak_user_{i}" for i in range(args.users)]
    per_user_hour = args.rate * 3600 / args.users
    print(
        f"plan: about {total} events at {args.rate}/s for {args.minutes} minutes, "
        f"{len(users)} users, {per_user_hour:.1f} events per user and hour, "
        f"redelivery every {args.redeliver_every}, spec {args.spec}\n"
        f"dedupe keys per hour of ttl: {args.rate * 3600}; "
        f"feature records per hour if every user has an event in every window: "
        f"{len(users) * 60 if per_user_hour >= 1 else 'fewer'}"
    )
    if args.dry_run:
        return 0

    from confluent_kafka import Consumer, Producer, TopicPartition
    from confluent_kafka.admin import AdminClient, NewTopic

    run = uuid4().hex[:8]
    prefix = f"featureforge-stream.soak.{run}"
    topics = {k: f"{prefix}.{k}" for k in ("input", "features", "late")}
    configs = {
        "input": TOPIC_CONFIG,
        "features": {**TOPIC_CONFIG, "retention.ms": str(3 * 3600 * 1000)},
        "late": TOPIC_CONFIG,
    }
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    OUTPUT.mkdir(parents=True, exist_ok=True)
    state: dict[str, Any] = {
        "sent": 0, "redelivered": 0, "errors": 0, "reader_errors": 0, "latest_observation": 0,
    }  # fmt: skip
    fold = WindowFold(set(users), keep_seconds=2 * 3600)
    rows: list[dict[str, Any]] = []
    stop = threading.Event()
    report: dict[str, Any] = {"run": run, "args": vars(args), "topics": topics}
    job_id: str | None = None
    handle = (OUTPUT / f"soak-{stamp}.csv").open("w", newline="")
    ok = False
    try:
        for future in admin.create_topics(
            [NewTopic(topics[n], 1, 1, config=configs[n]) for n in topics]
        ).values():
            future.result(30)
        wait_for(lambda: flink_api("overview")["slots-available"] >= 1, "a free slot", 120)
        job_id = submit(run, topics, args.spec)
        wait_for(lambda: flink_api(f"jobs/{job_id}")["state"] == "RUNNING", "the running job", 240)
        report["job_id"] = job_id
        report["checkpoint_interval_ms"] = flink_api(f"jobs/{job_id}/checkpoints/config").get(
            "interval"
        )
        producer = Producer({"bootstrap.servers": BOOTSTRAP})
        t0 = time.monotonic()
        for target, arguments in (
            (read_features, (topics["features"], fold, state, stop)),
            (
                sample,
                (job_id, topics["input"], f"soak-group-{run}", t0, state, fold, rows, handle,
                 stop, args),
            ),
        ):  # fmt: skip
            threading.Thread(target=target, args=arguments, daemon=True).start()

        pending: deque[tuple[float, Any]] = deque()
        last_event = time.time()
        try:
            i = 0
            while time.monotonic() - t0 < duration:
                time.sleep(max(0.0, t0 + i / args.rate - time.monotonic()))
                last_event = time.time()
                moment = datetime.fromtimestamp(last_event, UTC)
                event = make_event(users[i % len(users)], 0, at=moment)
                publish(producer, topics["input"], [event])
                state["sent"] += 1
                if args.redeliver_every and i % args.redeliver_every == 0:
                    again = event.model_copy(
                        update={"ingested_at": event.ingested_at + timedelta(minutes=5)}
                    )
                    pending.append((time.monotonic() + REDELIVERY_DELAY_S, again))
                while pending and pending[0][0] <= time.monotonic():
                    publish(producer, topics["input"], [pending.popleft()[1]])
                    state["redelivered"] += 1
                i += 1
        except KeyboardInterrupt:
            print("interrupted: closing the run with the events sent so far", file=sys.stderr)

        leftovers = [item[1] for item in pending]
        state["redelivered"] += len(leftovers)
        progress_at = datetime.fromtimestamp(last_event + 90 * 60, UTC)
        progress = make_event(f"progress_{run}", 0, at=progress_at)
        publish(producer, topics["input"], [*leftovers, progress])
        producer.flush(30)
        target_observation = last_observation(last_event)
        reached = True
        try:
            wait_for(
                lambda: state["latest_observation"] >= target_observation,
                "the last window",
                args.wait,
            )
            time.sleep(15)
        except RuntimeError:
            reached = False
        stop.set()
        time.sleep(args.sample + 1)
        fold.flush(final=True)

        probe_consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"probe-{run}"})
        late_low, late_high = probe_consumer.get_watermark_offsets(
            TopicPartition(topics["late"], 0), timeout=10, cached=False
        )
        in_low, in_high = probe_consumer.get_watermark_offsets(
            TopicPartition(topics["input"], 0), timeout=10, cached=False
        )
        out_low, out_high = probe_consumer.get_watermark_offsets(
            TopicPartition(topics["features"], 0), timeout=10, cached=False
        )
        probe_consumer.close()
        try:
            entries = flink_api(f"jobs/{job_id}/exceptions")["exceptionHistory"]["entries"]
            exceptions: Any = [
                {"timestamp": e.get("timestamp"), "name": e.get("exceptionName")}
                for e in entries[:5]
            ]
        except Exception:
            exceptions = None
        analysis = analyse(rows, duration)
        checks = {
            "last_window_reached": reached,
            "sum_of_window_counts": fold.total == WINDOWS_PER_EVENT * state["sent"],
            "input_records": in_high - in_low == state["sent"] + state["redelivered"] + 1,
            "late_topic_empty": late_low == late_high,
            "no_delivery_errors": not DELIVERY_ERRORS,
            "no_restarts": analysis["max_restarts"] in (0, None),
            "always_running": analysis["samples_not_running"] == 0,
            "no_reader_errors": state["reader_errors"] == 0,
            "no_exceptions": not exceptions,
        }
        ok = all(checks.values())
        report.update(
            {
                "sent_unique": state["sent"],
                "redelivered": state["redelivered"],
                "sum_expected": WINDOWS_PER_EVENT * state["sent"],
                "sum_observed": fold.total,
                "feature_records": fold.records,
                "feature_records_skipped": fold.skipped,
                "input_records": in_high - in_low,
                "features_earliest": out_low,
                "features_latest": out_high,
                "late_events": late_high - late_low,
                "sample_errors": state["errors"],
                "reader_errors": state["reader_errors"],
                "delivery_errors": DELIVERY_ERRORS[:5],
                "exceptions": exceptions,
                "checks": checks,
                "analysis": analysis,
            }
        )
    except Exception as error:
        report["error"] = repr(error)
    finally:
        stop.set()
        handle.close()
        if job_id:
            compose(
                "exec", "-T", "jobmanager", "/opt/flink/bin/flink", "cancel", job_id, check=False
            )
        report["result"] = "ok" if ok else "mismatch"
        if not ok:
            print(f"topics kept for inspection: {list(topics.values())}", file=sys.stderr)
        else:
            try:
                for future in admin.delete_topics(
                    list(topics.values()), operation_timeout=15
                ).values():
                    future.result(30)
            except Exception as error:
                print(f"topics not deleted: {error}", file=sys.stderr)
    (OUTPUT / f"soak-{stamp}.json").write_text(json.dumps(report, indent=2, default=str))
    print(json.dumps(report, indent=2, default=str))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
