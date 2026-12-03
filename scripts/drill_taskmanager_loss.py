#!/usr/bin/env python
"""Drill: the TaskManager is killed while events arrive at a constant rate.

    python scripts/drill_taskmanager_loss.py --dry-run
    python scripts/drill_taskmanager_loss.py --rate 10 --duration 60 --kill-at 20 --down 15
    python scripts/drill_taskmanager_loss.py --no-kill

The script submits the generic job for user_play_count_1h with the cluster restart strategy, sends
events with a constant rate to one partition, kills the TaskManager container, starts it again after
--down seconds and samples the job once per second. At the end it sends a part of the events again
together with a progress event and compares the highest count per user with the number of events
sent. A count above the number means the dedupe state was lost, a count below means an event is
missing. It also checks that Kafka holds every record that was sent. The report goes to
output/drills/. On a mismatch the topics stay for inspection. Run it alone: it kills the shared
TaskManager.
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import subprocess
import sys
import threading
import time
import urllib.request
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "output" / "drills"
BOOTSTRAP = "127.0.0.1:9092"
FLINK = "http://127.0.0.1:8081"
SPEC = "/opt/flink/specs/user_play_count_1h.yaml"
START = datetime(2026, 1, 1, 11, 0, tzinfo=UTC)
FIELDS = ["t", "sent", "job_state", "restarts", "checkpoints", "lag"]
DELIVERY_ERRORS: list[str] = []
TOPIC_CONFIG = {"retention.ms": "-1", "message.timestamp.type": "LogAppendTime"}


def compose(*arguments: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    done = subprocess.run(
        ["docker", "compose", *arguments],
        cwd=ROOT,
        check=False,
        text=True,
        capture_output=True,
        timeout=180,
    )
    if check and done.returncode != 0:
        raise RuntimeError(f"docker compose {arguments} failed:\n{done.stdout}\n{done.stderr}")
    return done


def flink_api(path: str) -> Any:
    with urllib.request.urlopen(f"{FLINK}/{path}", timeout=10) as response:
        return json.load(response)


def make_event(user_id: str, offset_seconds: float, *, at: datetime | None = None):
    from featureforge.streaming.contracts.events import InteractionEventV1

    moment = at or START + timedelta(seconds=offset_seconds)
    return InteractionEventV1(
        event_id=uuid4(),
        event_time=moment,
        ingested_at=moment,
        user_id=user_id,
        content_id=f"content_{uuid4().hex}",
        event_type="play",
        play_seconds=0,
        source="web",
        schema_version="v1",
    )


def publish(producer, topic: str, events: list) -> None:
    def delivered(error, message) -> None:
        if error is not None:
            DELIVERY_ERRORS.append(str(error))

    for event in events:
        producer.produce(
            topic, partition=0, value=event.model_dump_json().encode("utf-8"), on_delivery=delivered
        )
        producer.poll(0)


def wait_for(condition, what: str, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if condition():
            return
        time.sleep(1)
    raise RuntimeError(f"Timed out waiting for {what}")


def submit(run: str, topics: dict[str, str]) -> str:
    done = compose(
        "exec",
        "-T",
        "jobmanager",
        "/opt/flink/bin/flink",
        "run",
        "--detached",
        "--parallelism",
        "1",
        "--python",
        "/opt/flink/jobs/feature_from_spec.py",
        "--spec",
        SPEC,
        "--input-topic",
        topics["input"],
        "--feature-topic",
        topics["features"],
        "--late-topic",
        topics["late"],
        "--group-id",
        f"drill-group-{run}",
        "--job-name",
        f"drill-taskmanager-{run}",
    )
    match = re.search(r"JobID\s+([0-9a-fA-F]{32})", f"{done.stdout}\n{done.stderr}")
    if match is None:
        raise RuntimeError(f"No job id in the output:\n{done.stdout}\n{done.stderr}")
    return match.group(1)


def sample(job_id, topic, group, t0, state, rows, stop) -> None:
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {"bootstrap.servers": BOOTSTRAP, "group.id": group, "enable.auto.commit": False}
    )
    partition = TopicPartition(topic, 0)
    try:
        while not stop.is_set():
            row: dict[str, Any] = {"t": round(time.monotonic() - t0, 1), "sent": state["sent"]}
            try:
                row["job_state"] = flink_api(f"jobs/{job_id}")["state"]
                metric = flink_api(f"jobs/{job_id}/metrics?get=numRestarts")
                row["restarts"] = int(metric[0]["value"]) if metric else ""
                row["checkpoints"] = flink_api(f"jobs/{job_id}/checkpoints")["counts"]["completed"]
            except Exception:
                pass
            try:
                committed = consumer.committed([partition], timeout=5)[0].offset
                high = consumer.get_watermark_offsets(partition, timeout=5, cached=False)[1]
                row["lag"] = high - max(committed, 0)
            except Exception:
                pass
            rows.append(row)
            stop.wait(1.0)
    finally:
        consumer.close()


def disturb(args, t0, marks) -> None:
    time.sleep(max(0.0, t0 + args.kill_at - time.monotonic()))
    marks["kill"] = round(time.monotonic() - t0, 1)
    compose("kill", "taskmanager")
    time.sleep(max(0.0, t0 + args.kill_at + args.down - time.monotonic()))
    marks["up"] = round(time.monotonic() - t0, 1)
    compose("up", "-d", "taskmanager")


def audit(topic, users, expected, wait):
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"drill-audit-{uuid4().hex}",
            "enable.auto.commit": False,
        }
    )
    consumer.assign([TopicPartition(topic, 0, 0)])
    seen = dict.fromkeys(users, 0)
    trace: dict[str, list[int]] = {u: [] for u in users}
    start, reached = time.monotonic(), None
    try:
        while time.monotonic() - start < wait:
            message = consumer.poll(1.0)
            if message is not None and message.error() is None:
                record = json.loads(message.value())
                user = record.get("user_id")
                if record.get("feature_name") == "user_play_count_1h" and user in seen:
                    count = record.get("play_count", 0)
                    trace[user].append(count)
                    seen[user] = max(seen[user], count)
            if reached is None and all(seen[u] >= expected[u] for u in users):
                reached = time.monotonic() - start
            if reached is not None and time.monotonic() - start > reached + 10:
                break
    finally:
        consumer.close()
    return seen, reached, trace


def derive(rows, marks) -> dict:
    after = [r for r in rows if r["t"] >= marks.get("kill", 1e9)]
    down = next((r["t"] for r in after if r.get("job_state") not in (None, "RUNNING")), None)
    back = next(
        (
            r["t"]
            for r in after
            if down is not None and r["t"] > down and r.get("job_state") == "RUNNING"
        ),
        None,
    )
    lags = [r["lag"] for r in rows if isinstance(r.get("lag"), int)]
    return {
        "seen_not_running_at_s": down,
        "running_again_at_s": back,
        "seconds_kill_to_running": None if back is None else round(back - marks["kill"], 1),
        "max_lag_records": max(lags) if lags else None,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--rate", type=int, default=10, help="events per second")
    parser.add_argument("--duration", type=int, default=60, help="seconds of load")
    parser.add_argument("--kill-at", type=int, default=20, help="second of the kill")
    parser.add_argument("--down", type=int, default=15, help="seconds the TaskManager stays down")
    parser.add_argument("--users", type=int, default=5)
    parser.add_argument("--redeliver-every", type=int, default=7, help="0 disables redelivery")
    parser.add_argument("--wait", type=int, default=180, help="seconds to wait for the result")
    parser.add_argument("--no-kill", action="store_true", help="control run without the kill")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    total = args.rate * args.duration
    users = [f"drill_user_{i}" for i in range(args.users)]
    print(
        f"plan: {total} events at {args.rate}/s for {args.duration}s, {len(users)} users, "
        f"kill at {args.kill_at}s for {args.down}s, control run: {args.no_kill}"
    )
    if args.dry_run:
        return 0

    from confluent_kafka import Consumer, Producer, TopicPartition
    from confluent_kafka.admin import AdminClient, NewTopic

    run = uuid4().hex[:8]
    prefix = f"featureforge-stream.drill.taskmanager.{run}"
    topics = {
        "input": f"{prefix}.input",
        "features": f"{prefix}.features",
        "late": f"{prefix}.late",
    }
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    job_id: str | None = None
    marks: dict[str, float] = {}
    rows: list[dict[str, Any]] = []
    report: dict[str, Any] = {}
    state, stop = {"sent": 0}, threading.Event()
    try:
        for future in admin.create_topics(
            [NewTopic(t, 1, 1, config=TOPIC_CONFIG) for t in topics.values()]
        ).values():
            future.result(30)
        wait_for(lambda: flink_api("overview")["slots-available"] >= 1, "a free slot", 120)
        job_id = submit(run, topics)
        wait_for(lambda: flink_api(f"jobs/{job_id}")["state"] == "RUNNING", "the running job", 240)
        interval = flink_api(f"jobs/{job_id}/checkpoints/config").get("interval")

        producer = Producer({"bootstrap.servers": BOOTSTRAP})
        t0 = time.monotonic()
        threading.Thread(
            target=sample,
            args=(job_id, topics["input"], f"drill-group-{run}", t0, state, rows, stop),
            daemon=True,
        ).start()
        if not args.no_kill:
            threading.Thread(target=disturb, args=(args, t0, marks), daemon=True).start()

        sent = []
        spacing = 3598.0 / total
        for i in range(total):
            time.sleep(max(0.0, t0 + i / args.rate - time.monotonic()))
            event = make_event(users[i % len(users)], 1.0 + i * spacing)
            publish(producer, topics["input"], [event])
            sent.append(event)
            state["sent"] = i + 1
        producer.flush(30)
        wait_for(lambda: args.no_kill or "up" in marks, "the restart of the TaskManager", 120)
        wait_for(lambda: flink_api(f"jobs/{job_id}")["state"] == "RUNNING", "the running job", 240)

        again = [
            e.model_copy(update={"ingested_at": e.ingested_at + timedelta(minutes=5)})
            for e in (sent[:: args.redeliver_every] if args.redeliver_every else [])
        ]
        progress = make_event(f"progress_{run}", 0, at=datetime(2026, 1, 1, 12, 11, tzinfo=UTC))
        publish(producer, topics["input"], [*again, progress])
        producer.flush(30)

        expected = {u: sum(1 for e in sent if e.user_id == u) for u in users}
        redelivered_per_user = {u: sum(1 for e in again if e.user_id == u) for u in users}
        observed, reached, trace = audit(topics["features"], users, expected, args.wait)
        probe = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"probe-{run}"})
        low, high = probe.get_watermark_offsets(
            TopicPartition(topics["late"], 0), timeout=10, cached=False
        )
        in_low, in_high = probe.get_watermark_offsets(
            TopicPartition(topics["input"], 0), timeout=10, cached=False
        )
        f_low, f_high = probe.get_watermark_offsets(
            TopicPartition(topics["features"], 0), timeout=10, cached=False
        )
        probe.close()
        input_records, input_expected = in_high - in_low, total + len(again) + 1
        latest = flink_api(f"jobs/{job_id}/checkpoints").get("latest", {})
        exceptions: Any
        try:
            entries = flink_api(f"jobs/{job_id}/exceptions")["exceptionHistory"]["entries"]
            exceptions = [
                {"timestamp": e.get("timestamp"), "name": e.get("exceptionName")}
                for e in entries[:5]
            ]
        except Exception:
            exceptions = None
        ok = (
            observed == expected
            and low == high
            and input_records == input_expected
            and not DELIVERY_ERRORS
        )
        report = {
            "run": run,
            "args": vars(args),
            "job_id": job_id,
            "checkpoint_interval_ms": interval,
            "marks": marks,
            "restored": latest.get("restored"),
            "expected": expected,
            "observed": observed,
            "seconds_to_expected_count": reached,
            "late_events": high - low,
            "redelivered": len(again),
            "redelivered_per_user": redelivered_per_user,
            "input_records": input_records,
            "input_expected": input_expected,
            "delivery_errors": DELIVERY_ERRORS[:5],
            "exceptions": exceptions,
            "trace_of_mismatching_users": {
                u: trace[u] for u in users if observed[u] != expected[u]
            },
            "topics": topics,
            "features_earliest": f_low,
            "features_latest": f_high,
            **derive(rows, marks),
            "result": "ok" if ok else "mismatch",
        }
    finally:
        stop.set()
        compose("up", "-d", "taskmanager", check=False)
        if job_id:
            compose(
                "exec", "-T", "jobmanager", "/opt/flink/bin/flink", "cancel", job_id, check=False
            )
        if report.get("result") != "ok":
            print(f"topics kept for inspection: {list(topics.values())}", file=sys.stderr)
        else:
            try:
                for future in admin.delete_topics(
                    list(topics.values()), operation_timeout=15
                ).values():
                    future.result(30)
            except Exception as error:
                print(f"topics not deleted: {error}", file=sys.stderr)

    OUTPUT.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    (OUTPUT / f"taskmanager-loss-{stamp}.json").write_text(
        json.dumps(report, indent=2, default=str)
    )
    with (OUTPUT / f"taskmanager-loss-{stamp}.csv").open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS, restval="")
        writer.writeheader()
        writer.writerows(rows)
    print(json.dumps(report, indent=2, default=str))
    return 0 if report.get("result") == "ok" else 1


if __name__ == "__main__":
    sys.exit(main())
