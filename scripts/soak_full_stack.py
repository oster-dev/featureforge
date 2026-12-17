"""Soak of the whole stack: Kafka, the generic Flink job, the materializer, Redis and the service.

    docker compose up -d --build
    python scripts/soak_full_stack.py --dry-run
    python scripts/soak_full_stack.py --minutes 15 --warmup 5 --wait 600
    caffeinate -dimsu python scripts/soak_full_stack.py --minutes 2880

The load of scripts/soak_stream_job.py (constant rate, redelivery, sum of the windows) runs
unchanged. In addition the spec-driven materializer runs as a process on the feature topic of the
run, a thread asks the service for random users at a constant rate, and a thread polls the phases
of every new checkpoint from the Flink REST API. The TaskManager log goes to a file. At the end the
service must return, for every user, the count of the last window that the job emitted.
The run is a measurement on one laptop, not a guarantee.
"""

from __future__ import annotations

import argparse
import csv
import json
import random
import subprocess
import sys
import threading
import time
import urllib.request
from collections import Counter, deque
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
from soak_stream_job import (  # noqa: E402
    OUTPUT,
    REDELIVERY_DELAY_S,
    ROOT,
    SPEC,
    WINDOWS_PER_EVENT,
    WindowFold,
    analyse,
    last_observation,
    probe,
    read_features,
    sample,
    submit,
)

LOCAL_SPEC = ROOT / "feature_repo" / "specs" / "user_play_count_1h.yaml"
FEATURE = "user_play_count_1h"
GOOD = ("ok", "stale")
CKPT_FIELDS = [
    "t", "checkpoint_id", "vertex", "subtask", "end_to_end_ms", "start_delay_ms",
    "sync_ms", "async_ms", "alignment_ms", "size_bytes",
]  # fmt: skip


class TrackingFold(WindowFold):
    """WindowFold that also keeps the latest (observation, count) of every user."""

    def __init__(self, users: set[str], keep_seconds: float) -> None:
        super().__init__(users, keep_seconds)
        self.latest: dict[str, tuple[int, int]] = {}

    def add(self, user: str, observation: int, count: int) -> bool:
        accepted = super().add(user, observation, count)
        if accepted:
            with self.lock:
                best = self.latest.get(user)
                if best is None or (observation, count) > best:
                    self.latest[user] = (observation, count)
        return accepted


def percentile(values: list[float], share: float) -> float | None:
    ordered = sorted(values)
    return round(ordered[int(share * (len(ordered) - 1))], 1) if ordered else None


class ServiceLoad:
    """Constant rate of lookups against the service, with a status count per hour."""

    def __init__(self, url, users, rate, batch, warmup_s, abort) -> None:
        self.url = url.rstrip("/") + "/v1/features/lookup"
        self.users, self.batch, self.interval = users, batch, 1.0 / rate
        self.warmup, self.abort = warmup_s, abort
        self.hours: dict[int, dict[str, Any]] = {}
        self.warm: Counter = Counter()
        self.recent: deque = deque()
        self.violation: str | None = None
        self.requests = 0

    def lookup(self, names: list[str]) -> tuple[float, list[dict[str, Any]]]:
        body = json.dumps(
            {"features": [{"name": FEATURE}], "entities": [{"user_id": u} for u in names]}
        ).encode()
        request = urllib.request.Request(
            self.url, data=body, headers={"Content-Type": "application/json"}
        )
        started = time.monotonic()
        try:
            with urllib.request.urlopen(request, timeout=5) as response:
                entries = json.load(response).get("entries", [])
        except Exception:
            return time.monotonic() - started, [{"status": "request_error"}] * len(names)
        return time.monotonic() - started, entries

    def run(self, stop: threading.Event, t0: float) -> None:
        rng = random.Random(7)
        n = 0
        while not stop.is_set():
            wait = t0 + n * self.interval - time.monotonic()
            if wait > 0 and stop.wait(wait):
                break
            n += 1
            elapsed = time.monotonic() - t0
            latency, entries = self.lookup(rng.sample(self.users, self.batch))
            statuses = Counter(e.get("status", "?") for e in entries)
            hour = self.hours.setdefault(
                int(elapsed // 3600), {"statuses": Counter(), "latency": []}
            )
            hour["statuses"].update(statuses)
            hour["latency"].append(latency * 1000)
            self.requests += 1
            if elapsed < self.warmup:
                continue
            bad = sum(c for s, c in statuses.items() if s not in GOOD)
            self.warm["entries"] += len(entries)
            self.warm["bad"] += bad
            self.recent.append((elapsed, len(entries), bad))
            while self.recent and self.recent[0][0] < elapsed - 300:
                self.recent.popleft()
            total = sum(r[1] for r in self.recent)
            wrong = sum(r[2] for r in self.recent)
            if total >= 500 and wrong / total > 0.01 and self.violation is None:
                self.violation = (
                    f"{wrong} of {total} entries in 5 minutes were neither ok nor stale "
                    f"at {elapsed:.0f} s"
                )
                self.abort.set()

    def per_hour(self) -> list[dict[str, Any]]:
        return [
            {
                "hour": h,
                "requests": len(v["latency"]),
                "p50_ms": percentile(v["latency"], 0.5),
                "p99_ms": percentile(v["latency"], 0.99),
                "max_ms": percentile(v["latency"], 1.0),
                "statuses": dict(v["statuses"]),
            }
            for h, v in sorted(self.hours.items())
        ]


def final_check(load: ServiceLoad, tracker: TrackingFold, seconds: float) -> list[dict[str, Any]]:
    names = sorted(tracker.latest)
    deadline = time.monotonic() + seconds
    while True:
        wrong: list[dict[str, Any]] = []
        for i in range(0, len(names), load.batch):
            chunk = names[i : i + load.batch]
            _, entries = load.lookup(chunk)
            got = {(e.get("entity") or {}).get("user_id"): e for e in entries}
            for user in chunk:
                entry = got.get(user) or {}
                expected = tracker.latest[user][1]
                value = (entry.get("values") or {}).get("play_count")
                if entry.get("status") not in GOOD or value != expected:
                    wrong.append(
                        {"user": user, "status": entry.get("status"), "got": value,
                         "expected": expected}
                    )  # fmt: skip
        if not wrong or time.monotonic() > deadline:
            return wrong
        time.sleep(15)


def extras(job_id, topic, group, t0, state, stop, ckpt_handle, lag_handle) -> None:
    """Every 30 s: lag of the materializer and the phases of each new checkpoint."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {"bootstrap.servers": BOOTSTRAP, "group.id": group, "enable.auto.commit": False}
    )
    partition = TopicPartition(topic, 0)
    ckpt, lag_csv = csv.writer(ckpt_handle), csv.writer(lag_handle)
    ckpt.writerow(CKPT_FIELDS)
    lag_csv.writerow(["t", "materializer_lag"])
    last_id = None

    def lag() -> int:
        committed = consumer.committed([partition], timeout=5)[0].offset
        high = consumer.get_watermark_offsets(partition, timeout=5, cached=False)[1]
        return high - max(committed, 0)

    def phases(t: float) -> None:
        nonlocal last_id
        stats = flink_api(f"jobs/{job_id}/checkpoints")
        cid = ((stats.get("latest") or {}).get("completed") or {}).get("id")
        if cid is None or cid == last_id:
            return
        last_id = cid
        detail = flink_api(f"jobs/{job_id}/checkpoints/details/{cid}")
        for vertex in detail.get("tasks") or {}:
            body = flink_api(f"jobs/{job_id}/checkpoints/details/{cid}/subtasks/{vertex}")
            for s in body.get("subtasks", []):
                if s.get("status") != "completed":
                    continue
                state.setdefault("subtask_example", s)
                c, a = s.get("checkpoint") or {}, s.get("alignment") or {}
                ckpt.writerow([
                    t, cid, vertex, s.get("index"), s.get("end_to_end_duration"),
                    s.get("start_delay"), c.get("sync"), c.get("async"), a.get("duration"),
                    s.get("checkpointed_size", s.get("state_size")),
                ])  # fmt: skip
        ckpt_handle.flush()

    try:
        while not stop.is_set():
            t = round(time.monotonic() - t0, 1)
            value = probe(state, lag, "")
            state["materializer_lag"] = value
            lag_csv.writerow([t, value])
            lag_handle.flush()
            probe(state, lambda stamp=t: phases(stamp))
            stop.wait(30)
    finally:
        consumer.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--rate", type=int, default=10, help="events per second")
    parser.add_argument("--minutes", type=float, default=20)
    parser.add_argument("--users", type=int, default=1000)
    parser.add_argument("--spec", default=SPEC, help="spec path inside the jobmanager container")
    parser.add_argument("--redeliver-every", type=int, default=50)
    parser.add_argument("--sample", type=int, default=10, help="seconds between samples")
    parser.add_argument("--wait", type=int, default=900, help="seconds to wait for the last window")
    parser.add_argument("--service-url", default="http://127.0.0.1:8080")
    parser.add_argument("--query-rate", type=float, default=10, help="lookups per second")
    parser.add_argument("--batch", type=int, default=5, help="entities per lookup")
    parser.add_argument("--warmup", type=float, default=20, help="minutes before serving counts")
    parser.add_argument("--metrics-port", type=int, default=9108)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    duration = args.minutes * 60
    total = int(args.rate * duration)
    users = [f"soak_user_{i}" for i in range(args.users)]
    print(
        f"plan: about {total} events at {args.rate}/s for {args.minutes} minutes, {len(users)} users; "
        f"{args.query_rate} lookups/s of {args.batch} entities "
        f"({args.query_rate * args.batch:.0f} entries/s) against {args.service_url}; "
        f"warmup {args.warmup} minutes"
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
        "materializer_lag": "",
    }  # fmt: skip
    fold = TrackingFold(set(users), keep_seconds=2 * 3600)
    rows: list[dict[str, Any]] = []
    stop, abort = threading.Event(), threading.Event()
    load = ServiceLoad(
        args.service_url, users, args.query_rate, args.batch, args.warmup * 60, abort
    )
    report: dict[str, Any] = {"run": run, "args": vars(args), "topics": topics}
    job_id: str | None = None
    mat: subprocess.Popen | None = None
    logs: subprocess.Popen | None = None
    files = {n: (OUTPUT / f"fullstack-{stamp}.{n}").open("w", newline="") for n in
             ("csv", "ckpt.csv", "lag.csv", "materializer.log", "taskmanager.log")}  # fmt: skip
    ok, abort_reason = False, None
    try:
        wait_for(
            lambda: urllib.request.urlopen(f"{args.service_url}/readyz", timeout=3).status == 200,
            "the service",
            120,
        )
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
        mat_group = f"soak-mat-{run}"

        def start_mat() -> subprocess.Popen:
            return subprocess.Popen(
            [sys.executable, "-m", "featureforge.streaming.materialize_spec",
             "--spec", str(LOCAL_SPEC), "--topic", topics["features"], "--group-id", mat_group,
             "--bootstrap-servers", BOOTSTRAP, "--metrics-port", str(args.metrics_port)],
            stdout=files["materializer.log"], stderr=subprocess.STDOUT, cwd=ROOT,
        )  # fmt: skip

        logs = subprocess.Popen(
            ["docker", "compose", "logs", "-f", "--no-color", "--since", "1s", "taskmanager"],
            stdout=files["taskmanager.log"], stderr=subprocess.STDOUT, cwd=ROOT,
        )  # fmt: skip
        producer = Producer({"bootstrap.servers": BOOTSTRAP})
        t0 = time.monotonic()
        for target, arguments in (
            (read_features, (topics["features"], fold, state, stop)),
            (sample, (job_id, topics["input"], f"soak-group-{run}", t0, state, fold, rows,
                      files["csv"], stop, args)),
            (extras, (job_id, topics["features"], mat_group, t0, state, stop,
                      files["ckpt.csv"], files["lag.csv"])),
            (load.run, (stop, t0)),
        ):  # fmt: skip
            threading.Thread(target=target, args=arguments, daemon=True).start()

        pending: deque[tuple[float, Any]] = deque()
        last_event = time.time()
        try:
            i = 0
            while time.monotonic() - t0 < duration and not abort.is_set():
                time.sleep(max(0.0, t0 + i / args.rate - time.monotonic()))
                last_event = time.time()
                event = make_event(
                    users[i % len(users)], 0, at=datetime.fromtimestamp(last_event, UTC)
                )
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
                if i % (args.rate * 10) == 0:
                    if mat is None and state["latest_observation"]:
                        mat = start_mat()
                    if mat is not None and mat.poll() is not None:
                        abort_reason = f"the materializer exited with code {mat.returncode}"
                        abort.set()
                    elif probe(state, lambda: flink_api(f"jobs/{job_id}")["state"], "") not in (
                        "RUNNING",
                        "",
                    ):
                        abort_reason = "the Flink job is not running"
                        abort.set()
                i += 1
        except KeyboardInterrupt:
            abort_reason = "interrupted by the user"
        abort_reason = abort_reason or load.violation
        elapsed_run = time.monotonic() - t0

        leftovers = [item[1] for item in pending]
        state["redelivered"] += len(leftovers)
        progress = make_event(
            f"progress_{run}", 0, at=datetime.fromtimestamp(last_event + 90 * 60, UTC)
        )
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
        fold.flush(final=True)
        mat_alive = mat is not None and mat.poll() is None
        mismatches = final_check(load, fold, 600) if reached else [{"reason": "window not reached"}]
        stop.set()
        time.sleep(args.sample + 1)

        probe_consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"probe-{run}"})
        marks = {
            n: probe_consumer.get_watermark_offsets(
                TopicPartition(topics[n], 0), timeout=10, cached=False
            )
            for n in topics
        }
        probe_consumer.close()
        try:
            entries = flink_api(f"jobs/{job_id}/exceptions")["exceptionHistory"]["entries"]
            exceptions: Any = [
                {"timestamp": e.get("timestamp"), "name": e.get("exceptionName")}
                for e in entries[:5]
            ]
        except Exception:
            exceptions = None
        analysis = analyse(rows, min(duration, elapsed_run))
        in_low, in_high = marks["input"]
        late_low, late_high = marks["late"]
        share = load.warm["bad"] / load.warm["entries"] if load.warm["entries"] else None
        checks = {
            "ran_to_the_end": abort_reason is None,
            "last_window_reached": reached,
            "sum_of_window_counts": fold.total == WINDOWS_PER_EVENT * state["sent"],
            "input_records": in_high - in_low == state["sent"] + state["redelivered"] + 1,
            "late_topic_empty": late_low == late_high,
            "no_delivery_errors": not DELIVERY_ERRORS,
            "no_restarts": analysis["max_restarts"] in (0, None),
            "always_running": analysis["samples_not_running"] == 0,
            "no_reader_errors": state["reader_errors"] == 0,
            "no_exceptions": not exceptions,
            "materializer_alive": mat_alive,
            "serving_not_ok_or_stale_below_0.1_percent": share is not None and share <= 0.001,
            "service_returns_the_last_window_of_every_user": not mismatches,
        }
        ok = all(checks.values())
        report.update(
            {
                "abort_reason": abort_reason,
                "sent_unique": state["sent"],
                "redelivered": state["redelivered"],
                "sum_expected": WINDOWS_PER_EVENT * state["sent"],
                "sum_observed": fold.total,
                "feature_records": fold.records,
                "late_events": late_high - late_low,
                "serving_requests": load.requests,
                "serving_after_warmup": dict(load.warm),
                "serving_per_hour": load.per_hour(),
                "final_mismatches": mismatches[:10],
                "final_mismatch_count": len(mismatches),
                "sample_errors": state["errors"],
                "reader_errors": state["reader_errors"],
                "delivery_errors": DELIVERY_ERRORS[:5],
                "exceptions": exceptions,
                "checkpoint_subtask_example": state.get("subtask_example"),
                "checks": checks,
                "analysis": analysis,
            }
        )
    except Exception as error:
        report["error"] = repr(error)
    finally:
        stop.set()
        for proc in (mat, logs):
            if proc is not None and proc.poll() is None:
                proc.terminate()
        for handle in files.values():
            handle.close()
        if job_id:
            compose("exec", "-T", "jobmanager", "/opt/flink/bin/flink", "cancel", job_id,
                    check=False)  # fmt: skip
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
    (OUTPUT / f"fullstack-{stamp}.json").write_text(json.dumps(report, indent=2, default=str))
    print(json.dumps(report, indent=2, default=str))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
