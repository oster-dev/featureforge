"""Drill: roll a feature spec from version 1 to version 2 while the service is read under load.

    python scripts/drill_spec_upgrade.py --dry-run
    python scripts/drill_spec_upgrade.py
    python scripts/drill_spec_upgrade.py --lookup-rate 20 --event-rate 5 --keep
    python scripts/drill_spec_upgrade.py --rollback --retired-for 30

The script writes two specs of one drill feature (version 1 and 2, window 1m, online TTL 2m),
copies them into the Flink containers, runs version 1 end to end (generic job, materializer, own
service process on port 18081) and then:

  1. starts version 2 beside it (own job, own materializer, own topic, own Redis keys);
  2. restarts the service with both specs, because specs are read once at start;
  3. stops version 1 and waits until its keys expire through the online TTL.

It reads without a version under constant load, probes version 1 and 2 explicitly once per second,
and checks the order of events. The report goes to output/drills/. The TTL is shortened on purpose:
with the 1h window of the real spec the online TTL cannot be below one hour.

With --rollback, step 3 is replaced: the script removes version 2 from the specs directory,
restarts the service (the rollback), optionally after version 1 was stopped for --retired-for
seconds, and then stops version 2.
"""

from __future__ import annotations

import argparse
import csv
import json
import re
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "output" / "drills"
BOOTSTRAP = "127.0.0.1:9092"
REDIS = "redis://127.0.0.1:6379/0"
SERVICE_PORT = 18081
SERVICE = f"http://127.0.0.1:{SERVICE_PORT}"
NAME = "drill_upgrade_play_count"
CONTAINER_DIR = "/tmp/drill-specs"
OK_STATUS = "ok"
TTL_SECONDS = 120
EXPIRY_ALLOWANCE = 45
TOPIC_CONFIG = {"retention.ms": "-1", "message.timestamp.type": "LogAppendTime"}
SPEC = """name: {name}
version: {version}
owner: personalization-team
description: Spec upgrade drill, version {version}
entity: user_id
source: interaction-events.validated.v1
aggregations:
  - {{name: play_count, op: count, filter: "event_type == 'play'"}}
window: {{size: 1m, slide: 10s, boundary: right_closed}}
lateness: {{watermark_delay: 5s, allowed: {allowed}}}
dedupe: {{key: event_id, ttl: 5m}}
online: {{store: redis, ttl: 2m, update_policy: append_only}}
offline: {{store: iceberg, table: features.{name}}}
freshness_slo: 5m
"""
LATENESS = {1: "10s", 2: "20s"}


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


def wait_for(condition, what: str, timeout: float) -> float:
    started = time.monotonic()
    while time.monotonic() - started < timeout:
        if condition():
            return time.monotonic() - started
        time.sleep(0.5)
    raise RuntimeError(f"Timed out waiting for {what}")


def lookup(features: list[dict], user: str) -> dict[str, Any]:
    body = json.dumps({"features": features, "entities": [{"user_id": user}]}).encode()
    request = urllib.request.Request(
        f"{SERVICE}/v1/features/lookup", data=body, headers={"Content-Type": "application/json"}
    )
    try:
        with urllib.request.urlopen(request, timeout=1.0) as reply:
            return {"code": reply.status, "entries": json.load(reply)["entries"]}
    except urllib.error.HTTPError as error:
        return {"code": error.code, "entries": []}
    except Exception:
        return {"code": 0, "entries": []}


def tag(result: dict[str, Any]) -> str:
    if result["code"] != 200:
        return f"http_{result['code']}"
    return result["entries"][0]["status"] if result["entries"] else "empty"


def write_specs(directory: Path) -> dict[int, Path]:
    paths = {}
    for version, allowed in LATENESS.items():
        path = directory / f"{NAME}_v{version}.yaml"
        path.write_text(SPEC.format(name=NAME, version=version, allowed=allowed))
        paths[version] = path
    return paths


def topic_for(run: str, version: int, kind: str) -> str:
    if kind == "input":
        return f"drill-upgrade-input-{run}"
    return f"drill-upgrade-{kind}-v{version}-{run}"


def create_topics(names: list[str]) -> None:
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    created = admin.create_topics(
        [NewTopic(n, num_partitions=1, replication_factor=1, config=TOPIC_CONFIG) for n in names]
    )
    for future in created.values():
        future.result(timeout=30)


def delete_topics(names: list[str]) -> None:
    from confluent_kafka.admin import AdminClient

    for future in AdminClient({"bootstrap.servers": BOOTSTRAP}).delete_topics(names).values():
        try:
            future.result(timeout=30)
        except Exception:
            pass


def submit_job(run: str, version: int) -> str:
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
        f"{CONTAINER_DIR}/{NAME}_v{version}.yaml",
        "--input-topic",
        topic_for(run, 0, "input"),
        "--feature-topic",
        topic_for(run, version, "features"),
        "--late-topic",
        topic_for(run, version, "late"),
        "--group-id",
        f"drill-upgrade-job-v{version}-{run}",
        "--job-name",
        f"drill-upgrade-v{version}-{run}",
    )
    match = re.search(r"JobID\s+([0-9a-fA-F]{32})", f"{done.stdout}\n{done.stderr}")
    if match is None:
        raise RuntimeError(f"No job id in the output:\n{done.stdout}\n{done.stderr}")
    return match.group(1)


def start_materializer(spec: Path, run: str, version: int, logs: Path) -> subprocess.Popen:
    wait_for(
        lambda: topic_has_records(topic_for(run, version, "features")),
        f"first feature record of version {version}",
        180,
    )
    log_path = logs / f"materializer_v{version}.log"
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "featureforge.streaming.materialize_spec",
            "--spec",
            str(spec),
            "--bootstrap-servers",
            BOOTSTRAP,
            "--redis-url",
            REDIS,
            "--topic",
            topic_for(run, version, "features"),
            "--group-id",
            f"drill-upgrade-mat-v{version}-{run}",
        ],
        cwd=ROOT,
        stdout=log_path.open("w"),
        stderr=subprocess.STDOUT,
    )
    time.sleep(5)
    if process.poll() is not None:
        raise RuntimeError(f"materializer v{version} died:\n{log_path.read_text()[-1500:]}")
    return process


def start_service(specs_dir: Path, logs: Path, label: str) -> subprocess.Popen:
    executable = Path(sys.executable).parent / "featureforge-serve"
    return subprocess.Popen(
        [
            str(executable),
            "--host",
            "127.0.0.1",
            "--port",
            str(SERVICE_PORT),
            "--redis-url",
            REDIS,
            "--specs-dir",
            str(specs_dir),
            "--quiet",
        ],
        cwd=ROOT,
        stdout=(logs / f"service_{label}.log").open("w"),
        stderr=subprocess.STDOUT,
    )


def service_ready() -> bool:
    try:
        with urllib.request.urlopen(f"{SERVICE}/readyz", timeout=1) as reply:
            return reply.status == 200
    except Exception:
        return False


def topic_has_records(topic: str) -> bool:
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": f"drill-probe-{uuid4().hex}",
            "enable.auto.commit": False,
        }
    )
    try:
        low, high = consumer.get_watermark_offsets(
            TopicPartition(topic, 0), timeout=5, cached=False
        )
        return high > low
    except Exception:
        return False
    finally:
        consumer.close()


def sender(users: list[str], topic: str, rate: float, stop: threading.Event) -> None:
    from confluent_kafka import Producer

    from featureforge.streaming.contracts.events import InteractionEventV1

    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    count, due = 0, time.monotonic()
    while not stop.is_set():
        moment = datetime.now(UTC)
        event = InteractionEventV1(
            event_id=uuid4(),
            event_time=moment,
            ingested_at=moment,
            user_id=users[count % len(users)],
            content_id=f"content_{uuid4().hex}",
            event_type="play",
            play_seconds=0,
            source="web",
            schema_version="v1",
        )
        producer.produce(topic, partition=0, value=event.model_dump_json().encode())
        producer.poll(0)
        count += 1
        due += 1 / rate
        stop.wait(max(0.0, due - time.monotonic()))
    producer.flush(10)


def load_loop(users, rate, t0, rows, stop) -> None:
    index, due = 0, time.monotonic()
    while not stop.is_set():
        result = lookup([{"name": NAME}], users[index % len(users)])
        index += 1
        entry = result["entries"][0] if result["entries"] else {}
        rows.append(
            {
                "t": time.monotonic() - t0,
                "code": result["code"],
                "version": entry.get("version"),
                "status": entry.get("status"),
            }
        )
        due += 1 / rate
        stop.wait(max(0.0, due - time.monotonic()))


def probe_loop(user, t0, rows, stop) -> None:
    while not stop.is_set():
        one = lookup([{"name": NAME, "version": 1}], user)
        two = lookup([{"name": NAME, "version": 2}], user)
        first = one["entries"][0] if one["entries"] else {}
        rows.append(
            {
                "t": time.monotonic() - t0,
                "v1": tag(one),
                "v2": tag(two),
                "v1_values": first.get("values"),
                "v1_defaulted": first.get("defaulted"),
            }
        )
        stop.wait(1.0)


def v2_keys(client) -> int:
    return sum(1 for _ in client.scan_iter(match=f"*:v2:{NAME}:*", count=500))


def save_report(prefix: str, probe_rows: list[dict], report: dict[str, Any]) -> None:
    OUTPUT.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    with (OUTPUT / f"{prefix}_{stamp}.csv").open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["t", "v1", "v2", "v1_values", "v1_defaulted"])
        writer.writeheader()
        writer.writerows(probe_rows)
    (OUTPUT / f"{prefix}_{stamp}.json").write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--event-rate", type=float, default=5.0)
    parser.add_argument("--lookup-rate", type=float, default=20.0)
    parser.add_argument("--users", type=int, default=4)
    parser.add_argument("--warmup", type=float, default=15.0)
    parser.add_argument("--settle", type=float, default=15.0)
    parser.add_argument("--parallel", type=float, default=10.0)
    parser.add_argument("--gap-limit", type=float, default=15.0)
    parser.add_argument("--rollback", action="store_true")
    parser.add_argument("--retired-for", type=float, default=0.0)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--keep", action="store_true")
    args = parser.parse_args()
    if args.retired_for and not args.rollback:
        parser.error("--retired-for needs --rollback")
    if not 0 <= args.retired_for < TTL_SECONDS:
        parser.error(f"--retired-for must be below the online TTL of {TTL_SECONDS}s")

    from featureforge.spec.loader import load_spec

    run = uuid4().hex[:8]
    work = Path(tempfile.mkdtemp(prefix="drill-upgrade-"))
    specs_dir = work / "service-specs"
    specs_dir.mkdir()
    spec_paths = write_specs(work)
    for version, path in spec_paths.items():
        spec = load_spec(path)
        print(f"v{version}: {spec.name} window={spec.window} online.ttl={spec.online.ttl}")
    if args.dry_run:
        names = [topic_for(run, v, k) for v in (1, 2) for k in ("features", "late")]
        print(f"run={run} topics={names}")
        print("dry run: nothing started")
        return 0

    import redis

    client = redis.Redis.from_url(REDIS)
    users = [f"upgrade_{run}_u{i}" for i in range(args.users)]
    topics = [topic_for(run, 0, "input")] + [
        topic_for(run, v, k) for v in (1, 2) for k in ("features", "late")
    ]
    for container in ("jobmanager", "taskmanager"):
        compose("exec", "-T", container, "mkdir", "-p", CONTAINER_DIR)
        for path in spec_paths.values():
            compose("cp", str(path), f"{container}:{CONTAINER_DIR}/{path.name}")
    create_topics(topics)

    t0 = time.monotonic()
    marks: dict[str, float] = {}
    load_rows: list[dict] = []
    probe_rows: list[dict] = []
    stop = threading.Event()
    jobs: dict[int, str] = {}
    processes: list[subprocess.Popen] = []
    service: subprocess.Popen | None = None
    ok = False
    try:
        threading.Thread(
            target=sender, args=(users, topics[0], args.event_rate, stop), daemon=True
        ).start()
        jobs[1] = submit_job(run, 1)
        processes.append(start_materializer(spec_paths[1], run, 1, work))
        (specs_dir / spec_paths[1].name).write_text(spec_paths[1].read_text())
        service = start_service(specs_dir, work, "v1")
        wait_for(service_ready, "service ready with version 1", 60)
        threading.Thread(
            target=load_loop, args=(users, args.lookup_rate, t0, load_rows, stop), daemon=True
        ).start()
        threading.Thread(
            target=probe_loop, args=(users[0], t0, probe_rows, stop), daemon=True
        ).start()
        wait_for(
            lambda: bool(probe_rows) and probe_rows[-1]["v1"] == OK_STATUS,
            "version 1 served",
            120,
        )
        marks["v1_serving"] = time.monotonic() - t0
        time.sleep(args.warmup)

        marks["v2_started"] = time.monotonic() - t0
        jobs[2] = submit_job(run, 2)
        processes.append(start_materializer(spec_paths[2], run, 2, work))
        wait_for(lambda: v2_keys(client) >= len(users), "version 2 keys in Redis", 120)
        marks["v2_caught_up"] = time.monotonic() - t0
        time.sleep(args.parallel)
        pre_switch_v2 = {r["v2"] for r in probe_rows if r["t"] > marks["v2_started"]}
        parallel_versions = {
            r["version"] for r in load_rows if r["code"] == 200 and r["t"] > marks["v2_caught_up"]
        }

        (specs_dir / spec_paths[2].name).write_text(spec_paths[2].read_text())
        marks["restart_begin"] = time.monotonic() - t0
        service.terminate()
        service.wait(timeout=30)
        service = start_service(specs_dir, work, "v1_v2")
        wait_for(service_ready, "service ready with both versions", 60)
        marks["service_ready"] = time.monotonic() - t0
        wait_for(
            lambda: any(r["version"] == 2 for r in load_rows if r["t"] > marks["restart_begin"]),
            "first unversioned answer from version 2",
            60,
        )
        marks["first_v2_answer"] = min(
            r["t"] for r in load_rows if r["t"] > marks["restart_begin"] and r["version"] == 2
        )
        time.sleep(args.settle)

        if args.rollback:
            if args.retired_for > 0:
                compose("exec", "-T", "jobmanager", "/opt/flink/bin/flink", "cancel", jobs[1])
                processes[0].terminate()
                marks["v1_retired"] = time.monotonic() - t0
                time.sleep(args.retired_for)
            (specs_dir / spec_paths[2].name).unlink()
            marks["rollback_begin"] = time.monotonic() - t0
            service.terminate()
            service.wait(timeout=30)
            service = start_service(specs_dir, work, "v1_after_rollback")
            wait_for(service_ready, "service ready after the rollback", 60)
            marks["service_ready_after_rollback"] = time.monotonic() - t0
            wait_for(
                lambda: any(
                    r["version"] == 1 for r in load_rows if r["t"] > marks["rollback_begin"]
                ),
                "first unversioned answer from version 1",
                60,
            )
            marks["first_v1_answer"] = min(
                r["t"] for r in load_rows if r["t"] > marks["rollback_begin"] and r["version"] == 1
            )
            time.sleep(args.settle)
            compose("exec", "-T", "jobmanager", "/opt/flink/bin/flink", "cancel", jobs[2])
            processes[1].terminate()
            marks["v2_retired"] = time.monotonic() - t0
            time.sleep(args.settle)

            begin, first = marks["rollback_begin"], marks["first_v1_answer"]
            before = [
                r
                for r in load_rows
                if r["code"] == 200 and marks["first_v2_answer"] < r["t"] < begin
            ]
            after = [r for r in load_rows if r["code"] == 200 and r["t"] > first]
            window = [
                r["t"] for r in load_rows if r["code"] == 200 and begin - 2 <= r["t"] <= first + 2
            ]
            gap = max(
                (b - a for a, b in zip(window, window[1:], strict=False)), default=float("inf")
            )
            failed = sum(1 for r in load_rows if r["code"] != 200 and begin <= r["t"] <= first)
            statuses = {r["status"] for r in after}
            late_probes = [r for r in probe_rows if r["t"] > first + 5]
            checks = {
                "unversioned served version 2 before the rollback": {r["version"] for r in before}
                == {2},
                "unversioned served only version 1 after the rollback": {
                    r["version"] for r in after
                }
                == {1},
                f"restart gap {gap:.1f}s within {args.gap_limit}s": gap <= args.gap_limit,
                "explicit version 2 refused after the rollback (422)": bool(late_probes)
                and all(r["v2"] == "http_422" for r in late_probes),
                "no backend_error after the rollback": "backend_error" not in statuses,
            }
            if args.retired_for == 0:
                checks["unversioned answers of version 1 were ok"] = statuses == {OK_STATUS}
                checks["explicit version 1 stayed ok"] = bool(late_probes) and all(
                    r["v1"] == OK_STATUS for r in late_probes
                )
            ok = all(checks.values())
            report = {
                "run": run,
                "scenario": "rollback",
                "retired_for_s": args.retired_for,
                "marks": {k: round(v, 1) for k, v in marks.items()},
                "restart_gap_s": round(gap, 2),
                "failed_requests_in_restart": failed,
                "statuses_after_rollback": sorted(str(s) for s in statuses),
                "explicit_v1_after_rollback": sorted({str(r["v1"]) for r in late_probes}),
                "load_requests": len(load_rows),
                "load_errors": sum(1 for r in load_rows if r["code"] != 200),
                "checks": checks,
                "passed": ok,
                "note": "TTL shortened to 2m, window 1m; the service is an own process, not the "
                "Compose container; the rollback removes the spec file of version 2 and "
                "restarts the process.",
            }
            save_report("spec_rollback", probe_rows, report)
            return 0 if ok else 1

        compose("exec", "-T", "jobmanager", "/opt/flink/bin/flink", "cancel", jobs[1])
        processes[0].terminate()
        marks["v1_retired"] = time.monotonic() - t0
        wait_for(
            lambda: probe_rows[-1]["t"] > marks["v1_retired"] and probe_rows[-1]["v1"] != OK_STATUS,
            "version 1 to expire",
            TTL_SECONDS + EXPIRY_ALLOWANCE + 30,
        )
        marks["v1_expired"] = probe_rows[-1]["t"]
        expired = probe_rows[-1]
        time.sleep(args.settle)

        before = [r for r in load_rows if r["code"] == 200 and r["t"] < marks["restart_begin"]]
        after = [r for r in load_rows if r["code"] == 200 and r["t"] > marks["first_v2_answer"]]
        window = [
            r["t"]
            for r in load_rows
            if r["code"] == 200
            and marks["restart_begin"] - 2 <= r["t"] <= marks["first_v2_answer"] + 2
        ]
        gap = max((b - a for a, b in zip(window, window[1:], strict=False)), default=float("inf"))
        expiry = marks["v1_expired"] - marks["v1_retired"]
        late_probes = [r for r in probe_rows if r["t"] > marks["first_v2_answer"] + 5]
        limit = TTL_SECONDS + EXPIRY_ALLOWANCE
        checks = {
            "unversioned served version 1 before the switch": {r["version"] for r in before} == {1},
            "explicit version 2 refused before the restart (422)": "http_422" in pre_switch_v2,
            "version 2 caught up before the switch": "v2_caught_up" in marks,
            "unversioned stayed on version 1 while version 2 data existed": parallel_versions
            == {1},
            "unversioned served only version 2 after the switch": {r["version"] for r in after}
            == {2},
            f"restart gap {gap:.1f}s within {args.gap_limit}s": gap <= args.gap_limit,
            "version 2 stayed ok after the switch": all(r["v2"] == OK_STATUS for r in late_probes),
            f"version 1 expired {expiry:.0f}s after the stop (limit {limit}s)": expiry <= limit,
            "expired version 1 gave no invented value": expired["v1_values"] is None
            or bool(expired["v1_defaulted"]),
        }
        ok = all(checks.values())
        OUTPUT.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
        with (OUTPUT / f"spec_upgrade_{stamp}.csv").open("w", newline="") as handle:
            writer = csv.DictWriter(
                handle, fieldnames=["t", "v1", "v2", "v1_values", "v1_defaulted"]
            )
            writer.writeheader()
            writer.writerows(probe_rows)
        report = {
            "run": run,
            "marks": {k: round(v, 1) for k, v in marks.items()},
            "restart_gap_s": round(gap, 2),
            "v1_expiry_after_stop_s": round(expiry, 1),
            "status_after_expiry": expired["v1"],
            "load_requests": len(load_rows),
            "load_errors": sum(1 for r in load_rows if r["code"] != 200),
            "checks": checks,
            "passed": ok,
            "note": "TTL shortened to 2m, window 1m; the service is an own process, "
            "not the Compose container.",
        }
        (OUTPUT / f"spec_upgrade_{stamp}.json").write_text(json.dumps(report, indent=2))
        print(json.dumps(report, indent=2))
    finally:
        stop.set()
        time.sleep(1.5)
        for process in [*processes, service]:
            if process is not None and process.poll() is None:
                process.terminate()
        for job in jobs.values():
            compose("exec", "-T", "jobmanager", "/opt/flink/bin/flink", "cancel", job, check=False)
        if ok and not args.keep:
            delete_topics(topics)
            for key in client.scan_iter(match=f"*:{NAME}:*"):
                client.delete(key)
            for container in ("jobmanager", "taskmanager"):
                compose("exec", "-T", container, "rm", "-rf", CONTAINER_DIR, check=False)
        else:
            print(f"kept topics and logs for inspection: {work}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
