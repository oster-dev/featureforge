"""Latency from the wall-clock event to published_at, per Flink parallelism.

    python scripts/benchmark_publish_latency.py --dry-run
    python scripts/benchmark_publish_latency.py --smoke
    python scripts/benchmark_publish_latency.py --record

Events carry the wall clock and go at a constant rate to an input topic with one partition per
task. The generic job runs unbounded, the materializer writes the history table. The latency of a
record is published_at - (observation_time + watermark_delay): the time after the watermark has
passed the end of the window. The watermark delay of the spec is a floor and not a property of the
platform, so the fixture spec uses a short one. The materializer reads one partition with one
consumer and can limit the result at every parallelism. Records published before the warm-up
ended are dropped, and the last records of the run stay in the unfinished commit batch.
"""

from __future__ import annotations

import argparse
import json
import re
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parent))
from benchmark_stream_parallelism import (  # noqa: E402
    create_topic,
    delete_topics,
    fresh_taskmanager,
)
from drill_taskmanager_loss import (  # noqa: E402
    BOOTSTRAP,
    compose,
    flink_api,
    make_event,
    wait_for,
)

ROOT = Path(__file__).resolve().parents[1]
HOST_SPEC = ROOT / "fixtures" / "specs" / "user_play_count_1h_wm10s.yaml"
JOB_SPEC = "/opt/flink/fixture-specs/user_play_count_1h_wm10s.yaml"
UNITS = {"ms": 0.001, "s": 1, "m": 60, "h": 3600}


def watermark_delay_s(path: Path) -> float:
    match = re.search(r"watermark_delay:\s*(\d+)(ms|s|m|h)", path.read_text(encoding="utf-8"))
    if match is None:
        raise RuntimeError(f"no watermark_delay in {path}")
    return int(match.group(1)) * UNITS[match.group(2)]


def submit(level: int, run: str, topics: dict[str, str]) -> str:
    done = compose(
        "exec", "-T", "jobmanager", "/opt/flink/bin/flink", "run", "--detached",
        "--parallelism", str(level),
        "--python", "/opt/flink/jobs/feature_from_spec.py", "--spec", JOB_SPEC,
        "--input-topic", topics["input"], "--feature-topic", topics["features"],
        "--late-topic", topics["late"], "--group-id", f"lat-{run}",
        "--job-name", f"lat-{run}", "--source-parallelism", str(level),
    )  # fmt: skip
    match = re.search(r"JobID\s+([0-9a-fA-F]{32})", f"{done.stdout}\n{done.stderr}")
    if match is None:
        raise RuntimeError(f"No job id in the output:\n{done.stdout}\n{done.stderr}")
    return match.group(1)


def topic_has_records(topic: str) -> bool:
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"probe-{uuid4().hex[:6]}"})
    try:
        low, high = consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=5)
        return high > low
    except Exception:
        return False
    finally:
        consumer.close()


def partition_counts(topic: str, partitions: int) -> list[int]:
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"probe-{uuid4().hex[:6]}"})
    try:
        counts = []
        for number in range(partitions):
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, number), timeout=10)
            counts.append(high - low)
        return counts
    finally:
        consumer.close()


def produce(
    topic: str, rate: int, seconds: float, users: list[str], out: dict, partitions: int = 1
) -> None:
    from confluent_kafka import Producer

    try:
        producer = Producer({"bootstrap.servers": BOOTSTRAP})
        start = time.monotonic()
        sent = 0
        failures: list[str] = []
        while time.monotonic() - start < seconds:
            time.sleep(max(0.0, start + sent / rate - time.monotonic()))
            index = sent % len(users)
            event = make_event(users[index], 0, at=datetime.now(UTC))
            producer.produce(
                topic,
                partition=index % partitions,
                value=event.model_dump_json().encode("utf-8"),
                on_delivery=lambda error, _message: failures.append(str(error)) if error else None,
            )
            producer.poll(0)
            sent += 1
        producer.flush(30)
        out["sent"] = sent
        if failures:
            out["error"] = f"delivery failed: {failures[0]}"
    except Exception as error:
        out["error"] = repr(error)


def start_materializer(run: str, topic: str, root: Path, log: Path) -> subprocess.Popen:
    process = subprocess.Popen(
        [
            sys.executable, "-m", "featureforge.streaming.materialize_spec",
            "--spec", str(HOST_SPEC), "--bootstrap-servers", BOOTSTRAP, "--topic", topic,
            "--group-id", f"lat-mat-{run}", "--history-root", str(root),
            "--commit-every", "50",
        ],
        cwd=ROOT, stdout=log.open("w"), stderr=subprocess.STDOUT,
    )  # fmt: skip
    time.sleep(5)
    if process.poll() is not None:
        raise RuntimeError(f"materializer died:\n{log.read_text()[-1500:]}")
    return process


def read_latencies(root: Path, floor_s: float, since: datetime) -> list[float]:
    from featureforge.streaming.history import open_catalog

    catalog = open_catalog(root, None)
    identifier = next(
        ident for space in catalog.list_namespaces() for ident in catalog.list_tables(space)
    )
    table = (
        catalog.load_table(identifier)
        .scan(selected_fields=("observation_time", "published_at"))
        .to_arrow()
    )
    pairs = zip(
        table["observation_time"].to_pylist(), table["published_at"].to_pylist(), strict=True
    )
    floor = timedelta(seconds=floor_s)
    values = sorted((p - (o + floor)).total_seconds() for o, p in pairs if p >= since)
    if not values:
        raise RuntimeError("no history rows after the warm-up")
    return values


def percentile(values: list[float], share: float) -> float:
    return values[min(len(values) - 1, int(share * (len(values) - 1)))]


def flink_side(topic: str, floor_s: float, since: datetime) -> dict:
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"probe-{uuid4().hex[:6]}"})
    floor = timedelta(seconds=floor_s)
    values: list[float] = []
    stamps: list[datetime] = []
    try:
        consumer.assign([TopicPartition(topic, 0, 0)])
        _, high = consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)
        position = 0
        deadline = time.monotonic() + 120
        while position < high and time.monotonic() < deadline:
            message = consumer.poll(2.0)
            if message is None or message.error():
                continue
            position = message.offset() + 1
            appended = datetime.fromtimestamp(message.timestamp()[1] / 1000, UTC)
            observed = datetime.fromisoformat(json.loads(message.value())["observation_time"])
            values.append((appended - (observed + floor)).total_seconds())
            stamps.append(appended)
    finally:
        consumer.close()
    values.sort()
    if not values:
        return {"records": 0}
    return {
        "records": len(values),
        "min_s": round(values[0], 2),
        "p50_s": round(statistics.median(values), 2),
        "p95_s": round(percentile(values, 0.95), 2),
        "max_s": round(values[-1], 2),
        "first_at": min(stamps).isoformat(),
        "last_at": max(stamps).isoformat(),
    }


def run_once(level: int, args: argparse.Namespace, floor_s: float) -> dict:
    run = uuid4().hex[:8]
    prefix = f"featureforge-stream.lat.{level}.{run}"
    topics = {name: f"{prefix}.{name}" for name in ("input", "features", "late")}
    result: dict = {"parallelism": level}
    users = [f"lat_user_{i}" for i in range(args.users)]
    job_id = None
    process = None
    load: dict = {}
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        try:
            fresh_taskmanager(level)
            create_topic(topics["input"], level)
            create_topic(topics["features"], 1)
            create_topic(topics["late"], 1)
            job_id = submit(level, run, topics)
            wait_for(lambda: flink_api(f"jobs/{job_id}")["state"] == "RUNNING", "the job", 240)
            result["load_started"] = datetime.now(UTC).isoformat()
            thread = threading.Thread(
                target=produce,
                args=(topics["input"], args.rate, args.minutes * 60, users, load, level),
                daemon=True,
            )
            thread.start()
            wait_for(lambda: topic_has_records(topics["features"]), "a feature record", 400)
            process = start_materializer(run, topics["features"], root, root / "mat.log")
            result["materializer_started"] = datetime.now(UTC).isoformat()
            since = datetime.now(UTC) + timedelta(seconds=args.warmup)
            thread.join()
            if "error" in load:
                raise RuntimeError(load["error"])
            time.sleep(args.settle)
            result["input_per_partition"] = partition_counts(topics["input"], level)
            process.terminate()
            process.wait(30)
            result["flink_side"] = flink_side(topics["features"], floor_s, since)
            values = read_latencies(root, floor_s, since)
            result.update(
                sent=load["sent"], records=len(values), min_s=round(values[0], 2),
                p50_s=round(statistics.median(values), 2),
                p95_s=round(percentile(values, 0.95), 2),
                p99_s=round(percentile(values, 0.99), 2), max_s=round(values[-1], 2),
            )  # fmt: skip
        except Exception as error:
            result["error"] = repr(error)
        finally:
            if process is not None and process.poll() is None:
                process.kill()
            if job_id is not None:
                compose("exec", "-T", "jobmanager", "/opt/flink/bin/flink", "cancel", job_id)
            delete_topics(list(topics.values()))
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--levels", default="1,2,4")
    parser.add_argument("--rate", type=int, default=50, help="events per second")
    parser.add_argument("--minutes", type=float, default=8)
    parser.add_argument("--warmup", type=float, default=120, help="seconds after the materializer")
    parser.add_argument("--settle", type=float, default=60, help="seconds after the load")
    parser.add_argument("--repeats", type=int, default=2)
    parser.add_argument("--users", type=int, default=1000)
    parser.add_argument("--smoke", action="store_true", help="level 1, 4 minutes, one repeat")
    parser.add_argument("--record", action="store_true", help="write docs/benchmarks/ (clean tree)")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    if args.smoke:
        args.levels, args.minutes, args.repeats, args.warmup = "1", 4, 1, 90
    levels = [int(item) for item in args.levels.split(",")]
    floor_s = watermark_delay_s(HOST_SPEC)
    runs = len(levels) * args.repeats
    minutes = runs * (args.minutes + (args.settle + 240) / 60)
    print(
        f"plan: levels {levels} x {args.repeats}, {args.rate}/s for {args.minutes} min, "
        f"watermark_delay {floor_s:g}s, about {minutes:.0f} minutes in total"
    )
    if args.dry_run:
        return 0
    sha = subprocess.run(
        ["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True, cwd=ROOT
    ).stdout.strip()
    if args.record:
        dirty = subprocess.run(
            ["git", "status", "--porcelain"], capture_output=True, text=True, cwd=ROOT
        ).stdout
        if dirty.strip():
            print("--record needs a clean tree", file=sys.stderr)
            return 2
    results = [run_once(level, args, floor_s) for level in levels for _ in range(args.repeats)]
    for row in results:
        print(json.dumps(row))
    if args.record:
        path = ROOT / "docs" / "benchmarks" / f"publish-latency-rate{args.rate}-{sha}.json"
        report = {"commit": sha, "args": vars(args), "watermark_delay_s": floor_s}
        path.write_text(json.dumps({**report, "runs": results}, indent=2) + "\n", encoding="utf-8")
        print(f"wrote {path.relative_to(ROOT)}")
    return 0 if all("error" not in row for row in results) else 1


if __name__ == "__main__":
    sys.exit(main())
