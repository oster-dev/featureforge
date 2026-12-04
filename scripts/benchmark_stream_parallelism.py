"""Throughput of the generic Flink job per parallelism, on one machine.

The events are written to the input topic first (keyed by user, spread over the partitions),
then a bounded job reads them. The time comes from the Flink REST API, from RUNNING to the end
of the job. Every run is checked: each play event lies in exactly 60 windows (1 h window,
1 min slide), so the sum of play_count over the last value of every window must be 60 times
the number of events, and the late topic must stay empty.

Run it on a quiet machine with four task slots:
  COMPOSE_FILE=docker-compose.yml:docker/compose.scale.yml \
    docker compose up -d --force-recreate --no-deps taskmanager
  python scripts/benchmark_stream_parallelism.py --smoke
  python scripts/benchmark_stream_parallelism.py --record
"""

import argparse
import json
import platform
import random
import re
import statistics
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.request import urlopen
from uuid import UUID

ROOT = Path(__file__).resolve().parents[1]
FLINK = "http://127.0.0.1:8081"
BOOTSTRAP = "127.0.0.1:9092"
SPEC = "/opt/flink/specs/user_play_count_1h.yaml"
START = datetime(2026, 1, 1, 10, 0, tzinfo=UTC)
WINDOWS_PER_EVENT = 60
COMPOSE_FILES = ["-f", "docker-compose.yml", "-f", "docker/compose.scale.yml"]
FLINK_OPTIONS: list[str] = []
OPTION = re.compile(r"([a-z][a-z0-9.\-]*)=([A-Za-z0-9._:/\-]+)")


def run(*arguments: str, timeout: int = 180) -> str:
    result = subprocess.run(
        arguments, capture_output=True, text=True, timeout=timeout, cwd=ROOT, check=False
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"{' '.join(arguments)} exited {result.returncode}\n{result.stdout}{result.stderr}"
        )
    return result.stdout + result.stderr


def compose(*arguments: str) -> str:
    return run("docker", "compose", *COMPOSE_FILES, *arguments)


def parse_flink_options(items: list[str]) -> list[str]:
    """Check key=value options for flink run -D and return them sorted by key."""
    options: dict[str, str] = {}
    for item in items:
        match = OPTION.fullmatch(item)
        if match is None:
            raise ValueError(f"The Flink option must look like key=value: {item!r}")
        key, value = match.groups()
        if key in options:
            raise ValueError(f"The Flink option {key} is given twice")
        options[key] = value
    return [f"{key}={options[key]}" for key in sorted(options)]


def report_suffix(options: list[str]) -> str:
    """The part of the report name that tells runs with other Flink options apart."""
    return "".join(re.sub(r"[^A-Za-z0-9]+", "-", f"-{option}") for option in options)


def flink_api(path: str) -> dict:
    with urlopen(f"{FLINK}/{path}", timeout=10) as response:
        return json.load(response)


def git_state() -> dict:
    commit = run("git", "rev-parse", "HEAD").strip()
    dirty = bool(run("git", "status", "--porcelain", "--", ":(exclude)docs/benchmarks").strip())
    return {"commit": commit, "dirty": dirty}


def environment() -> dict:
    docker = run("docker", "info", "--format", "{{.NCPU}} {{.MemTotal}}").split()
    return {
        "platform": platform.platform(),
        "cpu": run("sysctl", "-n", "machdep.cpu.brand_string").strip(),
        "logical_cpus": int(run("sysctl", "-n", "hw.ncpu")),
        "memory_bytes": int(run("sysctl", "-n", "hw.memsize")),
        "docker_cpus": int(docker[0]),
        "docker_memory_bytes": int(docker[1]),
        "python": platform.python_version(),
        "flink": flink_api("overview")["flink-version"],
        "git": git_state(),
    }


def total_slots() -> int:
    return sum(m["slotsNumber"] for m in flink_api("taskmanagers")["taskmanagers"])


def fresh_taskmanager(need: int, timeout: float = 240.0) -> None:
    previous = {m["id"] for m in flink_api("taskmanagers")["taskmanagers"]}
    compose("up", "-d", "--force-recreate", "--no-deps", "taskmanager")
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            managers = flink_api("taskmanagers")["taskmanagers"]
        except OSError:
            time.sleep(2)
            continue
        ids = {m["id"] for m in managers}
        if ids and not ids & previous and sum(m["freeSlots"] for m in managers) >= need:
            return
        time.sleep(2)
    raise RuntimeError("No fresh TaskManager with enough free slots registered")


def create_topic(topic: str, partitions: int) -> None:
    compose(
        "exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server", "kafka:29092", "--create", "--topic", topic,
        "--partitions", str(partitions), "--replication-factor", "1",
        "--config", "message.timestamp.type=LogAppendTime",
    )  # fmt: skip


def delete_topics(topics: list[str]) -> None:
    for topic in topics:
        subprocess.run(
            ["docker", "compose", *COMPOSE_FILES, "exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh",
             "--bootstrap-server", "kafka:29092", "--delete", "--topic", topic],
            capture_output=True, text=True, timeout=60, cwd=ROOT, check=False,
        )  # fmt: skip


def make_payloads(events: int, users: int, span_minutes: int, seed: int = 42):
    rng = random.Random(seed)
    span = span_minutes * 60
    payloads = []
    for index in range(events):
        stamp = (START + timedelta(seconds=index * span // events)).strftime("%Y-%m-%dT%H:%M:%SZ")
        user = f"user_{rng.randrange(users):06d}"
        payload = {
            "event_id": str(UUID(int=rng.getrandbits(128), version=4)),
            "event_time": stamp,
            "ingested_at": stamp,
            "user_id": user,
            "content_id": f"content_{rng.randrange(100000):06d}",
            "event_type": "play",
            "play_seconds": 30,
            "source": "web",
            "schema_version": "v1",
        }
        payloads.append((user, json.dumps(payload)))
    return payloads


def check_contract(payloads) -> None:
    from featureforge.streaming.contracts.events import InteractionEventV1

    for _, payload in payloads[:3] + payloads[-3:]:
        InteractionEventV1.model_validate_json(payload)


def produce(topic: str, payloads) -> None:
    from confluent_kafka import Producer

    errors: list[str] = []

    def delivered(error, message) -> None:
        if error is not None:
            errors.append(str(error))

    producer = Producer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "broker.address.family": "v4",
            "linger.ms": 20,
            "queue.buffering.max.messages": 500000,
        }
    )
    for user, payload in payloads:
        while True:
            try:
                producer.produce(topic, key=user, value=payload, on_delivery=delivered)
                break
            except BufferError:
                producer.poll(0.5)
        producer.poll(0)
    assert producer.flush(180) == 0, "Producer delivery timed out"
    assert not errors, errors[:3]


def submit(parallelism: int, prefix: str, topics: dict[str, str]) -> str:
    output = compose(
        "exec", "-T", "jobmanager", "/opt/flink/bin/flink", "run", "--detached",
        *[f"-D{option}" for option in FLINK_OPTIONS],
        "--parallelism", str(parallelism),
        "--python", "/opt/flink/jobs/feature_from_spec.py", "--spec", SPEC,
        "--input-topic", topics["input"], "--feature-topic", topics["features"],
        "--late-topic", topics["late"], "--group-id", prefix, "--job-name", prefix,
        "--source-parallelism", str(parallelism), "--bounded", "--no-restart",
    )  # fmt: skip
    match = re.search(r"JobID\s+([0-9a-fA-F]{32})", output)
    if match is None:
        raise RuntimeError(output)
    return match.group(1)


def wait_for_end(job_id: str, timeout: float) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        job = flink_api(f"jobs/{job_id}")
        if job["state"] in {"FINISHED", "FAILED", "CANCELED"}:
            return job
        time.sleep(2)
    raise RuntimeError(f"Job {job_id} did not end within {timeout:.0f} s")


def read_output(features_topic: str, late_topic: str) -> dict:
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "broker.address.family": "v4",
            "group.id": f"{features_topic}-check",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    try:
        partition = TopicPartition(features_topic, 0)
        _, high = consumer.get_watermark_offsets(partition, timeout=10, cached=False)
        consumer.assign([TopicPartition(features_topic, 0, 0)])
        last: dict[tuple[str, str], int] = {}
        records = 0
        position = 0
        while position < high:
            message = consumer.poll(5.0)
            if message is None or message.error():
                continue
            record = json.loads(message.value())
            last[(record["user_id"], record["observation_time"])] = record["play_count"]
            records += 1
            position = message.offset() + 1
        late_low, late_high = consumer.get_watermark_offsets(
            TopicPartition(late_topic, 0), timeout=10, cached=False
        )
    finally:
        consumer.close()
    return {
        "records": records,
        "windows": len(last),
        "duplicate_records": records - len(last),
        "play_count_sum": sum(last.values()),
        "late_records": late_high - late_low,
    }


def run_once(parallelism: int, payloads, run_id: str, timeout: float) -> dict:
    prefix = f"par-{parallelism}-{run_id}"
    topics = {name: f"{prefix}-{name}" for name in ("input", "features", "late")}
    result: dict = {"parallelism": parallelism, "events": len(payloads)}
    try:
        fresh_taskmanager(parallelism)
        create_topic(topics["input"], parallelism)
        create_topic(topics["features"], 1)
        create_topic(topics["late"], 1)
        produce(topics["input"], payloads)
        job = flink_api(f"jobs/{submit(parallelism, prefix, topics)}")
        job = wait_for_end(job["jid"], timeout)
        result["state"] = job["state"]
        if job["state"] == "FINISHED":
            running = job["timestamps"]["RUNNING"]
            result["running_s"] = round((job["end-time"] - running) / 1000, 2)
            result["events_per_s"] = round(len(payloads) / result["running_s"], 1)
            result["window_updates_per_s"] = round(
                WINDOWS_PER_EVENT * len(payloads) / result["running_s"], 1
            )
            output = read_output(topics["features"], topics["late"])
            expected = WINDOWS_PER_EVENT * len(payloads)
            result.update(output)
            result["expected_play_count_sum"] = expected
            result["correct"] = output["play_count_sum"] == expected and output["late_records"] == 0
        else:
            result["correct"] = False
    finally:
        delete_topics(list(topics.values()))
    return result


def summarize(results: list[dict]) -> dict:
    summary = {}
    for level in sorted({r["parallelism"] for r in results}):
        rates = [r["events_per_s"] for r in results if r["parallelism"] == level and r["correct"]]
        if rates:
            summary[str(level)] = {
                "runs": len(rates),
                "min": min(rates),
                "median": statistics.median(rates),
                "max": max(rates),
            }
    return summary


UNITS = {"s": 1, "m": 60, "h": 3600}


def _seconds(text: str) -> int:
    match = re.fullmatch(r"(\d+)([smh])", text)
    if match is None:
        raise ValueError(f"Unsupported duration {text!r}")
    return int(match.group(1)) * UNITS[match.group(2)]


def configure(spec_file: str) -> str:
    """Select the spec and derive the windows per event from its size and slide."""
    global SPEC, WINDOWS_PER_EVENT
    text = (ROOT / spec_file).read_text()
    window = re.search(r"window:\s*\{\s*size:\s*(\w+)\s*,\s*slide:\s*(\w+)", text)
    name = re.search(r"^name:\s*(\S+)", text, re.MULTILINE)
    if window is None or name is None:
        raise ValueError(f"No name or window found in {spec_file}")
    size, slide = _seconds(window.group(1)), _seconds(window.group(2))
    if size % slide:
        raise ValueError("The window size must be a multiple of the slide")
    for host, container in (
        ("fixtures/specs/", "/opt/flink/fixture-specs/"),
        ("feature_repo/specs/", "/opt/flink/specs/"),
    ):
        if spec_file.startswith(host):
            SPEC = container + spec_file.removeprefix(host)
            break
    else:
        raise ValueError("The spec must be under fixtures/specs or feature_repo/specs")
    WINDOWS_PER_EVENT = size // slide
    return name.group(1)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--events", type=int, default=6_000)
    parser.add_argument("--users", type=int, default=1000)
    parser.add_argument("--span-minutes", type=int, default=30)
    parser.add_argument("--levels", default="1,2,4")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--timeout", type=float, default=1800.0)
    parser.add_argument("--smoke", action="store_true", help="20,000 events, one repeat")
    parser.add_argument("--record", action="store_true", help="write docs/benchmarks/ (clean tree)")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument(
        "--spec-file",
        default="feature_repo/specs/user_play_count_1h.yaml",
        help="spec under feature_repo/specs or fixtures/specs",
    )
    parser.add_argument(
        "--flink-option",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="Flink option passed to flink run as -DKEY=VALUE, for example "
        "python.state.cache-size=100000. Repeat for more options.",
    )
    arguments = parser.parse_args()
    try:
        FLINK_OPTIONS[:] = parse_flink_options(arguments.flink_option)
    except ValueError as error:
        parser.error(str(error))
    arguments.flink_option = list(FLINK_OPTIONS)
    spec_name = configure(arguments.spec_file)

    if arguments.smoke:
        arguments.events, arguments.repeats = 20_000, 1
    levels = [int(level) for level in arguments.levels.split(",")]
    order = [level for _ in range(arguments.repeats) for level in levels]
    print(f"plan: {arguments.events} events, {arguments.users} users, runs in order {order}")
    if arguments.dry_run:
        return 0
    if arguments.record and git_state()["dirty"]:
        print("--record needs a clean working tree", file=sys.stderr)
        return 2
    if total_slots() < max(levels):
        print(
            f"The TaskManager has {total_slots()} slots, {max(levels)} are needed.\n"
            "COMPOSE_FILE=docker-compose.yml:docker/compose.scale.yml "
            "docker compose up -d --force-recreate --no-deps taskmanager",
            file=sys.stderr,
        )
        return 2

    payloads = make_payloads(arguments.events, arguments.users, arguments.span_minutes)
    check_contract(payloads)
    results = []
    for index, level in enumerate(order, 1):
        result = run_once(level, payloads, f"{int(time.time())}-{index}", arguments.timeout)
        result["run"] = index
        results.append(result)
        print(json.dumps(result))

    summary = summarize(results)
    print(json.dumps(summary, indent=2))
    wrong = [r["run"] for r in results if not r["correct"]]
    if wrong:
        print(f"runs that failed the check: {wrong}", file=sys.stderr)

    if arguments.record:
        env = environment()
        report = {
            "generated_at": datetime.now(UTC).isoformat(),
            "setup": {
                "events": arguments.events,
                "users": arguments.users,
                "span_minutes": arguments.span_minutes,
                "spec": spec_name,
                "windows_per_event": WINDOWS_PER_EVENT,
                "levels": levels,
                "repeats": arguments.repeats,
                "order": order,
                "method": "preloaded topic, bounded job, time from RUNNING to the end",
                "task_slots": total_slots(),
                "flink_options": arguments.flink_option,
            },
            "environment": env,
            "summary": summary,
            "results": results,
        }
        suffix = report_suffix(arguments.flink_option)
        path = (
            ROOT / "docs" / "benchmarks" / f"stream-parallelism-{spec_name}-{arguments.events}"
            f"-{env['git']['commit'][:7]}{suffix}.json"
        )
        path.write_text(json.dumps(report, indent=2) + "\n")
        print(f"report: {path}")
    return 1 if wrong else 0


if __name__ == "__main__":
    sys.exit(main())
