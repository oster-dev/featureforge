"""CPU of the containers and busy, back pressure and idle time of the Flink operators.

It samples every few seconds while a bounded job reads a filled topic, the same load as
benchmark_stream_parallelism.py. The sampling costs CPU itself, so the throughput of a profiled
run is not a benchmark result. Run it with a four-slot TaskManager (the script starts it with
docker/compose.scale.yml) on a quiet machine:
  python scripts/profile_stream_job.py --levels 1 --events 500
  python scripts/profile_stream_job.py --record
"""

import argparse
import importlib.util
import json
import statistics
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

_SPEC = importlib.util.spec_from_file_location(
    "bench", Path(__file__).with_name("benchmark_stream_parallelism.py")
)
bench = importlib.util.module_from_spec(_SPEC)
sys.modules["bench"] = bench
_SPEC.loader.exec_module(bench)

METRICS = "busyTimeMsPerSecond,backPressuredTimeMsPerSecond,idleTimeMsPerSecond"
SHORT = {
    "busyTimeMsPerSecond": "busy",
    "backPressuredTimeMsPerSecond": "backpressured",
    "idleTimeMsPerSecond": "idle",
}


def container_stats() -> dict:
    output = bench.run(
        "docker", "stats", "--no-stream", "--format", "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}"
    )
    rows = {}
    for line in output.strip().splitlines():
        name, cpu, memory = line.split("|", 2)
        try:
            rows[name] = {
                "cpu_percent": float(cpu.rstrip("%")),
                "memory": memory.split("/")[0].strip(),
            }
        except ValueError:
            continue
    return rows


def vertex_stats(job_id: str, vertices: list[dict]) -> dict:
    rows = {}
    for vertex in vertices:
        url = f"jobs/{job_id}/vertices/{vertex['id']}/subtasks/metrics?get={METRICS}"
        try:
            data = bench.flink_api(url)
        except OSError:
            continue
        values = {}
        for item in data:
            try:
                number = float(item["avg"])
            except (KeyError, TypeError, ValueError):
                continue
            if item["id"] in SHORT and number == number:
                values[SHORT[item["id"]]] = number
        if values:
            rows[vertex["name"][:70]] = values
    return rows


def profile(level: int, payloads, interval: float, timeout: float) -> dict:
    prefix = f"prof-{level}-{int(time.time())}"
    topics = {name: f"{prefix}-{name}" for name in ("input", "features", "late")}
    samples = []
    try:
        bench.fresh_taskmanager(level)
        bench.create_topic(topics["input"], level)
        bench.create_topic(topics["features"], 1)
        bench.create_topic(topics["late"], 1)
        bench.produce(topics["input"], payloads)
        job_id = bench.submit(level, prefix, topics)
        job = bench.flink_api(f"jobs/{job_id}")
        started = time.monotonic()
        while job["state"] not in {"FINISHED", "FAILED", "CANCELED"}:
            if time.monotonic() - started > timeout:
                raise RuntimeError(f"Job {job_id} did not end within {timeout:.0f} s")
            if job["state"] == "RUNNING":
                samples.append(
                    {
                        "t": round(time.monotonic() - started, 1),
                        "containers": container_stats(),
                        "vertices": vertex_stats(job_id, job["vertices"]),
                    }
                )
            time.sleep(interval)
            job = bench.flink_api(f"jobs/{job_id}")
        return {"parallelism": level, "state": job["state"], "samples": samples}
    finally:
        bench.delete_topics(list(topics.values()))


def summarize(samples: list[dict]) -> dict:
    cpu: dict[str, list[float]] = {}
    vertices: dict[str, dict[str, list[float]]] = {}
    for sample in samples:
        for name, row in sample["containers"].items():
            cpu.setdefault(name, []).append(row["cpu_percent"])
        for name, row in sample["vertices"].items():
            for metric, value in row.items():
                vertices.setdefault(name, {}).setdefault(metric, []).append(value)
    return {
        "samples": len(samples),
        "container_cpu_percent": {
            name: {"mean": round(statistics.mean(v), 1), "max": round(max(v), 1)}
            for name, v in cpu.items()
        },
        "operators_ms_per_second": {
            name: {m: round(statistics.mean(v), 1) for m, v in row.items()}
            for name, row in vertices.items()
        },
    }


def show(level: int, summary: dict) -> None:
    print(f"\nparallelism {level}, {summary['samples']} samples")
    ranked = sorted(summary["container_cpu_percent"].items(), key=lambda i: -i[1]["mean"])
    for name, row in ranked[:6]:
        print(f"  {name:45} cpu mean {row['mean']:7.1f}%  max {row['max']:7.1f}%")
    for name, row in summary["operators_ms_per_second"].items():
        print(f"  {name:70} {row}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--levels", default="1,4")
    parser.add_argument("--events", type=int, default=3000)
    parser.add_argument("--users", type=int, default=1000)
    parser.add_argument("--span-minutes", type=int, default=30)
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument("--timeout", type=float, default=1800.0)
    parser.add_argument("--record", action="store_true", help="write docs/benchmarks/ (clean tree)")
    arguments = parser.parse_args()

    if arguments.record and bench.git_state()["dirty"]:
        print("--record needs a clean working tree", file=sys.stderr)
        return 2
    payloads = bench.make_payloads(arguments.events, arguments.users, arguments.span_minutes)
    bench.check_contract(payloads)
    runs = []
    for level in [int(x) for x in arguments.levels.split(",")]:
        run = profile(level, payloads, arguments.interval, arguments.timeout)
        run["summary"] = summarize(run["samples"])
        runs.append(run)
        show(level, run["summary"])

    if arguments.record:
        env = bench.environment()
        report = {
            "generated_at": datetime.now(UTC).isoformat(),
            "setup": {
                "events": arguments.events,
                "users": arguments.users,
                "span_minutes": arguments.span_minutes,
                "interval_s": arguments.interval,
                "note": "sampled with docker stats and the Flink REST API; not a throughput benchmark",
            },
            "environment": env,
            "runs": runs,
        }
        path = (
            bench.ROOT / "docs" / "benchmarks" / f"stream-profile-{env['git']['commit'][:7]}.json"
        )
        path.write_text(json.dumps(report, indent=2) + "\n")
        print(f"\nreport: {path}")
    return 0 if all(r["state"] == "FINISHED" for r in runs) else 1


if __name__ == "__main__":
    sys.exit(main())
