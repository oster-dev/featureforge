"""CPU of the feature service per thread and per function (ADR-016).

The script runs the load of benchmark_feature_serving.py at one fixed rate against one service
process and reports where that process spends its CPU time. It measures two things:

- CPU per thread (psutil): the busiest thread, probably the event loop, against all others, and
  the share of system time.
- CPU per function (yappi, CPU clock, all threads, C functions included): the functions with the
  most own time. This also covers the thread pool, which cProfile does not see.

The profiler costs CPU itself, so the latency and the rate of a profiled run are not benchmark
results. The profile starts after the warm-up. Run it on a quiet machine with the same services
as the benchmark:
  python scripts/profile_feature_serving.py --backend redis --rate 3000
  python scripts/profile_feature_serving.py --backend cassandra --rate 3000
  python scripts/profile_feature_serving.py --entities 2000 --rate 500 --duration 5 --warmup 3
Other arguments go to benchmark_feature_serving.py. The reports go to `output/profiles/`.
"""

from __future__ import annotations

import argparse
import json
import signal
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import benchmark_feature_serving as bench

SERVE = "_serve"
KEEP = 200


def thread_cpu(process: Any) -> dict[int, tuple[float, float]]:
    import psutil

    try:
        return {item.id: (item.user_time, item.system_time) for item in process.threads()}
    except psutil.Error:
        return {}


def thread_delta(
    before: dict[int, tuple[float, float]], after: dict[int, tuple[float, float]]
) -> list[dict[str, float]]:
    rows = []
    for ident, (user, system) in after.items():
        old_user, old_system = before.get(ident, (0.0, 0.0))
        rows.append({"thread": ident, "user_s": user - old_user, "system_s": system - old_system})
    rows.sort(key=lambda row: row["user_s"] + row["system_s"], reverse=True)
    return rows


def thread_summary(rows: list[dict[str, float]], server_cores: float) -> dict[str, float]:
    total = sum(row["user_s"] + row["system_s"] for row in rows)
    if not rows or total <= 0:
        return {
            "threads": len(rows),
            "busiest_cores": 0.0,
            "others_cores": 0.0,
            "system_share": 0.0,
        }
    busiest = rows[0]["user_s"] + rows[0]["system_s"]
    system = sum(row["system_s"] for row in rows)
    return {
        "threads": len(rows),
        "busiest_cores": server_cores * busiest / total,
        "others_cores": server_cores * (total - busiest) / total,
        "system_share": system / total,
    }


def top_functions(functions: list[dict[str, Any]], total: float, top: int) -> list[dict[str, Any]]:
    ranked = sorted(functions, key=lambda item: item["own_s"], reverse=True)[:top]
    return [
        {
            "function": f"{item['module']}:{item['name']}",
            "calls": item["ncall"],
            "own_s": round(item["own_s"], 4),
            "own_share": round(item["own_s"] / total, 4) if total > 0 else 0.0,
        }
        for item in ranked
    ]


def serve_child(output: Path, builtins: bool, service_args: list[str]) -> int:
    import yappi

    from featureforge import service_api

    signal.signal(signal.SIGUSR1, lambda _signum, _frame: yappi.clear_stats())
    # uvicorn raises the captured SIGTERM again after the shutdown: ignore it, so that the
    # statistics below are written
    signal.signal(signal.SIGTERM, lambda _signum, _frame: None)
    yappi.set_clock_type("cpu")
    yappi.start(builtins=builtins)
    try:
        service_api.main(service_args)
    finally:
        yappi.stop()
        stats = yappi.get_func_stats()
        stats.sort("tsub", "desc")
        rows = [
            {
                "name": item.name,
                "module": item.module,
                "ncall": item.ncall,
                "own_s": item.tsub,
                "total_s": item.ttot,
            }
            for item in stats
        ]
        output.write_text(
            json.dumps({"total_own_s": sum(row["own_s"] for row in rows), "functions": rows[:KEEP]})
        )
    return 0


def parse_args(argv: list[str]) -> tuple[argparse.Namespace, list[str]]:
    parser = argparse.ArgumentParser(description="Profile the feature service under load.")
    parser.add_argument("--backend", choices=("redis", "cassandra"), default="redis")
    parser.add_argument("--rate", type=int, default=None)
    parser.add_argument("--duration", type=float, default=30.0)
    parser.add_argument("--warmup", type=float, default=10.0)
    parser.add_argument("--entities", type=int, default=1_000_000)
    parser.add_argument("--top", type=int, default=25)
    parser.add_argument("--threads-only", action="store_true")
    parser.add_argument("--builtins", action="store_true")
    parser.add_argument("--output", type=Path, default=None)
    return parser.parse_known_args(argv)


def render(report: dict[str, Any]) -> str:
    threads = report["threads"] or {
        "threads": 0,
        "busiest_cores": 0.0,
        "others_cores": 0.0,
        "system_share": 0.0,
    }
    lines = [
        f"server CPU {report['server_cpu_cores']:.2f} cores in {threads['threads']} threads: "
        f"busiest thread {threads['busiest_cores']:.2f}, others {threads['others_cores']:.2f}, "
        f"system time {threads['system_share'] * 100:.0f} %",
        "",
        f"{'own s':>8} {'share':>7} {'calls':>9}  function",
    ]
    for item in report["top_functions"]:
        lines.append(
            f"{item['own_s']:8.3f} {item['own_share'] * 100:6.1f}% {item['calls']:9d}  "
            f"{item['function']}"
        )
    return "\n".join(lines)


def run(argv: list[str]) -> int:
    import os

    import psutil

    args, rest = parse_args(argv)
    stamp = f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}"
    output = args.output or Path(f"output/profiles/feature-serving-{args.backend}-{stamp}.json")
    output.parent.mkdir(parents=True, exist_ok=True)
    stats_path = output.with_suffix(".yappi.json")
    stats_path.unlink(missing_ok=True)
    rate = args.rate or (3000 if args.threads_only else 300)
    launcher = (
        None
        if args.threads_only
        else [
            sys.executable,
            str(Path(__file__).resolve()),
            SERVE,
            str(stats_path),
            "1" if args.builtins else "0",
        ]
    )
    original_start = bench.start_server
    original_run = bench.run_rate
    measured: list[dict[str, Any]] = []
    calls: list[int] = []

    def start(*positional: Any, **keywords: Any) -> Any:
        if launcher is None:
            return original_start(*positional, **keywords)
        return original_start(*positional, launcher=launcher, **keywords)

    def run_rate(call_args: Any, pid: int, reference: str, rate: int, duration: float) -> Any:
        calls.append(pid)
        if len(calls) == 1:
            row = original_run(call_args, pid, reference, rate, duration)
            if launcher is not None:
                os.kill(pid, signal.SIGUSR1)
            return row
        process = psutil.Process(pid)
        before = thread_cpu(process)
        row = original_run(call_args, pid, reference, rate, duration)
        after = thread_cpu(process)
        row["threads"] = (
            thread_summary(thread_delta(before, after), row["server_cpu_cores"])
            if before and after
            else None
        )
        measured.append(row)
        return row

    bench.start_server = start
    bench.run_rate = run_rate
    bench_argv = [
        "--backend", args.backend,
        "--rates", str(rate),
        "--repeats", "1",
        "--duration", str(args.duration),
        "--warmup", str(args.warmup),
        "--entities", str(args.entities),
        "--output", str(output.with_suffix(".benchmark.json")),
        *rest,
    ]  # fmt: skip
    code = bench.main(bench_argv)
    if code != 0:
        return code
    if not measured or (launcher is not None and not stats_path.exists()):
        print("No profile was written: the service did not stop cleanly.", file=sys.stderr)
        return 1
    stats = (
        {"total_own_s": 0.0, "functions": []}
        if launcher is None
        else json.loads(stats_path.read_text())
    )
    row = measured[0]
    report = {
        "generated_at": datetime.now(UTC).isoformat(),
        "setup": {
            "backend": args.backend,
            "rate": rate,
            "duration_s": args.duration,
            "warmup_s": args.warmup,
            "entities": args.entities,
            "profiler": "none, threads only"
            if launcher is None
            else f"yappi, CPU clock, all threads, builtins {args.builtins}",
            "note": "The profiler costs CPU. Latency and rate of this run are not benchmark results.",
        },
        "server_cpu_cores": row["server_cpu_cores"],
        "threads": row["threads"],
        "top_functions": top_functions(stats["functions"], stats["total_own_s"], args.top),
        "run": row,
    }
    output.write_text(json.dumps(report, indent=2))
    print(render(report))
    print(f"\nWrote {output}", file=sys.stderr)
    return 0


def main(argv: list[str] | None = None) -> int:
    arguments = list(sys.argv[1:] if argv is None else argv)
    if arguments[:1] == [SERVE]:
        return serve_child(Path(arguments[1]), arguments[2] == "1", arguments[3:])
    return run(arguments)


if __name__ == "__main__":
    sys.exit(main())
