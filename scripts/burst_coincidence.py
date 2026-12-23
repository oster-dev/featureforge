"""Lay the bursts of timeouts of a drill over the slow answers of Redis (ADR-016).

A burst is a run of samples in which the counter backend_error of the drill grows. The drill
writes its time relative to the start of the sampling and the probe writes Unix time, so the start
of the sampling is taken from the end of the run (generated_at) minus the last sample. That anchor
is exact to about a second, and the window of a burst is widened by --tolerance.
"""

from __future__ import annotations

import argparse
import csv
import json
from datetime import UTC, datetime
from pathlib import Path


def load_samples(path: Path) -> list[tuple[float, float]]:
    with path.open(encoding="utf-8") as handle:
        return [(float(r["t_s"]), float(r["backend_error"])) for r in csv.DictReader(handle)]


def anchor_epoch(path: Path, last_t: float) -> float:
    generated = json.loads(path.read_text(encoding="utf-8"))["generated_at"]
    return datetime.fromisoformat(generated).timestamp() - last_t


def find_bursts(samples: list[tuple[float, float]], gap_s: float) -> list[dict[str, float]]:
    found: list[dict[str, float]] = []
    for (t_prev, v_prev), (t, v) in zip(samples, samples[1:], strict=False):
        if v <= v_prev:
            continue
        if found and t_prev - found[-1]["end"] <= gap_s:
            found[-1]["end"] = t
            found[-1]["failed"] += v - v_prev
        else:
            found.append({"start": t_prev, "end": t, "failed": v - v_prev})
    return found


def read_probe(
    paths: list[Path],
) -> tuple[list[tuple[float, str, float]], list[tuple[float, float]]]:
    slow: list[tuple[float, str, float]] = []
    seconds: list[tuple[float, float]] = []
    for path in paths:
        with path.open(encoding="utf-8") as handle:
            for row in csv.DictReader(handle):
                try:
                    epoch, ms = float(row["epoch_s"]), float(row["milliseconds"])
                except (TypeError, ValueError):
                    continue
                if row["kind"] == "max_rtt":
                    seconds.append((epoch, ms))
                else:
                    slow.append((epoch, row["kind"], ms))
    return slow, seconds


def read_latency(path: Path | None) -> list[tuple[float, str, float]]:
    events: list[tuple[float, str, float]] = []
    if path is None:
        return events
    name = ""
    pending: list[float] = []
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if line.startswith("== "):
            name, pending = line[3:], []
        elif line:
            try:
                pending.append(float(line))
            except ValueError:
                continue
            if len(pending) == 2:
                events.append((pending[0], name, pending[1]))
                pending = []
    return events


def clock(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, tz=UTC).strftime("%H:%M:%S")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--run", type=Path, required=True, help="path of the drill files without suffix"
    )
    parser.add_argument("--probe", type=Path, nargs="+", required=True)
    parser.add_argument("--latency-history", type=Path)
    parser.add_argument("--tolerance", type=float, default=3.0, help="seconds around a burst")
    parser.add_argument("--threshold-ms", type=float, default=25.0)
    parser.add_argument("--gap", type=float, default=2.0, help="seconds that join two bursts")
    args = parser.parse_args()

    samples = load_samples(args.run.with_suffix(".csv"))
    start = anchor_epoch(args.run.with_suffix(".json"), samples[-1][0])
    bursts = find_bursts(samples, args.gap)
    slow, seconds = read_probe(args.probe)
    latency = read_latency(args.latency_history)

    with_probe = with_redis = 0
    print(f"anchor: sampling started {clock(start)} UTC, {len(bursts)} bursts")
    for number, burst in enumerate(bursts, 1):
        low = start + burst["start"] - args.tolerance
        high = start + burst["end"] + args.tolerance
        slow_rows = [r for r in slow if low <= r[0] <= high and r[2] >= args.threshold_ms]
        own = [r for r in slow_rows if r[1] == "probe_late"]
        answers = [r for r in slow_rows if r[1] != "probe_late"]
        worst_second = max((ms for e, ms in seconds if low <= e <= high), default=float("nan"))
        events = [e for e in latency if low <= e[0] <= high]
        with_probe += bool(answers)
        with_redis += bool(events)
        print(
            f"#{number} {clock(start + burst['start'])}-{clock(start + burst['end'])} UTC "
            f"(t={burst['start']:.0f}-{burst['end']:.0f} s), {burst['failed']:.0f} failed entries | "
            f"probe answers >= {args.threshold_ms:.0f} ms: {len(answers)} "
            f"(worst second {worst_second:.1f} ms), probe late: {len(own)} | "
            f"redis events: {[(e[1], e[2]) for e in events] or 'none'}"
        )
    print(
        f"{with_probe} of {len(bursts)} bursts with a slow answer of the probe, "
        f"{with_redis} with an event of the Redis latency monitor"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
