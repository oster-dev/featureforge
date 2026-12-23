"""Count the slow answers of the probe under load and without it, and which are a burst (ADR-016)."""

from __future__ import annotations

import argparse
from pathlib import Path

from burst_coincidence import anchor_epoch, clock, find_bursts, load_samples, read_probe


def group(rows: list[tuple[float, float]], join_s: float) -> list[tuple[float, float]]:
    events: list[tuple[float, float]] = []
    last = 0.0
    for epoch, ms in sorted(rows):
        if events and epoch - last <= join_s:
            first, worst = events[-1]
            events[-1] = (first, max(worst, ms))
        else:
            events.append((epoch, ms))
        last = epoch
    return events


def inside(epoch: float, windows: list[tuple[float, float]]) -> bool:
    return any(low <= epoch <= high for low, high in windows)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", type=Path, nargs="+", required=True)
    parser.add_argument("--probe", type=Path, required=True)
    parser.add_argument("--match-ms", type=float, default=50.0)
    parser.add_argument("--tolerance", type=float, default=3.0)
    parser.add_argument("--thresholds", type=float, nargs="+", default=[25.0, 50.0, 100.0])
    args = parser.parse_args()

    windows: list[tuple[float, float]] = []
    bursts: list[tuple[float, float]] = []
    for run in args.run:
        samples = load_samples(run.with_suffix(".csv"))
        start = anchor_epoch(run.with_suffix(".json"), samples[-1][0])
        windows.append((start, start + samples[-1][0]))
        bursts += [(start + b["start"], start + b["end"]) for b in find_bursts(samples, 2.0)]

    slow, seconds = read_probe([args.probe])
    low_cover = min(e for e, _ in seconds)
    high_cover = max(e for e, _ in seconds)
    load_s = sum(max(0.0, min(h, high_cover) - max(lo, low_cover)) for lo, h in windows)
    idle_s = max(high_cover - low_cover - load_s, 1.0)
    answers = [(e, ms) for e, kind, ms in slow if kind != "probe_late"]
    print(
        f"probe covers {high_cover - low_cover:.0f} s: {load_s:.0f} s under load, {idle_s:.0f} s without"
    )

    for threshold in args.thresholds:
        events = group([r for r in answers if r[1] >= threshold], 1.0)
        under = [e for e in events if inside(e[0], windows)]
        outside = len(events) - len(under)
        print(
            f"answers >= {threshold:.0f} ms: under load {len(under)} "
            f"({len(under) / max(load_s, 1.0) * 3600:.0f}/h), "
            f"without load {outside} ({outside / idle_s * 3600:.0f}/h)"
        )

    tol = args.tolerance
    stalls = group([r for r in answers if r[1] >= args.match_ms], 1.0)
    covered = [b for b in bursts if low_cover <= b[0] and b[1] <= high_cover]
    hit = [b for b in covered if any(b[0] - tol <= s <= b[1] + tol for s, _ in stalls)]
    print(
        f"bursts in the range of the probe: {len(covered)}, "
        f"with a stall >= {args.match_ms:.0f} ms within {tol:.0f} s: {len(hit)}"
    )
    under_load = [s for s in stalls if inside(s[0], windows)]
    matched = 0
    for first, worst in under_load[:60]:
        is_burst = any(lo - tol <= first <= hi + tol for lo, hi in bursts)
        matched += is_burst
        print(f"  {clock(first)} UTC {worst:6.1f} ms  {'burst' if is_burst else '-'}")
    print(
        f"stalls >= {args.match_ms:.0f} ms under load: {len(under_load)}, with a burst: {matched}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
