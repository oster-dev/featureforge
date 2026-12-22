"""Check that the tests of observed_pool.py notice a mutation of it (ADR-016).

Each mutation breaks one rule of the pool. A mutation that the tests survive is a rule without a
test. Run it with each supported redis-py, because the pool opens a connection differently in 4
and 5. The file is restored at the end.
"""

from __future__ import annotations

import subprocess
import sys
import tempfile
from pathlib import Path

TARGET = Path("src/featureforge/observed_pool.py")
TESTS = "tests/unit/test_observed_pool.py"
TIMEOUT_S = 90
CONDITION = "first and not was_connected and observer is not None"
ACQUIRED = "self.observer.acquired(acquired - started)"
HELD = "self.observer.held(time.perf_counter() - acquired)"
OK_REPORT = "observer.connected(time.perf_counter() - started, True)"
FAILED_REPORT = "                    observer.connected(time.perf_counter() - started, False)\n"
WRAP = '        self.connection_class = _observing(vars(self)["connection_class"])\n'
PASS = "            pass\n"

MUTATIONS: list[tuple[str, str, str, int]] = [
    ("acquire_not_reported", f"            {ACQUIRED}\n", PASS, 1),
    ("acquire_always_zero", ACQUIRED, "self.observer.acquired(0.0)", 1),
    ("hold_not_reported", f"            {HELD}\n", PASS, 1),
    ("hold_always_zero", HELD, "self.observer.held(0.0)", 1),
    ("every_connect_counts", CONDITION, "observer is not None", 2),
    ("connected_connection_counts", CONDITION, "first and observer is not None", 2),
    ("checked_never_reset", "        connection.checked = False\n", "        pass\n", 1),
    ("failed_connect_not_reported", FAILED_REPORT, "                    pass\n", 1),
    ("ok_connect_not_reported", f"                {OK_REPORT}\n", "                pass\n", 1),
    ("ok_flag_inverted", OK_REPORT, OK_REPORT.replace("True", "False"), 1),
    ("connection_without_pool", "        connection.observed_pool = self\n", "        pass\n", 1),
    ("connection_class_not_wrapped", WRAP, "        pass\n", 1),
    (
        "observer_required_on_acquire",
        f"        if self.observer is not None:\n            {ACQUIRED}\n",
        f"        {ACQUIRED}\n",
        1,
    ),
    (
        "acquired_at_leaks",
        "self._acquired_at.pop(id(connection), None)",
        "self._acquired_at.get(id(connection), None)",
        1,
    ),
]


def run_tests() -> str:
    with tempfile.TemporaryDirectory() as cache:
        command = [
            sys.executable,
            "-X",
            f"pycache_prefix={cache}",
            "-m",
            "pytest",
            TESTS,
            "-q",
            "-x",
            "-p",
            "no:cacheprovider",
        ]
        try:
            done = subprocess.run(command, capture_output=True, text=True, timeout=TIMEOUT_S)
        except subprocess.TimeoutExpired:
            return "hang"
    return "pass" if done.returncode == 0 else "fail"


def main() -> int:
    original = TARGET.read_text(encoding="utf-8")
    survivors: list[str] = []
    try:
        if run_tests() != "pass":
            print("tests fail without a mutation")
            return 2
        for name, old, new, count in MUTATIONS:
            if original.count(old) != count:
                print(f"{name}: stale pattern")
                survivors.append(name)
                continue
            TARGET.write_text(original.replace(old, new), encoding="utf-8")
            result = run_tests()
            print(f"{name}: {'survived' if result == 'pass' else 'killed'}")
            if result == "pass":
                survivors.append(name)
    finally:
        TARGET.write_text(original, encoding="utf-8")
    print(f"{len(MUTATIONS) - len(survivors)} of {len(MUTATIONS)} mutations killed")
    return 1 if survivors else 0


if __name__ == "__main__":
    raise SystemExit(main())
