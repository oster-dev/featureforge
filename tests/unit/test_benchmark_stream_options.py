"""The Flink options of the stream benchmark: parsing, report name and submission."""

import importlib.util
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "benchmark_stream_parallelism.py"
TOPICS = {"input": "in", "features": "out", "late": "late"}


@pytest.fixture(scope="module")
def benchmark():
    spec = importlib.util.spec_from_file_location("benchmark_stream_parallelism", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_options_are_returned_sorted_by_key(benchmark):
    parsed = benchmark.parse_flink_options(
        ["python.state.cache-size=100000", "python.fn-execution.bundle.time=5000"]
    )
    assert parsed == [
        "python.fn-execution.bundle.time=5000",
        "python.state.cache-size=100000",
    ]


@pytest.mark.parametrize(
    "item", ["broken", "=1", "key=", "Key=1", "key=a b", "key=a;b", "key with space=1"]
)
def test_a_malformed_option_is_rejected(benchmark, item):
    with pytest.raises(ValueError, match="key=value"):
        benchmark.parse_flink_options([item])


def test_a_repeated_key_is_rejected(benchmark):
    with pytest.raises(ValueError, match="twice"):
        benchmark.parse_flink_options(["a.b=1", "a.b=2"])


def test_the_report_suffix_names_every_option(benchmark):
    assert benchmark.report_suffix([]) == ""
    assert (
        benchmark.report_suffix(["python.state.cache-size=100000"])
        == "-python-state-cache-size-100000"
    )
    assert benchmark.report_suffix(["a.b=1", "c.d=2"]) == "-a-b-1-c-d-2"


def test_submit_passes_the_options_before_the_job_arguments(benchmark, monkeypatch):
    calls = []

    def compose(*arguments):
        calls.append(arguments)
        return "Job has been submitted with JobID " + "a" * 32

    monkeypatch.setattr(benchmark, "compose", compose)
    monkeypatch.setattr(benchmark, "FLINK_OPTIONS", ["python.state.cache-size=100000"])
    assert benchmark.submit(1, "prefix", TOPICS) == "a" * 32
    arguments = calls[0]
    option = arguments.index("-Dpython.state.cache-size=100000")
    assert arguments.index("--detached") < option < arguments.index("--python")


def test_submit_without_options_adds_no_d_argument(benchmark, monkeypatch):
    calls = []
    monkeypatch.setattr(benchmark, "compose", lambda *a: calls.append(a) or "JobID " + "b" * 32)
    monkeypatch.setattr(benchmark, "FLINK_OPTIONS", [])
    benchmark.submit(1, "prefix", TOPICS)
    assert not any(argument.startswith("-D") for argument in calls[0])
