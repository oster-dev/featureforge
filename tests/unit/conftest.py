"""Keep the metric values of unit tests in memory, even when Feast set a multiprocess dir."""

import pytest
from prometheus_client import values


@pytest.fixture(autouse=True)
def in_memory_metric_values(monkeypatch):
    monkeypatch.setattr(values, "ValueClass", values.MutexValue)
