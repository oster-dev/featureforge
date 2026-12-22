import gc

from featureforge.service_metrics import ServiceMetrics


def test_a_garbage_collection_is_timed_by_generation():
    metrics = ServiceMetrics()
    stop = metrics.observe_gc()
    try:
        gc.collect()
    finally:
        stop()
    text = metrics.render()
    text = text.decode() if isinstance(text, bytes) else text
    lines = [
        line
        for line in text.splitlines()
        if line.startswith('featureforge_gc_pause_seconds_count{generation="2"}')
    ]
    assert len(lines) == 1
    assert float(lines[0].split()[-1]) >= 1


def test_the_timing_can_be_stopped():
    before = len(gc.callbacks)
    stop = ServiceMetrics().observe_gc()
    assert len(gc.callbacks) == before + 1
    stop()
    assert len(gc.callbacks) == before
