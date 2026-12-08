"""The metrics of a table maintenance run and their push (ADR-020)."""

from prometheus_client import generate_latest

from featureforge.streaming.maintenance_metrics import JOB, build_registry, push

BEFORE = {"data_files": 10, "data_bytes": 1000, "retained_data_files": 12, "snapshots": 11}
AFTER = {"data_files": 5, "data_bytes": 900, "retained_data_files": 17, "snapshots": 12}


def text(registry) -> str:
    return generate_latest(registry).decode()


def test_the_measurement_is_exported_for_both_phases():
    body = text(build_registry(BEFORE, AFTER, 12.5, 1000.0))

    assert 'featureforge_table_data_files{phase="before"} 10.0' in body
    assert 'featureforge_table_data_files{phase="after"} 5.0' in body
    assert 'featureforge_table_data_bytes{phase="after"} 900.0' in body
    assert 'featureforge_table_retained_data_files{phase="after"} 17.0' in body
    assert 'featureforge_table_snapshots{phase="before"} 11.0' in body


def test_the_run_exports_its_duration_and_the_time_of_its_success():
    body = text(build_registry(BEFORE, AFTER, 12.5, 1000.0))

    assert "featureforge_table_maintenance_duration_seconds 12.5" in body
    assert "featureforge_table_maintenance_last_success_timestamp_seconds 1000.0" in body


def test_a_run_without_measurement_exports_no_counts():
    body = text(build_registry(None, None, 2.0, 1000.0))

    assert "featureforge_table_maintenance_duration_seconds 2.0" in body
    assert "featureforge_table_data_files" not in body
    assert "featureforge_table_snapshots" not in body


def test_the_push_names_the_job_and_groups_by_the_table():
    calls = []

    def pusher(gateway, **options):
        calls.append((gateway, options))

    assert push("gateway:9091", "features.events", None, None, 1.0, pusher=pusher) is True

    [(gateway, options)] = calls
    assert gateway == "gateway:9091"
    assert options["job"] == JOB
    assert options["grouping_key"] == {"table": "features.events"}


def test_a_failed_push_is_reported_and_does_not_raise(capsys):
    def pusher(gateway, **options):
        raise OSError("connection refused")

    assert push("gateway:9091", "features.events", None, None, 1.0, pusher=pusher) is False
    assert "connection refused" in capsys.readouterr().err
