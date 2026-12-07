"""The statements of the event table compaction (ADR-020)."""

from datetime import UTC, datetime
from zoneinfo import ZoneInfo

import pytest

from featureforge.streaming.history import CATALOG_NAME
from featureforge.streaming.table_maintenance import (
    candidates_statement,
    compaction_statement,
    parse_arguments,
    start_of_day,
)

NOW = datetime(2026, 12, 7, 18, 0, tzinfo=UTC)


def test_the_start_of_day_is_the_utc_day_of_the_moment():
    local = datetime(2026, 12, 8, 0, 30, tzinfo=ZoneInfo("Europe/Berlin"))
    assert start_of_day(local) == datetime(2026, 12, 7, tzinfo=UTC)


def test_a_moment_without_a_time_zone_is_rejected():
    with pytest.raises(ValueError, match="timezone-aware"):
        start_of_day(datetime(2026, 12, 7, 18, 0))


def test_the_compaction_rewrites_only_days_before_today():
    assert compaction_statement(NOW) == (
        f"CALL {CATALOG_NAME}.system.rewrite_data_files("
        "table => 'facts.interaction_events', "
        "where => 'event_time < \"2026-12-07 00:00:00\"', "
        "options => map('min-input-files', '2'))"
    )


def test_the_candidates_are_settled_data_files_with_enough_files_per_day():
    statement = candidates_statement(NOW, min_input_files=3)
    assert "FROM " + CATALOG_NAME + ".facts.interaction_events.files" in statement
    assert "content = 0" in statement
    assert "partition.event_time_day < DATE '2026-12-07'" in statement
    assert "HAVING count(*) >= 3" in statement


def test_a_single_input_file_is_not_a_compaction():
    with pytest.raises(ValueError, match="at least 2"):
        compaction_statement(NOW, min_input_files=1)


@pytest.mark.parametrize("table", ["facts.events; DROP TABLE x", "facts..events", "1facts.events"])
def test_a_table_name_that_is_not_an_identifier_is_rejected(table):
    with pytest.raises(ValueError, match="identifier"):
        compaction_statement(NOW, table=table)


def test_the_command_defaults_to_a_real_run_with_two_input_files():
    arguments = parse_arguments(["--events-root", "catalog"])
    assert arguments.min_input_files == 2
    assert arguments.dry_run is False
    assert arguments.now is None
    assert arguments.events_catalog_url is None


def test_the_command_rejects_a_moment_without_a_time_zone():
    with pytest.raises(SystemExit):
        parse_arguments(["--events-root", "catalog", "--now", "2026-01-03T12:00:00"])
