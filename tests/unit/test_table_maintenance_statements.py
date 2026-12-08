"""The statements of the event table compaction (ADR-020)."""

from datetime import UTC, datetime
from zoneinfo import ZoneInfo

import pytest

from featureforge.streaming.history import CATALOG_NAME
from featureforge.streaming.table_maintenance import (
    candidates_statement,
    compaction_statement,
    expiry_candidates_statement,
    expiry_cutoff,
    expiry_statement,
    measure_statement,
    orphan_statement,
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


def test_the_expiry_cutoff_is_two_days_before_now_in_utc():
    assert expiry_cutoff(NOW) == "2026-12-05 18:00:00"
    local = datetime(2026, 12, 7, 19, 0, tzinfo=ZoneInfo("Europe/Berlin"))
    assert expiry_cutoff(local) == "2026-12-05 18:00:00"


def test_the_expiry_statement_names_the_cutoff_and_the_retained_count():
    assert expiry_statement(NOW) == (
        f"CALL {CATALOG_NAME}.system.expire_snapshots("
        "table => 'facts.interaction_events', "
        "older_than => TIMESTAMP '2026-12-05 18:00:00', "
        "retain_last => 10)"
    )


def test_the_expiry_candidates_skip_the_newest_snapshots_and_every_reference():
    statement = expiry_candidates_statement(NOW, expire_after_days=3, retain_last=4)
    assert CATALOG_NAME + ".facts.interaction_events.snapshots" in statement
    assert "SELECT snapshot_id FROM " + CATALOG_NAME + ".facts.interaction_events.refs" in statement
    assert "committed_at < TIMESTAMP '2026-12-04 18:00:00'" in statement
    assert "age_rank > 4" in statement


@pytest.mark.parametrize("build", [expiry_statement, expiry_candidates_statement])
def test_an_expiry_that_keeps_nothing_or_expires_at_once_is_rejected(build):
    with pytest.raises(ValueError, match="retain_last must be at least 1"):
        build(NOW, retain_last=0)
    with pytest.raises(ValueError, match="expire_after_days must be at least 1"):
        build(NOW, expire_after_days=0)


def test_the_expiry_needs_a_moment_with_a_time_zone():
    with pytest.raises(ValueError, match="timezone-aware"):
        expiry_cutoff(datetime(2026, 12, 7, 18, 0))


def test_the_command_does_not_expire_unless_it_is_told_to():
    arguments = parse_arguments(["--events-root", "catalog"])
    assert arguments.expire is False
    assert arguments.expire_after_days == 2
    assert arguments.retain_last == 10
    assert parse_arguments(["--events-root", "catalog", "--expire"]).expire is True


def test_the_orphan_statement_lists_unless_it_is_told_to_delete():
    assert orphan_statement(NOW) == (
        f"CALL {CATALOG_NAME}.system.remove_orphan_files("
        "table => 'facts.interaction_events', "
        "older_than => TIMESTAMP '2026-12-04 18:00:00', "
        "dry_run => true)"
    )
    assert orphan_statement(NOW, dry_run=False).endswith("dry_run => false)")


@pytest.mark.parametrize("hours", [-5, 0, 23])
def test_an_orphan_window_below_24_hours_is_refused(hours):
    with pytest.raises(ValueError, match="at least 24 hours"):
        orphan_statement(NOW, older_than_hours=hours)


def test_the_orphan_window_of_exactly_24_hours_is_allowed():
    assert "TIMESTAMP '2026-12-06 18:00:00'" in orphan_statement(NOW, older_than_hours=24)


def test_the_orphan_removal_needs_a_moment_with_a_time_zone():
    with pytest.raises(ValueError, match="timezone-aware"):
        orphan_statement(datetime(2026, 12, 7, 18, 0))


def test_the_command_removes_no_orphans_unless_it_is_told_to():
    arguments = parse_arguments(["--events-root", "catalog"])
    assert arguments.orphans is None
    assert arguments.orphan_older_than_hours == 72
    assert parse_arguments(["--events-root", "catalog", "--orphans", "delete"]).orphans == "delete"
    with pytest.raises(SystemExit):
        parse_arguments(["--events-root", "catalog", "--orphans", "now"])


def test_the_measure_statement_counts_the_current_files_the_retained_files_and_the_snapshots():
    statement = measure_statement()
    name = f"{CATALOG_NAME}.facts.interaction_events"
    assert f"FROM {name}.files WHERE content = 0) AS data_files" in statement
    assert (
        f"count(DISTINCT file_path) FROM {name}.all_data_files) AS retained_data_files" in statement
    )
    assert f"FROM {name}.snapshots) AS snapshots" in statement


def test_the_command_measures_nothing_unless_it_is_told_to():
    assert parse_arguments(["--events-root", "catalog"]).measure is False
    assert parse_arguments(["--events-root", "catalog", "--measure"]).measure is True


def test_the_history_compaction_filters_on_the_publication_time():
    statement = compaction_statement(NOW, table="features.play", history=True)
    assert "where => 'published_at < \"2026-12-07 00:00:00\"'" in statement
    assert "event_time" not in statement


def test_the_event_compaction_still_filters_on_the_event_time():
    assert 'event_time < "2026-12-07 00:00:00"' in compaction_statement(NOW)


def test_the_history_candidates_group_by_the_publication_day():
    statement = candidates_statement(NOW, table="features.play", history=True)
    assert "partition.published_at_day" in statement
    assert "event_time_day" not in statement


def test_the_command_takes_a_history_table_only_by_its_name():
    assert parse_arguments(["--events-root", "catalog"]).history_table is None
    arguments = parse_arguments(["--events-root", "catalog", "--history-table", "features.play"])
    assert arguments.history_table == "features.play"
