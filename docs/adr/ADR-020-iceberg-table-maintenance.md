# ADR-020: Maintenance of the Iceberg event and history tables

Status: Accepted (2026-12-07)

## Context

The event writer appends one file and one snapshot per flush. `EventLog.append` reads the data
files to look up the event ids, so its cost follows the number of files. ADR-011 and ADR-015 left
compaction and retention open.

A training dataset pins snapshots of the history tables and of the event table. The manifest
records their ids, `--events-snapshot-id` reads at one of them, and the lineage of a registered
model names them. Expiring a pinned snapshot would make a dataset impossible to rebuild.

PyIceberg can expire snapshots but has no compaction and no removal of orphan files. Spark has all
three as procedures, and the history reader already opens the tables through the Iceberg JDBC
catalog. Iceberg keeps a snapshot that a tag points to, and a tag has no maximum age unless one is
set.

## Decisions

1. **Spark does the work.** The module `featureforge.streaming.table_maintenance` opens a Spark
   session with `spark_catalog_config` and the Iceberg SQL extension. It calls `rewrite_data_files`,
   `expire_snapshots` and `remove_orphan_files`. The same code serves the local SQLite profile and
   the PostgreSQL catalog of the compose profile.
2. **Compaction rewrites settled days only.** The filter is `event_time` before the start of today
   (UTC) for the event table and `published_at` for a history table, with `min-input-files` set to
   2. The current day is left alone because the writer appends to it. A late event for a past day
   is an ordinary append and can meet a rewrite. PyIceberg retries a conflicting append (four
   attempts). A rewrite that cannot commit changes nothing and can run again.
3. **Snapshots expire after two days, and ten stay.** `older_than` is now minus two days and
   `retain_last` is ten. Both are options of the command (`--expire-after-days` and
   `--retain-last`), and the expiry runs only with `--expire` (decision 7). Untagged snapshots
   serve debugging and rollback. Reproducibility comes from the tags (decision 4), so the window can be short, and the
   number of snapshots, which grows with every flush, drives the planning cost. The values are
   revisited with the snapshots per day of the 24-hour soak.
4. **A dataset tags the snapshots it pins.** `build-training-dataset` creates a tag
   `dataset-<12 hex digits of a random UUID>` on the pinned snapshot of each table before the
   dataset is built, and names it in the manifest as `pin_tag`. A failed build removes the tags
   again. The tag has no maximum age, so the expiry keeps the snapshot and its files until the
   tag is removed. Each dataset owns its tag: a rebuild at the same snapshot gets a tag of its
   own, and removing one dataset does not unprotect another. The tag is set before the build,
   because the manifest hash exists only after the manifest is written and a long build must not
   lose its snapshot meanwhile. A tag that a crash leaves behind costs storage and is removed
   with decision 5. The expiry must not run between the choice of the snapshot and its tag, a
   window of milliseconds. The error for a missing `--events-snapshot-id` says that the
   snapshot may have expired.
5. **Tags are listed, removed and adopted explicitly.**
   `python -m featureforge.streaming.snapshot_tags list --root ROOT` shows each dataset tag with
   its table and snapshot id. `remove --root ROOT --tag NAME` removes one from every table that
   carries it, and `--dry-run` names the tables and changes nothing. `adopt --root ROOT --manifest PATH`
   tags the snapshots of a dataset that was built before the tags. It reads `events` or
   `history` from the manifest and finds the table of each snapshot. The name of a history
   table is in the spec and not in the manifest, so it looks for the one table that holds the
   snapshot id. It sets one new tag on all of them or on none. It refuses a manifest
   that has a `pin_tag`, a snapshot that does not exist and a snapshot that two tables hold,
   and it leaves the manifest unchanged. A second `adopt` of the same manifest sets a second
   tag. All three commands work on one catalog and need no Spark, and `list` and `remove`
   touch only tags named `dataset-<12 hex digits>`. Nothing removes a tag on its own, because a
   tag stands for a dataset that someone may still rebuild.
6. **Orphan files go last, after a dry run.** `remove_orphan_files` runs as a dry run by default.
   The deletion needs an explicit option. `older_than` defaults to three days, as in Iceberg, and
   the command refuses a value below 24 hours. `--orphans list` lists the files and
   `--orphans delete` deletes them, `--orphan-older-than-hours` sets the window (default 72),
   and `--dry-run` makes `delete` list only. The step runs after the compaction and the expiry.
   The age of a file is its modification time, and not the moment given with `--now`.
7. **One command, started by hand.** The command runs compaction, expiry and orphan removal in this
   order, prints what each step did, and takes `--dry-run`. The expiry runs only with `--expire`, the orphan
   removal only with `--orphans`.
   A dataset built before the tags exist has no tag, and its pinned snapshot would expire after
   two days, so the expiry stays a flag until those datasets are tagged with `adopt` (decision 5).
   `flows/table_maintenance.py` runs the command as a Metaflow flow for the event table and for
   the history tables it is given, with `--measure`, without the expiry and without the orphan
   removal. There is no scheduler.
8. **Evidence and build order.** Feasibility was checked on 2026-12-07 outside the repository,
   with the SQLite and the PostgreSQL catalog and a concurrent writer. This change builds the
   compaction of the event table and adds `tests/integration/test_table_maintenance.py`, which
   runs on the SQLite profile. The tests check that the rows and a pinned snapshot are equal
   before and after the compaction, that the current day is left alone, that `--dry-run` lists
   the settled days with enough files from the `files` metadata table and changes nothing, and
   that a writer which loaded the table before the compaction appends to a settled day afterwards
   without loss or duplicate. A second change builds the tags of `build-training-dataset` and
   the commands for them, with `tests/unit/test_snapshot_tags.py` and tests in
   `tests/integration/test_cli_training_dataset.py`. They check that a pinned table carries the
   tag on the snapshot of the manifest, that two datasets at one snapshot have two tags, that a
   failed build leaves no tag, and that the commands remove one tag and keep the others. The
   expiry follows only after the tags, because an untagged pinned snapshot would expire.
   A third change builds the expiry behind `--expire`. Its integration tests run the command
   with a moment far in the future, so every snapshot is old, and check that a tagged snapshot
   stays and reads the same rows, that the same snapshot without a tag is gone, that
   `--retain-last` keeps the newest snapshots, that `--dry-run` lists the candidates and
   changes nothing, and that nothing expires without the flag. A
   fourth change builds `adopt`, with `tests/unit/test_snapshot_adopt.py` and three tests in
   `test_table_maintenance.py`. They check that a manifest without `pin_tag` gets a tag on its
   snapshot and survives the expiry with the same rows, that the dry run sets nothing, and that
   a snapshot that does not exist is refused and leaves the catalog untagged. The lookup of a
   history snapshot is tested with fake catalogs only.
   A fifth change builds the orphan removal. Its integration tests put a stray file in the table
   location and check that `--orphans list` names exactly that file and deletes nothing, that
   `--orphans delete` removes it and keeps every other file, the rows and the pinned snapshot,
   that a file younger than the window stays, that `--dry-run` lists even with `delete`, and
   that nothing is looked for without the option.
   A sixth change builds `--measure`. It counts the data files of the current snapshot, the data
   files that any snapshot holds, and the snapshots, before the first step and after the last,
   and prints both in the report. The difference between the two file counts is what the expiry
   can release. The count only reads, so `--dry-run` does not change it.
   A seventh change builds `--history-table NAME`, which runs the same steps on one history
   table instead of the event table. The compaction groups by the day of `published_at`, the
   expiry and the orphan removal and `--measure` read the named table, and a run without the
   option still maintains the event table. Its integration tests write 10 files over three days
   and check that the compaction rewrites the two settled days and leaves the day of the run,
   that the rows and an older snapshot read the same, that `--dry-run` lists the days and
   changes nothing, that a snapshot with a tag survives the expiry, that a stray file is listed
   and then deleted while every table file stays, and that a run without the option does not
   touch the history table. The tag is set by hand in the test. One run maintains one table.
   An eighth change builds `--pushgateway HOST:PORT`. The run is a short batch job, so
   Prometheus cannot scrape it, and it pushes its result to a Pushgateway when it ends: the
   duration, the Unix time of the end of the run and, with `--measure`, the four counts before
   and after. The table is the grouping key, so a push replaces the last run of the same table
   and nothing else, and the scrape job sets `honor_labels` to keep the job and table labels.
   Only a run that ended without an error pushes, and `--dry-run` pushes nothing, so neither
   can overwrite the last real result. A failed push prints a warning and does not fail the
   run. The compose file starts the Pushgateway. Its integration tests send the push to a local
   HTTP server and check the method, the path with the table and the counts of both phases,
   that a dry run and a run without the option push nothing, and that a Pushgateway that is
   down does not fail the run. The Pushgateway keeps the last value of a table until someone
   deletes it, so the time of the last success, and not the presence of the series, shows
   whether the maintenance still runs. `TableMaintenanceStale` fires when that time is more than two days old, and `PushgatewayDown`
   fires when the gateway cannot be scraped. Both thresholds are starting values.
9. **Out of scope.** The expiry removes snapshots and never rows, so a retention of events is not
   decided here. Several writers stay excluded (ADR-015). A lookup index or a Bloom filter for the
   append follows only if the measurement after the compaction justifies it. A scheduler is
   a separate change. `--measure` prints the counts in the report of
   one run, and `--pushgateway` exports them.

## Consequences

- The append cost follows the number of data files. On one MacBook, with 30 days of 10 appends
  each (300 files, 99,900 rows, random ids), the compaction leaves 31 files, and the append of
  1,000 new events falls from 1.19 s to 0.20 s (`scripts/benchmark_event_append.py --compact`).
  The compaction took 6.1 s, including the start of Spark. The lookup of duplicates takes 0.12 s
  afterwards, against 0.13 s for 30 files from one append per day, so the remaining 0.06 s of the
  0.20 s is in the write. The cause is not measured. A day with many appends keeps its cost until
  it is settled.
- The compaction comes before the expiry, because the old small files stay until the snapshots
  that use them expire. The orphan removal comes after the expiry, which releases the files.
- The local profile supports one writer process per catalog, so the maintenance runs there with
  the writer stopped. On the compose profile it runs next to the writer.
- If all four attempts of an append fail, the event writer stops without committing the offset,
  and the redelivery is absorbed by the idempotent append (ADR-010). The writer runs on the host
  and nothing restarts it. The alert for a stopped process fires, and `stream-process-stopped.md`
  applies.
- Tags accumulate until they are removed, and every tag holds the files of its snapshot.
