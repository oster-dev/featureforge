# Runbook: the table maintenance has not succeeded

Alert: `TableMaintenanceStale` (warning).

## Symptom

The metric `featureforge_table_maintenance_last_success_timestamp_seconds` of a table is more than
two days old. The label `table` names the table.

## What it means

No run of `python -m featureforge.streaming.table_maintenance` for this table ended without an
error and pushed its result in that time. The data files of the table keep growing, and so does
the append cost, see ADR-020. Reads are not affected.

There are four ordinary causes:

- The command did not run, because the scheduler is not built and the command is manual.
- The run failed. A failed run pushes nothing.
- The run had no `--pushgateway`, or it had `--dry-run`. Neither pushes.
- The push failed. That prints a warning on stderr and does not fail the run, so the run itself
  may have worked. See [pushgateway-down.md](pushgateway-down.md).

The Pushgateway keeps the last value of a table until someone deletes it, so an old value keeps the
alert firing after the maintenance of a table was given up. The compose service sets no
persistence file, so a restart of the Pushgateway drops the values and ends the alert without a new
run. A table that was never maintained raises nothing.

## First checks

```bash
curl -s http://127.0.0.1:9091/metrics | grep featureforge_table_maintenance_last_success
curl -s 'http://127.0.0.1:9090/api/v1/query?query=time()-featureforge_table_maintenance_last_success_timestamp_seconds'
```

## What to do

1. Run the maintenance for the table by hand, with `--measure --pushgateway HOST:PORT` and
   without `--dry-run`.
2. Read the last line of the output. `"pushgateway": true` means that the result arrived. `false`
   means that the push failed, so follow [pushgateway-down.md](pushgateway-down.md).
3. If the run itself fails, read the error first. A run is safe to repeat, because the compaction
   rewrites only the settled days and the expiry keeps the tagged snapshots.
4. Check that `featureforge_table_maintenance_last_success_timestamp_seconds` is current and that
   the alert ends.

If the maintenance of this table is given up on purpose, delete its group in the Pushgateway:

```bash
curl -X DELETE http://127.0.0.1:9091/metrics/job/table_maintenance/table/TABLE
```

## What not to do

Do not delete the group of a table that should still be maintained to silence the alert. The alert
is the only sign that the maintenance stopped.

## See also

[pushgateway-down.md](pushgateway-down.md)
