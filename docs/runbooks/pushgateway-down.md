# Runbook: the Pushgateway is down

Alert: `PushgatewayDown` (warning).

## Symptom

Prometheus cannot scrape the Pushgateway (port 9091), and it could within the last day.

## What it means

The container has stopped, or its port is not reachable. The table maintenance cannot push its
result. A failed push prints a warning on stderr and does not fail the run, so the maintenance
itself still works and only its metrics are missing. After two days without a push,
`TableMaintenanceStale` follows.

A Pushgateway that was never started raises nothing, and the alert ends one day after the last
successful scrape. A gateway that stays down for longer is no longer reported, so look at the
Targets page of Prometheus when in doubt.

## First checks

```bash
docker compose ps pushgateway
curl -s http://127.0.0.1:9091/metrics | head -3
docker compose logs --tail 20 pushgateway
```

## What to do

1. Start the service again with `docker compose up -d pushgateway`.
2. Run the maintenance again with `--pushgateway`, because a run during the outage pushed
   nothing. The push replaces the last value of the table.
3. Check that the alert ends and that `featureforge_table_maintenance_last_success_timestamp_seconds`
   is current.

## What not to do

Do not read a missing series as a healthy maintenance. The compose service sets no persistence
file, so a restart drops the last values.

## See also

[table-maintenance-stale.md](table-maintenance-stale.md)
