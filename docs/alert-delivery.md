# Drill: alert delivery to Slack

Date: December 15, 2026. Machine: MacBook, Docker Desktop. One run.
Base commit: `d2ae6b0`. Script: `scripts/drill_alert_channel.py`.

## Setup

The Alertmanager of the Compose stack routes to two receivers: the local alert sink and a Slack
incoming webhook. The Slack channel is added with `docker/compose.alerts.yml`, so the default stack
and CI stay unchanged. The webhook URL is read from `docker/alertmanager/secrets/slack_webhook`,
which is ignored by git.

```bash
docker compose -f docker-compose.yml -f docker/compose.alerts.yml up -d alertmanager alert-sink
python scripts/drill_alert_channel.py
```

## What the drill does

1. It reads the counters `alertmanager_notifications_total` and
   `alertmanager_notifications_failed_total` for the slack integration.
2. It posts one synthetic alert to the Alertmanager API and waits until the counter rises.
3. It resolves the alert and waits until the counter rises again.
4. It checks that the alert sink received a firing and a resolved notification.

## Result

| Check | Value |
|---|---|
| Slack, firing notification | after 5.1 s |
| Slack, resolved notification | after 30.3 s |
| Alert sink, firing and resolved | received |
| Failed Slack notifications | 0 |
| Result | ok |

The 5.1 s match `group_wait: 5s`, the 30.3 s match `group_interval: 30s` in the Alertmanager
configuration.

## What this does not show

- The alert is synthetic and was posted to the Alertmanager directly. The path from a firing
  Prometheus rule to Slack is covered by the existing test of the alert pipeline for the sink,
  not by this drill.
- One run, one channel, one machine. There is no on-call rotation, no acknowledgement and no
  escalation.
- The delivery is counted by the Alertmanager when Slack accepts the request. That the message
  was read is not measured.
- The webhook URL is a local secret. A production setup needs a secret store and rotation.
