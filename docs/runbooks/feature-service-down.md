# Runbook: the feature service is down

Alert: `FeatureServiceDown` (critical).

## Symptom

Prometheus cannot scrape `feature-service:8080` for one minute. Lookups fail, or the process is not
running.

## First checks

```bash
docker compose ps feature-service
curl -s http://127.0.0.1:8080/healthz
curl -s http://127.0.0.1:8080/readyz
docker compose logs feature-service --tail 100
```

`/healthz` answers when the process is alive. `/readyz` answers when the specs are loaded and the
store answers a ping.

## What it means

| Result | Meaning | Next step |
|---|---|---|
| `healthz` does not answer | The process is down | Read the log, then start it again |
| `healthz` answers, `readyz` fails | The store is unreachable | [feature-service-backend-errors.md](feature-service-backend-errors.md) |
| Both answer, the target stays down | Prometheus cannot reach the container | `docker compose ps prometheus`, check the scrape target at http://127.0.0.1:9090/targets |

## Common causes

- The container crashed on start because a spec is invalid. Run `python -m featureforge.cli validate-spec`.
- The image is older than the code. Run `docker compose up -d --build feature-service`.
- Port 8080 is taken by another process. Stop it, or stop an older stack with `docker compose down`.

## What not to do

Never write a value into Redis by hand to make a lookup return something.

## Evidence

`tests/integration/test_feature_service_faults.py` shows that a stopped or slow Redis gives
`backend_error` within the budget and that the service recovers.
