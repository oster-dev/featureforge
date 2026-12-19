#!/usr/bin/env bash
# Run each Flink integration module against a fresh TaskManager.
# All modules run even if one fails; the script exits non-zero if any failed.
set -uo pipefail

REST_URL="${FLINK_REST_URL:-http://127.0.0.1:8081}"
SHARD="${FLINK_SHARD:-0}"
SHARDS="${FLINK_SHARDS:-1}"
DRY_RUN="${FLINK_DRY_RUN:-}"

if [ "$SHARD" -lt 0 ] || [ "$SHARD" -ge "$SHARDS" ]; then
  echo "FLINK_SHARD must be between 0 and FLINK_SHARDS - 1" >&2
  exit 2
fi
if [ -z "$DRY_RUN" ]; then
  mkdir -p reports
fi

MODULES=(
  tests/integration/test_user_play_count_kafka_to_redis.py
  tests/integration/test_user_play_count_replay_idempotency.py
  tests/integration/test_streaming_validation_routing.py
  tests/integration/test_user_play_count_late_events.py
  tests/integration/test_user_skip_rate_job.py
  tests/integration/test_user_skip_rate_event_identity.py
  tests/integration/test_feature_from_spec_job.py
  tests/integration/test_skip_rate_flink_to_redis.py
  tests/integration/test_generic_job_recovery.py
  tests/integration/test_generic_job_checkpoint_recovery.py
  tests/integration/test_generic_job_dedupe_ttl.py
  tests/integration/test_generic_job_partitions.py
  tests/integration/test_generic_job_content_play_count.py
  tests/integration/test_skip_rate_materialization.py
  tests/integration/test_redis_skip_rate_store.py
  tests/integration/test_spec_store_redis.py
  tests/integration/test_spec_store_sum_avg_redis.py
  tests/integration/test_spec_store_min_max_redis.py
  tests/integration/test_materialize_spec_kafka_to_redis.py
  tests/integration/test_materialize_spec_sum_avg_kafka_to_redis.py
  tests/integration/test_materialize_spec_min_max_kafka_to_redis.py
  tests/integration/test_materialize_spec_kafka_to_cassandra.py
  tests/integration/test_materialize_spec_kafka_to_history.py
  tests/integration/test_materialize_embedding_kafka_to_history.py
  tests/integration/test_content_play_count_end_to_end.py
  tests/integration/test_composite_keys_end_to_end.py
  tests/integration/test_sum_avg_end_to_end.py
  tests/integration/test_min_max_end_to_end.py
  tests/integration/test_cassandra_end_to_end.py
  tests/integration/test_approx_distinct_end_to_end.py
  tests/integration/test_event_writer_kafka.py
  tests/integration/test_flink_metrics.py
  tests/integration/test_prometheus_rules.py
  tests/integration/test_alertmanager.py
  tests/integration/test_stream_metrics_scrape.py
  tests/integration/test_event_writer_metrics.py
  tests/integration/test_stream_broker_restart.py
  tests/integration/test_materializer_store_outage.py
)

wait_for_slots() {
  local slots
  for _ in $(seq 1 60); do
    slots="$(curl -fsS "$REST_URL/overview" \
      | python -c 'import sys, json; print(json.load(sys.stdin)["slots-available"])' \
      2>/dev/null || echo 0)"
    if [ "$slots" -ge 1 ]; then
      echo "TaskManager ready with $slots free slot(s)"
      return 0
    fi
    sleep 2
  done
  echo "TaskManager did not offer a free slot in time" >&2
  return 1
}

log_taskmanager_metaspace() {
  local tm_id
  tm_id="$(curl -fsS "$REST_URL/taskmanagers" \
    | python -c 'import sys, json; print(json.load(sys.stdin)["taskmanagers"][0]["id"])' \
    2>/dev/null)" || return 0
  echo "TaskManager metaspace: $(curl -fsS \
    "$REST_URL/taskmanagers/$tm_id/metrics?get=Status.JVM.Memory.Metaspace.Used,Status.JVM.Memory.Metaspace.Max" \
    2>/dev/null || echo unavailable)"
}

# A module that never mentions Flink needs no fresh TaskManager.
uses_flink() {
  grep -q -i -E "flink|jobmanager|taskmanager" "$1"
}

status=0
index=-1
for module in "${MODULES[@]}"; do
  index=$((index + 1))
  if [ $((index % SHARDS)) -ne "$SHARD" ]; then
    continue
  fi
  if [ -n "$DRY_RUN" ]; then
    echo "$module"
    continue
  fi
  name="$(basename "$module" .py)"
  if uses_flink "$module"; then
    echo "::group::Fresh TaskManager for $name"
    docker compose restart taskmanager
    wait_for_slots || { echo "::endgroup::"; status=1; continue; }
    echo "::endgroup::"
  else
    echo "No Flink in $name, the TaskManager is not restarted"
  fi

  python -m pytest -v -ra -m integration "$module" \
    --durations=5 --junitxml="reports/${name}.xml" || status=1

  log_taskmanager_metaspace
done

exit "$status"