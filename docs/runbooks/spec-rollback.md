# Runbook: go back from version 2 of a feature spec to version 1

No alert of its own. Use it after a spec upgrade when version 2 returns wrong values or its job
fails, and version 1 should serve again.

## Status of this runbook

The rollback is drilled in the second scenario of the
[spec upgrade drill](../drills/spec-upgrade.md#rollback): three runs on one laptop, with a service
process instead of the Compose container. What the drill did not cover is listed under Not known.

## What the drills measured

- The version is part of the Redis key and of the topic, so two versions of one spec do not collide.
- The service reads its specs once at start. A request without a version gets the highest loaded
  version.
- An explicit request for a version the service does not know gets `422`.
- After the online TTL the old version answers `missing`, with no value.
- Rollback: the longest gap without an answer was 0.4 to 0.5 s, 7 to 9 requests failed, and the
  first answer of version 1 came 0.5 to 0.6 s after the rollback began.
- After the rollback, requests without a version were answered by version 1 only, and an explicit
  request for version 2 got `422`.

## Can you go back

| State of version 1 | What follows |
|---|---|
| Its job and its materializer still run | Drilled twice: its answers are `ok` right after the restart |
| Stopped 30 s before the rollback | Drilled once: the answers stayed `ok` for the rest of the run, about 60 s after the stop |
| Stopped longer, TTL not over | Not drilled. Whether `stale` shows depends on the `freshness_slo` of the spec. In the drill it is 5 minutes and the TTL is 2 minutes, so `stale` could not show there |
| TTL over | `missing`, no value (measured in the upgrade, 111.9 s after the stop). Version 1 must be fed again. Not drilled |

With the real spec `user_play_count_1h` the TTL is 2 hours.

## What to do

These steps are the sequence of the drill, except that the drill restarts a process and not the
container.

1. Send a lookup with the explicit version 1 and read the `status` of the entries. Continue only if
   they are `ok`.
2. Remove the file of version 2 from `feature_repo/specs`. A revert of the commit that added it keeps
   the repository and the running service the same. The directory is mounted read-only at
   `/app/specs` in the feature service.
3. Restart the service: `docker compose restart feature-service`. The specs are read at start, so a
   restart is enough. A process restart took 0.7 s in the drill, a container restart was not
   measured.
4. Send a lookup without a version. The `version` of the entries must be 1. An explicit request for
   version 2 must answer `422`.
5. Stop the job and the materializer of version 2. Its keys expire by their TTL, and nothing reads
   them any more.

## Not known

- How long a container restart takes, and what a rollback does under high load. The drill ran with
  20 lookups per second.
- What a rolling restart with several service instances shows to clients without a version. It
  follows from the code that both versions can appear for a short time. It is not measured.
- Whether version 1 shows `stale` between a stop of a minute or more and the end of the TTL.
- How to feed version 1 again after its TTL, and whether its topics still hold the events for it.
- The Cassandra backend.

## What not to do

Do not stop version 1 before version 2 is accepted. After the TTL a rollback needs a new feed. Do
not edit or delete keys in Redis by hand.

## See also

- [spec upgrade drill](../drills/spec-upgrade.md)
- [feature-service-backend-errors](feature-service-backend-errors.md)
