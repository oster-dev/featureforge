# Runbook: go back from version 2 of a feature spec to version 1

No alert of its own. Use it after a [spec upgrade](../drills/spec-upgrade.md) when version 2 returns
wrong values or its job fails, and version 1 should serve again.

## Status of this runbook

The rollback itself has not been drilled. The drill covers the upgrade and the expiry of version 1,
and its last line says that a rollback (removing version 2 and restarting) is not covered. The steps
below follow from what the drill measured. Each part says which is which.

## What the drill measured

- The version is part of the Redis key and of the topic, so two versions of one spec do not collide.
- The service reads its specs once at start. A request without a version gets the highest loaded
  version.
- An explicit request for a version the service does not know gets `422`.
- After the online TTL the old version answers `missing`, with no value.
- A restart of the service process took 0.7 s, and 8 of 3,594 requests failed in that time.

## Can you go back

| State of version 1 | What follows |
|---|---|
| Its job and its materializer still run | Its keys are fresh. A rollback is possible (derived) |
| Stopped, TTL not over | Explicit requests for version 1 stay `ok` until the TTL ends. In the drill that was 111.9 s after the stop with a TTL of 2 minutes. The values age |
| TTL over | `missing`, no value. Version 1 must be fed again. How is not drilled |

With the real spec `user_play_count_1h` the TTL is 2 hours.

## What to do (derived, not drilled)

1. Send a lookup with the explicit version 1 and read the `status` of the entries. Continue only if
   they are `ok`.
2. Remove the file of version 2 from `feature_repo/specs`. A revert of the commit that added it keeps
   the repository and the running service the same. The directory is mounted read-only at
   `/app/specs` in the feature service.
3. Restart the service: `docker compose restart feature-service`. The specs are read at start, so a
   restart is enough. A container restart was not measured.
4. Send a lookup without a version. The `version` of the entries must be 1. An explicit request for
   version 2 must answer `422`.
5. Stop the job and the materializer of version 2. Its keys expire by their TTL, and nothing reads
   them any more.

## Not known

- How long a container restart takes, and what a rollback does under load.
- What a rolling restart with several service instances shows to clients without a version. It
  follows from the code that both versions can appear for a short time. It is not measured.
- How to feed version 1 again after its TTL, and whether its topics still hold the events for it.
- The Cassandra backend.

## What not to do

Do not stop version 1 before version 2 is accepted. After the TTL a rollback needs a new feed. Do
not edit or delete keys in Redis by hand.

## See also

- [spec-upgrade drill](../drills/spec-upgrade.md)
- [feature-service-backend-errors](feature-service-backend-errors.md)
