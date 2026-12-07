# Spec upgrade: version 2 beside version 1

A new version of a feature spec runs next to the old one, the feature service is restarted with both,
and the old version leaves through its online TTL. A second scenario takes version 2 away
again, the rollback.

## Setup

- Script: `scripts/drill_spec_upgrade.py`. It writes a drill feature `drill_upgrade_play_count` in two
  versions: window 1 minute, slide 10 seconds, online TTL 2 minutes, `lateness.allowed` 10 s in
  version 1 and 20 s in version 2.
- One generic Flink job and one materializer per version, each with its own topics. The feature
  service is an own process on port 18081 with the specs in a temporary directory, not the Compose
  container.
- 5 events per second for 4 users, 20 lookups per second without a version, and one probe per second
  with an explicit version 1 and an explicit version 2.
- The steps: version 1 serves, version 2 starts and fills Redis for 10 seconds while the service
  does not know it, the service restarts with both specs, version 1 is stopped and expires.

## Result

Run `2ee2b69c`. The first run of the same setup gave the same gap and error count and an expiry of
110.1 s; one check failed there because the script measured too late, which is fixed.

| Step | Time in the run | Measured |
|---|---|---|
| Version 1 serves | 21.5 s | status `ok` |
| Version 2 starts, keys in Redis | 36.5 s, 46.9 s | version 2 `422` for explicit requests, requests without a version still answered by version 1 |
| Service restart | 56.9 s to 57.6 s | ready after 0.7 s, longest gap without an answer 0.45 s, 8 of 3594 requests failed |
| First answer of version 2 without a version | 57.4 s | afterwards only version 2 |
| Version 1 stopped | 73.4 s | explicit version 1 `ok` until the TTL ends |
| Version 1 expired | 185.4 s | 111.9 s after the stop, status `missing`, no value |

All nine checks passed. Version 2 stayed `ok` after the switch.

## Rollback

The second scenario of the same script (`--rollback`) replaces the last step. Version 2 already
serves requests without a version. The script then removes the spec file of version 2 from the
specs directory, restarts the service process (the rollback) and stops version 2, its job and its
materializer. With `--retired-for 30` version 1 is stopped 30 seconds before the rollback.

| Run | Version 1 | Rollback begins | First answer of version 1 | Longest gap | Failed requests | Status of version 1 |
|---|---|---|---|---|---|---|
| `02b64652` | running | 66.8 s | 67.3 s | 0.4 s | 7 | `ok` |
| `53896b71` | running | 75.2 s | 75.7 s | 0.4 s | 7 | `ok` |
| `f19ed398` | stopped at 74.8 s | 104.8 s | 105.4 s | 0.5 s | 9 | `ok` |

All checks passed: seven in the first two runs and five in the third, which does not require the
status of version 1 to be `ok`.

- Before the rollback, requests without a version were answered by version 2 only, and after it by
  version 1 only.
- An explicit request for version 2 was refused with `422` after the restart, also after the job of
  version 2 had been stopped.
- No entry was a `backend_error` after the rollback.
- With version 1 stopped 30 s earlier, its answers stayed `ok` for the rest of the run, about 60 s
  after the stop.

## What it shows

- Version is part of the Redis key and the topic, so two versions of one spec do not collide.
- The service reads its specs once at start. The switch is a restart, and a request without a version
  then gets the highest loaded version.
- An explicit request for a version the service does not know is refused with `422`, not answered
  with a value of another version.
- After the TTL the old version answers `missing` with no value, not a zero.

## What it does not show

- The restart is a process restart of about 0.7 s. A container restart takes longer and was not
  measured.
- The TTL is shortened to 2 minutes and the window to 1 minute. With the real spec
  `user_play_count_1h` (window 1 hour, TTL 2 hours) the old keys stay for up to 2 hours after the
  stop.
- One service instance, one Redis, 4 users. With several instances, a rolling restart may show both
  versions to clients without a version for a short time. That follows from the code and is not
  measured.
- The 8 failed requests are not split by phase. They match 20 requests per second over 0.4 s, which
  is the restart.
- The expiry of 112 s is below the TTL of 120 s. That fits a last write of version 1 about 8 to 10 s
  before the stop. It is a derivation, not a measurement.
- No Cassandra backend.
- The rollback restarts a process, about 0.7 s as in the upgrade. A container restart was not
  measured. One service instance, one Redis, 4 users, 20 lookups per second.
- The failed requests of the rollback are counted from its start to the first answer of version 1.
  They match 20 requests per second over about 0.4 s, which is the restart.
- Version 1 was observed for about 60 s after its stop, the TTL is 2 minutes. The `freshness_slo`
  of the drill spec is 5 minutes, longer than the TTL, so an entry cannot become `stale`
  inside the TTL here. With the real spec `user_play_count_1h` that is not measured.
- A rollback after the TTL, with version 1 fed again, is not drilled.
