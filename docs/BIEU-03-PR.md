# [BIEU-03] Track worker liveness with periodic heartbeat and timeouts

## Task

- Closes #9; target `develop`.
- Depends on BIEU-01; branch also includes BIEU-02 for worker lifecycle integration.
  Review/merge BIEU-01, then BIEU-02, then this PR. Do not merge these dependencies implicitly.

## Why and changes

Registered workers previously remained eligible indefinitely after disappearing.
Workers now send independent periodic heartbeats with RPC deadlines; the scheduler
records receipt time and expires them through `HEALTHY`, `SUSPECTED`, and `UNAVAILABLE`.
The dispatcher registry only lists currently healthy workers. Re-registration and
new heartbeats restore health without duplicate entries.

Monotonic scheduler time drives expiry, independently from worker timestamps and
wall-clock adjustments. `lastSeenAt` is available for inspection. A background
monitor and registry reads refresh liveness. Unknown-ID heartbeat responses trigger
bounded re-registration. Long tasks and result retries do not block heartbeat.

## Shared contract / configuration

- No additional Protobuf changes beyond the included BIEU-02 dependency.
- Existing registry methods remain; worker snapshots add `lastSeenAt`.
- Worker heartbeat interval/deadline and scheduler suspicion/failure/check intervals
  are configurable. Defaults retain the existing Compose topology and addresses.
- No task requeue/reassignment, leader election, or replication added.

## Verification

- [x] Java 25 `mvn clean verify`: 202 unit/RPC tests and 3 packaged-process integration tests passed on 2026-10-23.
- [x] Exact timeout boundaries, heartbeat recovery, re-registration, unknown worker,
  timestamp handling, config validation, and RPC error/deadline behavior tested.
- [x] Actual worker JAR remains healthy during a task longer than the failure timeout.
- [x] Killing one of two worker processes marks it unavailable; the other worker
  and scheduler continue serving. Restart restores health with no duplicate entry.
- [x] Documentation updated; no generated output or new code comments included.
- [ ] CI and teammate review.
- [ ] Docker runtime verification remains subject to the host engine being available.

The verification build used a temporary WSL filesystem copy with Temurin 25.0.5 to avoid
Windows build-file locks. Detection means suspected failure, not proof of a crash.
Heartbeat does not measure task progress. BIEU-04 still owns task recovery.

## Integration update (2026-10-23)

- Integrated develop at `244d5cc` (HUY-01/02 and NAM-03), preserving election,
  worker result reporting, liveness monitoring, and dispatcher shutdown.
- Updated packaged-worker tests for the coordination-aware client service.
- Completed the existing Java 25 migration in Maven, CI, Dockerfiles, and docs.
  All modules now compile for Java 25; Docker runtime validation is still pending.
- Registration process check passes startup retries, three registered workers,
  and replacement-address registration without duplicate entries.
- `docker compose config --quiet` and `git diff --check` pass.
- Docker Desktop engine returns HTTP 500, so no container runtime success is claimed.
- BIEU-04 / #10 remains dependent on NAM-04 / #4 (retry-limit policy), which has
  no implementation PR as of this check. Existing attempt guards are useful but
  do not complete that dependency. BIEU-02 PR #27 must still be reviewed/merged
  before this PR; BIEU-01 PR #26 is already merged.