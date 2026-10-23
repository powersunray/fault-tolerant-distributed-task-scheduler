# [BIEU-02] Execute worker tasks and report guarded task results

## Task

- Closes #8; target `develop`.
- Depends on BIEU-01 / PR #26. This branch includes that dependency until it merges.

## Why and changes

Assigned tasks now run asynchronously in a bounded worker pool. Workers report
`RUNNING` before executing `SLEEP`, `FIBONACCI`, or `PRIME_COUNT`, then report success
or failure. The shared scheduler repository atomically checks worker ownership,
attempt, and lifecycle before applying results. Query responses expose terminal
output/diagnostics. Retry delivery does not recompute completed work.

## Shared contract and integration

- Additive `ReportTaskStarted` RPC and `Task.result = 6`; no field numbers reused.
- Regenerate common classes for all modules. New workers need the new scheduler RPC;
  old clients may ignore the additional output field. Team protocol review required.
- NAM-03 must record `ASSIGNED` before calling `AssignTask`, supplying the owner and
  positive attempt. No dispatcher or task-recovery policy is added here.
- Worker-only execution/queue/report settings are documented in `docs/BIEU-02.md`.

## Verification

- [x] Java 21 `mvn clean verify`: 84 unit/RPC tests plus 1 packaged-worker integration test passed.
- [x] Actual worker JAR registers, executes all three task types, exposes `RUNNING`,
  and returns queryable success and failure output.
- [x] Queue limits, active duplicate suppression, current-attempt/owner guards,
  concurrent duplicate results, RPC retry, payload bounds, and interruption tested.
- [x] Documentation updated; generated build output excluded.
- [ ] CI and teammate/protocol review.
- [ ] Docker runtime verification: host Docker engine was unavailable; packaged
  Java processes were tested in a temporary Java 21 WSL build instead.

Known limits: process-local state, no leader authorization/replication, no durable
result outbox, no failover discovery. NAM-04/BIEU-04 still own retry policy/recovery.
