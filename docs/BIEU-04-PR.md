## Task

- BIEU-04 (#10); BIEU-05 (#11) recovery tests and measurements
- Target: `develop`; source: `feature/BIEU-04-worker-failure-recovery`
- Based on `b60fa15`, with Java 21 baseline restored upstream.

## Why

A worker could disappear while owning a running task and leave that task stuck
forever. Leader dispatch now conditionally requeues unfinished tasks when their
worker is unavailable, allowing normal dispatch to assign another attempt.

## What changed

- Immutable unfinished-task selection and recovery before each dispatch cycle.
- Atomic leader/worker-health checks around existing conditional repository requeue.
- Existing retry limits and stale-result protections reused.
- Deterministic recovery tests plus real worker kill/restart integration tests.
- CSV latency measurements and a WSL verification helper.

## How to test

```bash
mvn clean verify
# WSL workaround for Windows target locks:
bash scripts/verify-worker-recovery.sh
```

Full Java 21 verification passed on 2026-10-28, including four worker process
integration tests, and PR head CI is green. Sample recovery measurements and
limitations are in `BIEU-04.md`. `docker compose config --quiet` passed.
Full three-scheduler Compose runtime recovery remains unverified and deferred to
NAM-06 integration. The previous Windows/WSL host attempt encountered Docker
Desktop HTTP 500 on engine `_ping`/container APIs; no runtime success is claimed.

## Acceptance criteria (from TEAM_PLAN.md)

- [x] Kill worker during a running task; same logical task completes elsewhere.
- [x] Restart/re-registration and execution after restart verified.
- [x] Detection/reassignment/completion measurements recorded and explained.
- [x] No Protobuf, baseline Java version or Compose topology change.
- [x] Documentation and tests updated; generated targets excluded.
- [x] GitHub Issue #10/#11 acceptance criteria reconciled with this implementation.
- [x] CI green, including deterministic and real-process recovery tests.
- [ ] Teammate review pending.

Full three-scheduler Compose runtime recovery and automatic worker leader routing
are deferred to NAM-06 integration, not unmet BIEU-04/05 functional acceptance
criteria. The Issue #10/#11 acceptance behavior is covered by the tests above.

Worker leader routing, incarnation fencing and replicated leader recovery remain
outside this change. No merge or push to `develop` is part of this implementation.
