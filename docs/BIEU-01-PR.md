# [BIEU-01] Register workers and expose a shared scheduler worker registry

## Task

- Task ID / Issue: BIEU-01 / Closes #7
- Target branch: `develop`

## Why

Workers previously only acknowledged assignments, leaving NAM-03 with no registry
from which to select destinations. Workers now register their configured identity
and advertised address so the dispatcher can discover eligible workers.

## What changed

- Thread-safe registry, immutable worker records, deterministic listings, and atomic
  duplicate-ID address replacement.
- `RegisterWorker` implementation with validation and shared server-side registry.
- Worker environment configuration, per-call deadlines, transient retries, and shutdown.
- Compose advertises service hostnames; worker JAR merges gRPC provider metadata.
- Tests and a repeatable packaged-process check; configuration/integration documentation.

NAM-03 should inject the `WorkerRegistry` created in `SchedulerServer` into the
dispatcher and use `listHealthyWorkers()` with each record's `host()`/`port()`.
Health currently means registered; heartbeat-based liveness remains BIEU-03 work.
Execution, recovery, and leader-aware registration remain separate tasks.

## How to test

```bash
mvn clean verify
python3 scripts/verify-worker-registration.py
docker compose config --quiet
```

Verified on 2026-10-17: Java 21 Maven clean verification passed all 77 tests
(11 added here). The packaged-process check passed three-worker startup retries,
registration with correct addresses/status, and restart with address replacement.
Compose configuration validation passed.

The build ran from a temporary WSL filesystem copy because Windows-hosted generated
files could not be cleaned from WSL. Docker image build/runtime verification remains
blocked by Docker Desktop's engine returning HTTP 500 / no route to host. The process
check uses the actual shaded JARs outside Docker. CI and teammate review are pending.

## Acceptance criteria

- [x] Scheduler lists three registered workers with current addresses/status.
- [x] Duplicate registration preserves one logical entry and updates the address.

## Shared contract / configuration impact

- [x] No Protobuf/gRPC contract change.
- [x] Shared configuration changed: Compose supplies `WORKER_HOST` and
  `SCHEDULER_HOST` for each worker. Existing ports, IDs, and topology are preserved.
- Root Maven configuration is unchanged.

## Documentation

- [x] Updated current status, architecture, and onboarding.
- [x] Added `docs/BIEU-01.md` with configuration, registry API, and limitations.

## Final checklist

- [x] Branch created from fetched `develop` at `260250d`.
- [x] Java 21 `mvn clean verify` passes.
- [x] Relevant tests added.
- [x] Generated `target/` files excluded from the change.
- [x] No unrelated refactoring or new code comments.
- [ ] Docker runtime scenario passes.
- [ ] CI is green.
- [ ] Teammate review completed.
