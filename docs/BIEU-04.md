# BIEU-04 / BIEU-05: worker failure recovery

## Behavior

The existing dispatcher scans `ASSIGNED` and `RUNNING` snapshots before selecting
pending tasks. For each snapshot it checks local leader authority, rechecks that
the worker is currently `UNAVAILABLE`, and calls `requeueForRetry`. The repository
compares the entire snapshot atomically, so completion, progress or reassignment
since selection prevents stale recovery. A later cycle can reconsider progressed
but still unfinished tasks. Recovery logs `TASK_REQUEUED` with task/worker/attempt.

Lock order is coordination -> registry -> repository; no RPC runs under these
locks. The registry lock serializes the health check/requeue against heartbeats
and registration. Missing worker entries and merely `SUSPECTED` workers are skipped.
Follower/candidate dispatchers cannot recover tasks. The existing dispatcher
lifecycle owns recovery; no new thread, configuration or Protobuf field is needed.

Requeue clears ownership and retains the consumed attempt. The normal bounded
claim increments it once; `MAX_TASK_ATTEMPTS` (default 3, including the initial
assignment) applies. Exhausted tasks become `FAILED` even without healthy workers.
Other recovered tasks stay `PENDING` until a healthy worker is available.

Recovery scans use `DISPATCH_INTERVAL_MS` (default 250). Detection still uses
`WORKER_SUSPECT_TIMEOUT_MS` / `WORKER_FAILURE_TIMEOUT_MS` (defaults 1500/3000).
Each bounded assignment RPC and the rest of a dispatch cycle can delay recovery;
the scan interval is not a strict upper latency guarantee.

## Automated verification and BIEU-05 measurements

Run with Java 21:

```bash
mvn clean verify
```

If Windows/IDE locks prevent cleaning generated files, run from WSL:

```bash
bash scripts/verify-worker-recovery.sh
```

The script copies source (excluding generated targets and Git metadata) into a
fresh temporary Linux directory and runs the same full verification. The directory
is retained and printed for inspecting reports. It does not replace the baseline
JDK or change repository build configuration.

`WorkerRecoveryTest` deterministically covers timeout boundaries, assigned/running
tasks, no replacement, exhaustion, terminal tasks, missing workers, renewal and
leader gating. Existing NAM-04 tests cover stale snapshots and concurrent reports.
`WorkerRecoveryProcessIT` starts actual shaded worker JARs over loopback gRPC:

1. Worker A receives a `SLEEP 4000` task; wait until `RUNNING`, then forcibly kill A.
2. Observe unavailability and `PENDING` while no replacement worker exists.
3. Start B; verify the same task runs at attempt 2, rejects A's attempt-1 result,
   and completes on B through the client status RPC.
4. Restart A with the same ID and a new port; check registry uniqueness, stop B,
   and verify a new Fibonacci task executes successfully on A.

The test writes `worker/target/worker-recovery-metrics.csv`. All timestamps use
`System.nanoTime`; values are elapsed milliseconds from issuing the forced kill.
Detection, requeue, running and completion are observed with 20 ms polling, not
exact transition timestamps. Registry reads also refresh liveness. Replacement
startup is deliberately included in time-to-attempt-2. Restart startup is verified
but not included in the original task's completion measurement.

Observed run on 2026-10-28, Ubuntu WSL, OpenJDK 21.0.12.1, Maven 3.9.9:

| Kill to detection | Kill to requeue | Kill to attempt 2 running | Kill to completion |
|---:|---:|---:|---:|
| 1616 ms | 1643 ms | 2822 ms | 6849 ms |
| 1571 ms | 1592 ms | 2878 ms | 6925 ms |

Test settings: suspect 800 ms, unavailable 1600 ms, worker heartbeat 100 ms,
dispatcher 25 ms. Both the initial full verification and the targeted repeat
passed. These are two individual observations, not averages or SLAs.

## Scope and limitations

**Historical BIEU-04/05 Docker notes:** The next paragraph records the pre-NAM-06
verification gap and single-endpoint setup. For current `SCHEDULER_ADDRESSES`
configuration and the successful final Docker demos, use the [NAM-06 runbook](NAM-06.md).

Full three-scheduler Docker Compose runtime recovery remains unverified and is
deferred to NAM-06 integration. The previous host verification attempt encountered
Docker Desktop HTTP 500 responses from its engine APIs.
For the deferred Compose verification, build the Java 21 JARs and
images, start three schedulers, identify the leader, and configure the workers'
`SCHEDULER_HOST` to that scheduler before starting them. Submit a long task, wait
for `RUNNING`, kill its worker, and check `TASK_REQUEUED` and attempt-2 completion.
Restart that worker and verify registration plus execution of a new task. Do not
interpret client leader failover as replicated task recovery.

- Timeout indicates suspected failure. At-least-once execution can duplicate work;
  task/attempt/worker guards protect logical results, not arbitrary side effects.
- The process test fixes one in-process scheduler as leader to isolate worker
  recovery. It does not establish three-node leader-failover correctness.
- Workers still report to one configured scheduler. In Compose, ensure that this
  is the elected leader; automatic worker leader routing remains NAM-06 integration work.
- State is process-local; leader failure loses task/registry state until HUY-04/05.
- Worker IDs have no incarnation fencing. Restart/re-registration before recovery
  can restore health while hiding execution lost by the previous incarnation.
  Heartbeats also cannot detect a hung task in an otherwise live worker.

CI has passed, including deterministic `WorkerRecoveryTest` and real-process
`WorkerRecoveryProcessIT` scenarios covering GitHub Issue #10/#11 acceptance criteria.
Docker Compose configuration validation has passed. Full three-scheduler Compose
runtime recovery remains unverified and deferred to NAM-06; it is not an unmet
BIEU-04/05 functional acceptance criterion or a blocker for their merge.
