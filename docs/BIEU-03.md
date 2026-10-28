# BIEU-03: worker heartbeat and liveness

Issue #9. Builds on BIEU-01 registration; this branch also contains BIEU-02 to
integrate heartbeat with the executable worker lifecycle. Merge/review in order.

## Behavior

After registration, each worker starts an independent heartbeat thread. Long tasks,
queue backpressure, and result-report retries do not block this thread. Each RPC
has a deadline; errors are logged and the next scheduled heartbeat is still sent.
When the scheduler returns `accepted=false` for an unknown ID, the worker attempts
one bounded re-registration and retries through subsequent heartbeat ticks.

The scheduler uses its own monotonic receipt time for liveness. The worker-provided
`timestamp_ms` is diagnostic input only and cannot extend the timeout. `lastSeenAt`
in each immutable worker snapshot records the scheduler's wall-clock receipt time
for inspection. Clock synchronization between machines is not required.

State is based on time since the latest accepted registration/heartbeat:

- below the suspicion threshold: `HEALTHY`;
- at/above suspicion but below failure threshold: `SUSPECTED`;
- at/above failure threshold: `UNAVAILABLE`.

A heartbeat or re-registration restores `HEALTHY`. Unknown heartbeats do not create
registry entries. Re-registration updates the address of the same ID. A background
monitor refreshes states; registry reads also refresh before returning snapshots,
so `listHealthyWorkers()` excludes expired workers even if the monitor is delayed.
State changes are logged without claiming proof of physical failure.

## Configuration

| Process | Variable | Default (ms) |
|---|---|---|
| Worker | `WORKER_HEARTBEAT_INTERVAL_MS` | 500 |
| Worker | `WORKER_HEARTBEAT_TIMEOUT_MS` | 500 |
| Scheduler | `WORKER_SUSPECT_TIMEOUT_MS` | 1500 |
| Scheduler | `WORKER_FAILURE_TIMEOUT_MS` | 3000 |
| Scheduler | `WORKER_LIVENESS_CHECK_MS` | 250 |

Heartbeat scheduling uses fixed delay after the previous call finishes. Allow room
for both the interval and RPC latency when choosing scheduler thresholds. Enforce
`0 < check interval <= suspect timeout < failure timeout <= 1 day`. Worker values
must also be positive and at most one day. Set variables in the process environment
or a Compose override's `environment` section. Existing Compose defaults work unchanged.

## Verification and boundaries

Run Java 21 `mvn clean verify`. Unit/RPC tests cover exact timeout boundaries,
re-registration, unknown IDs, invalid configuration, receiver-side timestamps,
RPC failures and deadlines. Failsafe starts actual worker JAR processes, verifies
heartbeat during a task longer than the failure timeout, kills one of two workers,
checks that the remaining worker and scheduler stay available, and restarts the
killed worker without duplicating its entry.

Manual Compose scenario: start the stack, stop worker-1, inspect scheduler liveness
logs, verify worker-2/3 remain healthy, then start worker-1 again. Detection is timeout
based suspicion. BIEU-04 now uses this liveness state to requeue unfinished tasks. A recent
heartbeat does not prove that an individual task or executor is making progress.
Leader-authorized worker RPCs and replication are still absent. Heartbeat re-registration
restores the worker registry after scheduler restart, not lost in-memory task state.
Worker IDs must remain unique across processes; incarnation fencing is not implemented.
