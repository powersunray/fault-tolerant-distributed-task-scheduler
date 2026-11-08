# BIEU-06: Worker Architecture, Failure Detection, and Recovery

**Draft status:** first report draft, prepared from the implemented behavior and recorded test evidence.  
**Project:** Fault-Tolerant Distributed Task Scheduler  
**Authoring area:** worker subsystem and worker-failure experiments

**Task:** [BIEU-06 / Issue #12](https://github.com/powersunray/fault-tolerant-distributed-task-scheduler/issues/12)  
**Implementation baseline reviewed:** `74e75b7` on `develop`

## Summary

The system separates scheduler coordination from task execution. Three scheduler
processes elect a leader and replicate task state; a separate worker pool registers
with the elected leader, executes assigned work, sends heartbeats, and reports
results. When the leader suspects a worker is unavailable, it can requeue that
worker's unchanged unfinished tasks. Normal dispatch then assigns a later attempt
to a healthy worker. Attempt and worker checks prevent a delayed old result from
overwriting current logical task state.

The implementation demonstrates worker failure detection, reassignment, restart,
and interaction with leader failover. The experiments show that recovery completes
in the tested configurations. Their timings are observations from small samples,
not service guarantees. Execution remains at-least-once: physical work may happen
more than once, while the scheduler rejects stale logical results.

## Worker architecture

The worker is an independent process, not part of a scheduler node. At startup it
opens its assignment server and registers its worker ID and advertised address.
Workers execute bounded `SLEEP`, `FIBONACCI`, and `PRIME_COUNT` tasks on a bounded
execution pool. Acceptance of an assignment means that it was queued; it does not
mean the task has completed.

The scheduler majority-commits a task as `ASSIGNED` with a positive attempt and
worker ID before delivering the assignment. Before computation, the worker reports task
start; the scheduler validates task ID, worker ID, and attempt before changing the
state to `RUNNING`. After computation the worker reports a terminal result. The
scheduler applies that result only to the current `RUNNING` attempt owned by that
worker. Unknown, premature, stale, wrong-worker, and duplicate results are rejected.

In the integrated system, workers use the shared leader-aware scheduler client for
registration, heartbeats, and result reports. They follow leader hints and retry
across configured scheduler endpoints. A replacement leader therefore receives
worker re-registration and reports through the same routing path. The worker
registry itself is local to each scheduler and is reconstructed as workers register.

## Failure detection

The scheduler measures time since it received the last accepted registration or
heartbeat, using its own monotonic receipt time. It does not rely on synchronized
worker clocks. With the default thresholds, a worker is `HEALTHY` for less than
1,500 ms without contact, `SUSPECTED` from 1,500 ms, and `UNAVAILABLE` from
3,000 ms. A later heartbeat or registration restores `HEALTHY`. The worker sends
heartbeats with a default fixed delay of 500 ms after the preceding heartbeat
call finishes, independently of task execution and result reporting. RPC latency
therefore contributes to the interval between received heartbeats.

These states describe the scheduler's belief. A timeout is evidence of suspected
failure, not proof that the worker process is physically dead. A live worker can
also continue sending heartbeats while a particular task is stalled, so heartbeat
liveness does not establish task progress.

## Reassignment and result safety

Before each dispatch cycle selects pending work, the leader examines snapshots of
`ASSIGNED` and `RUNNING` tasks. It checks that it is still the leader, confirms the
owner is currently `UNAVAILABLE`, and conditionally requeues the unchanged task.
The conditional repository operation prevents an old recovery observation from
overwriting a task that has since completed, advanced, or been reassigned.
`SUSPECTED` or missing workers are skipped. The requeue clears ownership while
retaining the consumed attempt; a later assignment consumes the next attempt.

With the default `MAX_TASK_ATTEMPTS=3`, including the initial assignment, the
dispatcher fails an exhausted pending task without sending another assignment.
Otherwise it commits the new assignment before delivery. A delayed result from an
older attempt is rejected by the task ID, worker ID, attempt, and state checks.
This protects the logical task record, but cannot undo side effects already
performed by duplicate physical executions.

The same recovery logic handles scheduler leadership changes. A new leader waits a
grace period for surviving workers to re-register. It can preserve work when the
known worker continues and reports the current attempt; inherited assignments or
running tasks whose owner cannot be confirmed are eligible for recovery after the
grace period. Worker RPCs route to the elected, ready leader; task mutations
commit through the replicated task log. The grace duration is
`WORKER_FAILURE_TIMEOUT_MS` (3,000 ms by default).

## Experiments and results

Three evidence sets are reported separately because they use different fixtures,
timing settings, and observation methods. Durations start at the kill request and
end when the test observes the stated condition. Polling, process startup, RPC
routing, and host scheduling can contribute to the measured time.

### BIEU-05 worker kill and restart test

On 2026-10-28, a packaged-process integration scenario ran under Ubuntu WSL,
OpenJDK 21.0.12.1, and Maven 3.9.9. Worker A ran `SLEEP 4000` and was forcibly
killed after the task reached `RUNNING`. The test observed the task requeued while
no replacement existed, started worker B, verified attempt 2 completed on B, and
checked that A's delayed attempt-1 result was rejected. It then restarted A with
the same ID on a new port and verified a subsequent Fibonacci task ran after B
stopped. Settings were 100 ms heartbeat, 800 ms suspicion timeout, 1,600 ms
unavailable timeout, and 25 ms dispatch interval.

| Observed interval from worker kill | Run 1 | Run 2 |
|---|---:|---:|
| Detection | 1,616 ms | 1,571 ms |
| Requeue | 1,643 ms | 1,592 ms |
| Attempt 2 reaches `RUNNING` | 2,822 ms | 2,878 ms |
| Task completion | 6,849 ms | 6,925 ms |

The two runs demonstrate the recovery path and a similar observed time on that
machine. Detection and state changes were sampled by 20 ms polling, so these values
are not exact internal transition times. Replacement-worker startup is included in
the attempt-2 observation. These results are a two-run sample, not an average or
latency guarantee. The deterministic recovery tests also cover timeout boundaries,
missing and renewed workers, leader gating, terminal tasks, and retry exhaustion.

### Integrated packaged-process tests

The later NAM-06 process scenarios exercised three scheduler JVMs and three worker
JVMs over loopback gRPC on macOS Apple Silicon, Java 21.0.11, and Maven 3.9.9.
The worker-failure fixture used a 4,000 ms failure timeout,
50 ms dispatch interval, and a 5,000 ms sleep task. Three consecutive focused runs
of the full-system and combined leader/worker-failure scenarios passed.

| Worker-failure observation | Run 1 | Run 2 | Run 3 | Median |
|---|---:|---:|---:|---:|
| Kill to committed requeue | 4,063 ms | 3,963 ms | 4,073 ms | 4,063 ms |
| Kill to attempt 2 `RUNNING` | 4,068 ms | 3,967 ms | 4,077 ms | 4,068 ms |
| Kill to completion | 9,085 ms | 8,979 ms | 9,072 ms | 9,072 ms |

The combined scenario killed the leader and task-owning worker before either could
reattach. The replacement leader committed recovery, another worker completed
attempt 2, and the test rejected a replay of attempt 1. The three-run values are
process-test observations for this fixture; they should not be pooled with the
BIEU-05 or Docker timings.

### Docker Compose demonstration

Final engineering verification built and started isolated six-container Compose
stacks. In the worker-failure demo, the leader was node-3; worker-1 was killed,
worker-3 completed the task on attempt 2, and the result was `Slept 15000 ms`.
For this one run, kill-to-requeue was 3,226 ms, kill-to-attempt-2-running was
4,316 ms, and kill-to-completion was 18,999 ms. The run used default Compose
timings and a 15,000 ms sleep payload. It is a successful end-to-end observation,
not a repeatable timing distribution.

The separate leader-failure demo also passed: node-2 was replaced by node-3, and
the surviving worker kept its process ID and completed the original attempt. This
shows leader routing and worker re-registration working together; it is distinct
from worker-crash reassignment.

## Limitations and conclusion

Worker registry, task execution state, scheduler terms, and replicated log are in
memory. A simultaneous loss of a majority can lose scheduler state. Worker IDs do
not have incarnation fencing, so a restarted process using the same ID can obscure
work lost by its prior incarnation. Timeouts and ambiguous RPC delivery can cause
duplicate execution. Attempt validation suppresses stale logical results but does
not provide exactly-once execution for arbitrary side effects.

The tests and Compose demonstrations support the conclusion that the implemented
system detects an unavailable worker, conditionally requeues unfinished work, and
completes a later attempt on another worker in the tested scenarios. Evidence
includes deterministic state tests, real-process recovery tests, integrated
leader/worker-failure tests, and one final Compose worker-failure run. Larger
samples, sustained load, and simultaneous majority loss were not evaluated here.

## Draft verification (2026-11-08)

The full Java 21 Maven reactor passed `mvn -B -ntp clean verify` through
`bash scripts/verify-worker-recovery.sh` in Ubuntu WSL. All modules succeeded;
the worker Failsafe suite ran seven process integration tests with zero failures,
errors, or skips. The full-system scenario verified worker reassignment to
attempt 2, stale-result rejection, surviving-worker leader failover, follower
catch-up, and rejection without a majority. The combined-failure scenario passed.

This fresh run also observed 1,574 ms from worker kill to detection, 1,596 ms to
requeue, 3,154 ms to attempt 2 running, and 7,200 ms to completion in the isolated
`WorkerRecoveryProcessIT`. These are one additional WSL process observation;
the historical datasets above retain their original environments and sample sizes.
Docker demonstrations were not repeated for this documentation change.

## Source material

- [BIEU-02: execution and result reporting](BIEU-02.md)
- [BIEU-03: worker heartbeat and liveness](BIEU-03.md)
- [BIEU-04/05: worker recovery and measurements](BIEU-04.md)
- [NAM-06 integration and demonstration runbook](NAM-06.md)
- [Architecture](ARCHITECTURE.md)
