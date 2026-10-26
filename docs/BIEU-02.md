# BIEU-02: execution and result reporting

Issue #8. Depends on BIEU-01 (#7 / PR #26); NAM-03 owns task selection and assignment.

## Execution contract

The dispatcher must persist `ASSIGNED` with a positive attempt and worker ID before
calling `AssignTask`. The worker accepts only an `ASSIGNED` task addressed to itself.
Acceptance means queued, not completed. The execution pool and queue are bounded;
overload returns `accepted=false`. Duplicate active assignments with identical
task ID, attempt, and contents are acknowledged without enqueueing twice.

Before computation, the worker calls the additive `ReportTaskStarted` RPC. The
scheduler atomically verifies task ownership/attempt and changes `ASSIGNED` to
`RUNNING`; an identical start retry while already running is acknowledged. Unknown,
stale, mismatched, or terminal attempts return `accepted=false` and do not execute.

After execution, `ReportTaskResult` applies `RUNNING -> COMPLETED` or `FAILED`.
The repository verifies identity, attempt, and current state under one monitor.
Duplicate/stale results return `accepted=false`. A lost response may therefore
produce a rejected retry after the original result was applied; it never rewrites
the terminal state. Transient RPC failures retry the same event with a deadline,
without recomputing the task. Shutdown interrupts execution/reporting.

Result text, including failure diagnostics, is stored in terminal task snapshots
and exposed through the additive `Task.result` field (field number 6). Existing
field numbers and RPCs retain their meanings. All modules regenerate their protocol
classes; old clients ignore the new field. New workers require a scheduler that
implements `ReportTaskStarted` before they can execute. Coordinate rollout/review
with the team before merging the shared protocol change.

## Payload format

Payloads use case-sensitive names and whitespace-separated decimal arguments.

| Payload | Bounds | Result |
|---|---|---|
| `SLEEP 1500` | 0–60000 milliseconds | `Slept 1500 ms` |
| `FIBONACCI 10` | n = 0–92; F(0)=0, F(1)=1 | `55` |
| `PRIME_COUNT 1 100` | inclusive 0 <= lower <= upper <= 1000000 | `25` |

Malformed/unknown/out-of-range payloads produce `FAILED` with a diagnostic, rather
than escaping the execution thread. Bounds avoid overflow and excessive computation.

## Configuration

| Variable | Default |
|---|---|
| `WORKER_EXECUTION_THREADS` | `1` |
| `WORKER_TASK_QUEUE_CAPACITY` | `16` |
| `WORKER_REPORT_TIMEOUT_MS` | `3000` |
| `WORKER_REPORT_RETRY_MS` | `1000` |

Registration configuration remains documented in BIEU-01. Report retries occupy a
bounded execution slot until delivery/rejection or shutdown, providing backpressure
during scheduler outages. There is no disk-backed result outbox or failover discovery.

## Integration and checks

`SchedulerServer` injects the same task repository into client and worker RPC services.
NAM-03 should select from the shared registry, assign through that repository, then
send the task's ID/payload/worker/attempt with status `ASSIGNED`. The old fixed-ID
worker smoke client is no longer an end-to-end execution demo: an assignment must
exist in the scheduler repository before the worker can start it.

`mvn clean verify` uses Java 21. Worker Failsafe integration tests run the actual
shaded JAR as a separate process, register it through gRPC, supply assignments,
and verify `RUNNING`, deterministic results, and failure text through the client RPC.
Tests manually create assignments to isolate this task from the unfinished NAM-03.

Retry limits, attempt increment policy, and task recovery remain NAM-04/BIEU-04.
The baseline still has no scheduler leader authorization, replication, or majority
commit. Execution remains at-least-once; arbitrary exactly-once side effects are
not guaranteed.
