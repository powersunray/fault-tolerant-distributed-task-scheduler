# Architecture

## Final topology

The final project architecture is a **3-node scheduler cluster plus a separate worker pool**.

This matches the current Maven module boundaries (`scheduler-node` and `worker`) and keeps coordination/replication concerns separate from task execution.

```text
                         Client
                           |
                    gRPC submit/query
                           |
             +-------------+-------------+
             |             |             |
             v             v             v
        Scheduler-1   Scheduler-2   Scheduler-3
        FOLLOWER /    FOLLOWER /    FOLLOWER /
        CANDIDATE /   CANDIDATE /   CANDIDATE /
        LEADER        LEADER        LEADER
             \             |             /
              \---- election / replication ----/
                           |
                    current Leader only
                           |
              +------------+------------+
              |            |            |
              v            v            v
           Worker-1     Worker-2     Worker-3
```

Only one scheduler is the valid leader for a term. The leader accepts scheduler-state mutations and dispatches tasks. Followers participate in election and scheduler-state replication.

Workers do not participate in leader election. They register with the current leader, receive tasks, execute them, send heartbeats, and report results.

## Current Docker baseline

`docker-compose.yml` starts:

- three scheduler containers (`scheduler-1`..`scheduler-3`, node IDs `node-1`..`node-3`) on host ports 50051-50053, each configured through `NODE_ID`, `PORT`, and `PEER_LIST` (see `docs/TECHNICAL_SPEC.md` section 9.6);
- worker-1 on port 50061;
- worker-2 on port 50062;
- worker-3 on port 50063.

This is intentionally only a communication/deployment baseline. It will later be expanded to three scheduler containers when leader election work begins.

## Core communication paths

### Client -> Scheduler

Defined by `ClientSchedulerService`.

Current NAM-02 behavior:
- `SubmitTask` atomically creates/retrieves a task by `client_request_id`;
- a new request receives a scheduler-generated UUID and starts in `PENDING`;
- a matching duplicate returns the existing task's current ID/state;
- conflicting payloads under the same key return `INVALID_ARGUMENT`;
- NAM-05 routes submission and status queries to the leader; only that leader returns `NOT_FOUND` for unknown IDs;
- followers/candidates return `FAILED_PRECONDITION` / `NOT_LEADER`, with optional `leader-id` trailing metadata;
- successful submission reports the serving leader's own ID.

The server injects one shared in-memory repository into the service. These are
process-local operations. The client maps leader hints through its configured
`SCHEDULER_ADDRESSES`, retries within finite deadlines, and can discover a new
leader using the same client instance. Committed tasks and idempotency keys reach the
new leader through the replicated log (`docs/TECHNICAL_SPEC.md` section 10.5).

### Scheduler -> Worker

Defined by `SchedulerWorkerService`.

NAM-03 starts one polling `TaskDispatcher` with the shared repository and worker
registry. Each cycle selects a creation-time/task-ID ordered snapshot of pending
tasks and uses round-robin over `listHealthyWorkers()` in stable worker-ID order.
An atomic repository claim rechecks `PENDING`, records worker ownership, and
increments the attempt before sending `AssignTask`. Initial assignment uses attempt 1.
Repository state is authoritative; there is no independent pending queue.
NAM-05 gates runtime exhaustion/claim mutations under the local coordination role
lock and rechecks leadership before delivery. Followers/candidates do no new work.
An unchanged claim is compensated if step-down is observed before delivery; the
network call itself remains outside the lock. An assignment is delivered only after
it commits. Assignments are not term-fenced at the worker, so a final-check/role-change
race remains; its delivered attempt is committed and a stale result is rejected by attempt.

The assignment client uses the worker's advertised host/port, a finite RPC deadline,
and a channel closed after each call. An ACK with `accepted=true` leaves `ASSIGNED`.
Rejection/error/deadline conditionally requeues only the unchanged assignment,
clears ownership, and retains the consumed attempt. It is eligible again in a later
cycle with the next attempt number. A cycle never immediately retries its own failure.
Server shutdown stops dispatch and cancels in-flight delivery.

Ambiguous transport failure can lead to duplicate physical execution after requeue;
this is at-least-once behavior, not exactly-once. BIEU-02 owns execution/result
reporting, NAM-04 owns result validation/retry limits, and BIEU-03/BIEU-04 own ongoing
worker liveness and failed-worker recovery. BIEU-03 heartbeat timeouts now determine
worker health. Client/dispatcher role authorization is implemented; majority-committed
dispatch is not. Exhausted pending tasks fail without another assignment RPC.

Current assignment behavior:
- scheduler sends `TaskAssignmentRequest`;
- worker validates ownership/status and queues the task in a bounded executor;
- worker returns acceptance, then reports start and terminal result separately.

Workers now execute `SLEEP`, `FIBONACCI`, and `PRIME_COUNT` through a bounded pool.
The dispatcher must record `ASSIGNED` before sending the assignment. See [BIEU-02](BIEU-02.md).

### Worker -> Scheduler

Defined by `WorkerSchedulerService`.

Implemented BIEU-01/02/03 behavior:
- worker registration with configured advertised addresses;
- a shared in-memory registry with atomic duplicate-ID replacement;
- immutable worker listings for the NAM-03 dispatcher;
- `ReportTaskStarted` and `ReportTaskResult` with atomic task ownership/attempt validation;
- terminal success/failure output available through client task-status queries.
- periodic heartbeat with scheduler receipt-time liveness tracking and re-registration.

Registration marks workers healthy initially; missed heartbeats lead to `SUSPECTED`
then `UNAVAILABLE`. Only currently healthy workers appear in dispatcher listings.
Workers still use one configured scheduler for registration, heartbeats, and results;
NAM-05 does not redirect these RPCs. A leader different from that scheduler may have
an empty worker registry. Worker leader routing and replication remain unimplemented.
BIEU-04 scans unfinished tasks before each leader dispatch cycle and requeues
unchanged tasks of currently unavailable workers. Role, health and task checks use
coordination -> registry -> repository lock order; no network call holds these locks.
Recovery assumes workers report to the scheduler that owns their tasks.
See [BIEU-01](BIEU-01.md), [BIEU-02](BIEU-02.md), and [BIEU-03](BIEU-03.md).

### Scheduler <-> Scheduler

Defined by `SchedulerCoordinationService`.

Planned responsibilities:
- leader heartbeat;
- vote requests;
- scheduler-state replication.

The current RPC definitions are a baseline contract and may be extended when election and replicated-log implementation starts. Any breaking `.proto` change must be reviewed by the whole team.

## Failure model

Core scope assumes crash-stop / crash-recovery failures, not Byzantine behavior.

The project uses timeout-based **failure suspicion**. A timeout does not prove physical failure; it only causes the system to suspect a node and begin the relevant recovery action.

## Final correctness goals

The final system should demonstrate:

- one valid scheduler leader per election term;
- task state replicated to a majority before being treated as committed;
- worker failure detection and unfinished-task reassignment;
- leader failure detection and automatic re-election;
- stale task results rejected using task attempt numbers;
- duplicate client submissions deduplicated by an idempotency key;
- restarted scheduler follower catching up before participating normally.

## Clarification relative to TECHNICAL_SPEC v1.0

`TECHNICAL_SPEC.md` was written before the repository modules were finalized and describes scheduler-capable nodes as also containing worker executors.

For implementation, this document defines the chosen module topology: **scheduler nodes and workers are separate processes**. The distributed-systems semantics remain the same; only process/module boundaries are clarified.
