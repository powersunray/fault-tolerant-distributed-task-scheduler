# Current Implementation Status

**Baseline:** repository setup and RPC smoke-test infrastructure complete.

**Status:** NAM-01/02/03 and BIEU-01/02/03 implemented: task state, client RPCs, dispatch, worker registration, execution, results, and liveness.

## What already works

### BIEU-03 heartbeat and liveness

Workers send periodic heartbeats on a separate thread, with per-RPC deadlines and
re-registration when the scheduler no longer recognizes their ID. Scheduler receipt
time drives `HEALTHY -> SUSPECTED -> UNAVAILABLE`; new heartbeat/registration restores
health. The shared registry exposes `lastSeenAt` and excludes expired workers from
`listHealthyWorkers()`. A background monitor and reads refresh liveness.

See [BIEU-03](BIEU-03.md) for configurable intervals, exact timeout semantics, and
packaged-process kill/restart tests. Detection does not yet trigger task recovery.

### BIEU-02 execution and result reporting

Workers execute bounded `SLEEP`, `FIBONACCI`, and `PRIME_COUNT` payloads asynchronously.
The new `ReportTaskStarted` RPC changes an owned current attempt to `RUNNING` before
execution; `ReportTaskResult` atomically commits a process-local terminal result.
Unknown/stale/duplicate results are rejected. Both successful output and failure
diagnostics are stored and exposed in `Task.result` (new field 6).

See [BIEU-02](BIEU-02.md) for payload syntax, queue limits, RPC retry behavior, shared
protocol compatibility, and the NAM-03 integration contract. NAM-03 supplies automatic dispatch; failed-worker recovery remains unimplemented. Packaged-worker integration tests run during Maven verify.

### BIEU-01 worker registration and registry

Workers register their configured ID and advertised address after starting their
assignment RPC server. The scheduler shares one thread-safe `WorkerRegistry` with
immutable snapshots and stable worker-ID ordering. Duplicate IDs update the existing
address instead of creating another worker. Invalid registrations return
`INVALID_ARGUMENT`. Transient connection failures retry with a per-call deadline.

NAM-03 injects the same registry and calls `listHealthyWorkers()` to obtain worker
IDs, hosts, ports, status, and last-seen time. BIEU-03 adds heartbeat-based liveness
and scheduler-restart re-registration. Recovery, leader checks, and replication
remain future work.

See [BIEU-01 configuration and integration guide](BIEU-01.md) for the API, runtime
configuration, duplicate semantics, tests, and Compose verification steps.

### NAM-01 task domain and in-memory repository

The `scheduler-node` package `vn.edu.hcmut.distsys.scheduler.task` contains:

- immutable `TaskRecord` snapshots independent of generated Protobuf classes;
- `TaskState` transition validation;
- `InMemoryTaskRepository` with task-ID and client-request-ID lookup;
- JUnit 5 tests for the full transition matrix, metadata invariants, duplicate IDs,
  terminal states, and concurrent creation/assignment.

Supported transitions are `PENDING -> ASSIGNED/FAILED`,
`ASSIGNED -> RUNNING/PENDING/FAILED`, and `RUNNING -> COMPLETED/PENDING/FAILED`.
`COMPLETED` and `FAILED` are terminal; self-transitions are rejected.

Creation requires nonblank task and client request IDs and starts at attempt zero.
Assignment requires a worker ID and a caller-supplied positive attempt. Requeue
clears the worker and retains the attempt. NAM-03 atomically derives assignment
attempts from current repository state; basic stale-result checks are implemented,
while retry limits remain NAM-04 work. Completion requires a non-null result (empty
output is allowed). Failure retains the last worker, if any, for diagnostics.
BIEU-02 additionally stores worker failure text in terminal `FAILED` snapshots.
Payloads remain opaque strings; no task-type parser or executor is introduced.

All repository operations synchronize on one monitor, including both indexes and
read/validate/replace updates. Lookups return immutable snapshots. Duplicate task
or client request IDs throw `IllegalArgumentException` without altering storage;
unknown-task mutations throw `NoSuchElementException`; invalid lifecycle edges
throw `IllegalStateException`. There is no unrestricted overwrite/save method.
NAM-02 adds a separate atomic create-or-get operation for client idempotency.

An injectable `Clock` supplies descriptive creation/update timestamps. Repository
operations provide process-local atomicity only, with no leader authorization,
replication, or majority commit. HUY-04 must apply committed events through the
state model and extend timestamp/event handling as needed for deterministic replay.

Specification clarification: technical-spec sections 7.1/8.1 describe client-supplied
task IDs, while the current RPC and protocol note use `client_request_id` with
scheduler-generated task IDs. NAM-01 preserves both identifiers and leaves RPC
semantics unchanged. The extra recovery/error edges above follow the NAM-01
requirements and recovery semantics in technical-spec section 12.

### Build and code generation

- Java 21 Maven multi-module project.
- Modules: `common`, `scheduler-node`, `worker`, `client`.
- Protocol Buffers and gRPC Java source generation.
- gRPC Java 1.84.0, selected because its macOS binary supports Apple Silicon.
- Executable shaded JARs for scheduler and worker.

### NAM-02 Client -> Scheduler submission and status

Relevant files:

- `client/src/main/java/vn/edu/hcmut/distsys/client/TaskClient.java`
- `scheduler-node/src/main/java/vn/edu/hcmut/distsys/scheduler/SchedulerServer.java`
- `scheduler-node/src/main/java/vn/edu/hcmut/distsys/scheduler/ClientSchedulerServiceImpl.java`

`SchedulerServer` creates one shared `InMemoryTaskRepository` and injects it into
`ClientSchedulerServiceImpl`. `SubmitTask` atomically creates or retrieves a task
using `client_request_id`; only a new key generates an internal UUID and a `PENDING`
task. Exact duplicate payloads return the current task ID/state without changing
the stored snapshot. The repository monitor covers lookup, payload comparison,
UUID generation, and insertion into both indexes, including concurrent requests.

Reusing a key with a different payload returns gRPC `INVALID_ARGUMENT` and leaves
the original task unchanged. IDs and payloads are compared exactly without trimming
or normalization. Blank client request IDs are invalid; empty/whitespace payloads
are accepted as opaque data. Protobuf string fields cannot carry null values.

`GetTaskStatus` returns the current repository snapshot by task ID; unknown IDs
return `NOT_FOUND` and blank IDs return `INVALID_ARGUMENT`. Unexpected internal
failures return `INTERNAL` without exposing implementation details. `TaskProtoMapper`
maps every domain state and the fields supported by the existing proto `Task`.
Since BIEU-02, terminal output/failure text is exposed through additive `Task.result`
field 6. Timestamps and client request IDs remain internal.

`leader_id` is left unset (the proto3 empty string default); no elected leader is
claimed. Leader authorization, hints, and client retry/redirection remain deferred
to HUY-03/NAM-05. Idempotency is process-local and lasts only for the lifetime of
the in-memory repository; replication, persistence, and majority commit are absent.

The client CLI still submits a fixed request ID/payload to a fixed localhost address.
NAM-03 dispatches submitted tasks; workers execute tasks and report results through BIEU-02. NAM-02 tests cover
atomic repository creation, mapping, and real loopback gRPC submission/query/error
behavior, including concurrent duplicate submissions.

### NAM-03 scheduler dispatcher and assignment pipeline

`SchedulerServer` starts one `TaskDispatcher` using the same repository and registry
as the client/registration services, and stops it during shutdown. One scheduled
thread runs cycles with a fixed delay, without busy-waiting. Configuration:

| Environment variable | Default | Meaning |
|---|---|---|
| `DISPATCH_INTERVAL_MS` | `250` | Positive delay after each completed cycle |
| `ASSIGNMENT_TIMEOUT_MS` | `2000` | Positive deadline for each assignment RPC |

Each cycle takes an immutable snapshot of `PENDING` tasks ordered by creation time,
then task ID. There is no separate pending queue. The dispatcher rotates through
`listHealthyWorkers()` in stable worker-ID order and retains its cursor between
cycles. With no registered healthy workers, tasks stay `PENDING`. This policy does
not track worker capacity or prove ongoing liveness; BIEU-03 owns health transitions.

For each selected task, `claimPendingTask` atomically rechecks current eligibility,
sets the worker, increments the stored attempt (`0 -> 1` for first assignment), and
stores `ASSIGNED`. Concurrent claims cannot assign the same task/attempt twice.
Snapshots already claimed elsewhere are skipped. Each cycle tries each selected
task at most once, so a requeued task waits until a later cycle.

`GrpcTaskAssignmentClient` maps the assigned record through `TaskProtoMapper` and
calls the existing `AssignTask` at the worker's advertised host/port. Each RPC has
a finite deadline and a dedicated channel that is shut down in `finally`; there is
no unbounded channel cache. The scheduler shaded JAR merges gRPC service-provider
metadata for packaged outbound RPCs. Shutdown interrupts in-flight delivery, stops
the scheduler thread, and closes channels.

`accepted=true` leaves the task `ASSIGNED`. Rejection, transport errors, and deadlines
requeue an unchanged assignment to `PENDING`, clearing its worker and retaining the
consumed attempt. A later claim increments again. Conditional failure compensation
cannot overwrite a newer assignment, `RUNNING`, or terminal state. This check is
specific to assignment delivery, not NAM-04 worker-result acceptance semantics.

Transport failure is ambiguous: the worker may have received the task even when
its ACK is lost. Requeue/reassignment can cause duplicate physical execution;
the design supports at-least-once execution, not exactly-once. BIEU-02 provides
execution, result reporting, and basic stale/duplicate guards. BIEU-03 supplies
worker failure detection; retry limits and failed-worker recovery remain future work.
Leader authorization, replication, and majority commit remain unimplemented.

Tests cover claims/concurrency, round-robin selection, failure compensation,
lifecycle/delay, real gRPC acceptance/rejection/errors/deadlines, channel cleanup,
and registration -> client submission -> dispatcher -> worker assignment.

### Scheduler -> Worker manual smoke client

Relevant files:

- `scheduler-node/src/main/java/vn/edu/hcmut/distsys/scheduler/WorkerRpcSmokeClient.java`
- `worker/src/main/java/vn/edu/hcmut/distsys/worker/WorkerServer.java`
- `worker/src/main/java/vn/edu/hcmut/distsys/worker/SchedulerWorkerServiceImpl.java`

Current behavior:

1. a dispatcher/test records ownership and attempt in the task repository;
2. worker validates and queues the `ASSIGNED` task;
3. worker reports `RUNNING`, computes the payload, then reports a terminal result.

The worker now executes valid scheduler-owned assignments and reports results.
The old fixed-ID smoke client does not create a scheduler repository assignment;
use the BIEU-02 integration test for the complete execution path.

### Docker baseline

`docker-compose.yml` currently starts:

- `scheduler-1:50051`
- `worker-1:50061`
- `worker-2:50062`
- `worker-3:50063`

All four containers start and shut down cleanly.

## Important files to read before coding

Read in this order:

1. `README.md` — project entry point.
2. `docs/ONBOARDING.md` — environment, build, and run instructions.
3. `docs/ARCHITECTURE.md` — final process topology and responsibilities.
4. `docs/TECHNICAL_SPEC.md` — project semantics, failure model, election/replication goals, tests.
5. `docs/TEAM_PLAN.md` — ownership and milestones.
6. `common/src/main/proto/scheduler.proto` — current RPC/message contract.
7. The Java classes in the module you own.

## Not implemented yet

- failed-worker recovery/reassignment (assignment-delivery requeue is implemented);
- retry limit;
- full retry/attempt policy and recovery integration (basic result guards are implemented);
- multiple scheduler processes;
- scheduler role/term state;
- leader heartbeat;
- RequestVote election;
- quorum election;
- scheduler-state replication;
- majority commit;
- follower catch-up;
- leader-aware client behavior and redirect/hint when contacting a follower (NAM-05);
- multi-process failure tests (NAM-01 unit and NAM-02 loopback gRPC tests are implemented);
- experiment scripts and final demo automation.

## Known temporary hard-coding

These are intentional smoke-test shortcuts and should disappear during implementation:

- client connects to `localhost:50051`;
- worker smoke client connects to `localhost:50061`;
- scheduler server uses port `50051`;
- client request ID and payload are fixed;
- worker smoke task is fixed;

Do not build new logic that depends on these hard-coded values. Move addresses, node IDs, and timing values to configuration/environment variables as features are implemented.

## Protocol note

`scheduler.proto` is a working baseline, not a permanently frozen API.

Two semantic decisions for implementation:

- `client_request_id` is the client idempotency key. The scheduler may generate the internal `task_id`.
- task `attempt` identifies the active execution attempt and is used to reject stale results.

Breaking protocol changes require team review because all modules depend on generated classes.
