# Current Implementation Status

**Baseline:** repository setup and RPC smoke-test infrastructure complete.

**Status:** infrastructure baseline, NAM-01 task domain/repository, NAM-02 repository-backed client RPCs, and BIEU-01 worker registration/registry implemented.

## What already works

### BIEU-01 worker registration and registry

Workers register their configured ID and advertised address after starting their
assignment RPC server. The scheduler shares one thread-safe `WorkerRegistry` with
immutable snapshots and stable worker-ID ordering. Duplicate IDs update the existing
address instead of creating another worker. Invalid registrations return
`INVALID_ARGUMENT`. Transient connection failures retry with a per-call deadline.

NAM-03 can inject the same registry and call `listHealthyWorkers()` to obtain worker
IDs, hosts, ports, and status. Registration initially marks workers `HEALTHY`; this
does not implement ongoing liveness detection. Heartbeats, recovery, leader checks,
replication, and scheduler-restart registration remain future work.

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
clears the worker and retains the attempt; retry increments, stale-result checks,
and retry limits remain NAM-04 work. Completion requires a non-null result (empty
output is allowed). Failure retains the last worker, if any, for diagnostics.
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
Results, timestamps, and client request IDs have no fields in that message and are
not exposed; the shared protocol is unchanged.

`leader_id` is left unset (the proto3 empty string default); no elected leader is
claimed. Leader authorization, hints, and client retry/redirection remain deferred
to HUY-03/NAM-05. Idempotency is process-local and lasts only for the lifetime of
the in-memory repository; replication, persistence, and majority commit are absent.

The client CLI still submits a fixed request ID/payload to a fixed localhost address.
The scheduler does not dispatch or execute submitted tasks yet. NAM-02 tests cover
atomic repository creation, mapping, and real loopback gRPC submission/query/error
behavior, including concurrent duplicate submissions.

### Scheduler -> Worker smoke test

Relevant files:

- `scheduler-node/src/main/java/vn/edu/hcmut/distsys/scheduler/WorkerRpcSmokeClient.java`
- `worker/src/main/java/vn/edu/hcmut/distsys/worker/WorkerServer.java`
- `worker/src/main/java/vn/edu/hcmut/distsys/worker/SchedulerWorkerServiceImpl.java`

Current behavior:

1. scheduler-side smoke client sends a fixed `Task`;
2. worker logs task ID, payload, and attempt;
3. worker returns `accepted=true`.

The worker does not yet perform the computation or report a result.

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

- pending-task queue/selection and dispatch;
- worker execution engine;
- worker result reporting;
- worker heartbeat;
- worker failure detection;
- task requeue/reassignment;
- retry limit;
- stale result rejection;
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
