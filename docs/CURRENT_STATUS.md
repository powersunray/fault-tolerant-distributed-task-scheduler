# Current Implementation Status

**Baseline:** repository setup and RPC smoke-test infrastructure complete.

**Status:** infrastructure and RPC smoke-test baseline complete; NAM-01 task domain and in-memory repository implemented.

## What already works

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
Client-level return-existing/idempotency behavior remains NAM-02 work.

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

### Client -> Scheduler smoke test

Relevant files:

- `client/src/main/java/vn/edu/hcmut/distsys/client/TaskClient.java`
- `scheduler-node/src/main/java/vn/edu/hcmut/distsys/scheduler/SchedulerServer.java`
- `scheduler-node/src/main/java/vn/edu/hcmut/distsys/scheduler/ClientSchedulerServiceImpl.java`

Current behavior:

1. client submits a fixed demo payload;
2. scheduler generates a UUID task ID;
3. scheduler returns status `PENDING`;
4. scheduler returns hard-coded leader ID `scheduler-1`.

The NAM-01 in-memory repository is not yet integrated with this service (NAM-02).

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

- pending-task queue/selection and repository integration with RPC services;
- `GetTaskStatus` implementation;
- client request deduplication;
- worker registration;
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
- client redirect/hint when contacting a follower;
- integration/failure tests (NAM-01 domain/repository unit tests are implemented);
- experiment scripts and final demo automation.

## Known temporary hard-coding

These are intentional smoke-test shortcuts and should disappear during implementation:

- client connects to `localhost:50051`;
- worker smoke client connects to `localhost:50061`;
- scheduler server uses port `50051`;
- client request payload is fixed;
- worker smoke task is fixed;
- leader ID is hard-coded as `scheduler-1`.

Do not build new logic that depends on these hard-coded values. Move addresses, node IDs, and timing values to configuration/environment variables as features are implemented.

## Protocol note

`scheduler.proto` is a working baseline, not a permanently frozen API.

Two semantic decisions for implementation:

- `client_request_id` is the client idempotency key. The scheduler may generate the internal `task_id`.
- task `attempt` identifies the active execution attempt and is used to reject stale results.

Breaking protocol changes require team review because all modules depend on generated classes.
