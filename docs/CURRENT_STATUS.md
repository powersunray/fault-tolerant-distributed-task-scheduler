# Current Implementation Status

**Baseline:** repository setup and RPC smoke-test infrastructure complete.

**Status:** infrastructure baseline, NAM-01 task domain/repository, NAM-02 repository-backed client RPCs, HUY-01 scheduler configuration/coordination state, HUY-02 leader election, and HUY-03 leader heartbeat implemented.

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

`leader_id` is the leader this node currently knows from the HUY-02 election, or
empty (the proto3 default) while an election is in progress. Any node still accepts
submissions; leader authorization, hints, and client retry/redirection remain
deferred to NAM-05. Idempotency is process-local and lasts only for the lifetime of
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

### Scheduler coordination state (HUY-01)

`scheduler-node` has a `coordination` package with `CoordinationState`: role (`FOLLOWER`/`CANDIDATE`/`LEADER`), `currentTerm`, `votedFor`, and `leaderId`, guarded by one lock and changed only through atomic transitions. Unit tests cover every transition, the late-vote case, and a multi-threaded stress test of the invariants. Term and vote are not persisted across restarts (known limitation, `docs/TECHNICAL_SPEC.md` section 9.2).

### Leader election and heartbeat (HUY-02, HUY-03)

Scheduler nodes elect a leader with a Raft-inspired quorum election over the `RequestVote` RPC (`ElectionManager`, `SchedulerCoordinationServiceImpl`): randomized election timeout, term increment and self-vote, one vote per term, majority of the 3-node cluster. A node answers `SubmitTask` with the leader it currently knows (empty during an election).

The leader sends `SendHeartbeat` to every peer immediately after winning and then every `HEARTBEAT_INTERVAL_MS` (default 500 ms). Followers that accept a heartbeat restart their election timer, so leadership stays stable while the leader is healthy. When the leader stops (crash or network cut), a follower times out (leader suspected), and the majority elects a new leader in a higher term. A returning old leader steps down on the first higher-term message.

Tests cover each rule plus in-process three-node runs: stable leadership, killing the leader (repeated), a reconnecting old leader, an isolated node, and a cluster without a majority; each run checks at most one leader per term. The "log at least as up-to-date" voting rule is deferred to HUY-04 (no log exists yet). A leader cut off from the majority keeps its role until it sees a higher term (no quorum-loss step-down).

### Scheduler configuration (HUY-01)

`scheduler-node` has a `config` package that parses and validates node configuration from environment variables (`NODE_ID`, `PORT`, `PEER_LIST`, heartbeat and election timeouts). See `docs/TECHNICAL_SPEC.md` section 9.6 for variables, defaults, and validation rules. Unit tests cover parsing, defaults, and every validation rule (`mvn -pl scheduler-node test`).

`SchedulerServer` reads this configuration at startup, listens on the configured `PORT`, and logs the resolved configuration. Invalid configuration prints one `[Scheduler] Invalid configuration: ...` line to stderr and exits with code 1.

### Docker baseline

`docker-compose.yml` currently starts:

- `scheduler-1` (`NODE_ID=node-1`), host port `50051`
- `scheduler-2` (`NODE_ID=node-2`), host port `50052`
- `scheduler-3` (`NODE_ID=node-3`), host port `50053`
- `worker-1:50061`
- `worker-2:50062`
- `worker-3:50063`

Each scheduler container listens on `50051` internally and receives its `NODE_ID`, `PORT`, and `PEER_LIST` through `environment:`. The three schedulers elect a leader among themselves and the leader keeps it with heartbeats (see "Leader election and heartbeat" above); they do not replicate state yet.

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
- worker registration;
- worker execution engine;
- worker result reporting;
- worker heartbeat;
- worker failure detection;
- task requeue/reassignment;
- retry limit;
- stale result rejection;
- scheduler-state replication;
- majority commit;
- follower catch-up;
- leader-aware client behavior and redirect/hint when contacting a follower (NAM-05);
- multi-process failure tests (unit and loopback gRPC tests exist in `scheduler-node`);
- experiment scripts and final demo automation.

## Known temporary hard-coding

These are intentional smoke-test shortcuts and should disappear during implementation:

- client connects to `localhost:50051`;
- worker smoke client connects to `localhost:50061`;
- client request ID and payload are fixed;
- worker smoke task is fixed;

Do not build new logic that depends on these hard-coded values. Move addresses, node IDs, and timing values to configuration/environment variables as features are implemented.

## Protocol note

`scheduler.proto` is a working baseline, not a permanently frozen API.

Two semantic decisions for implementation:

- `client_request_id` is the client idempotency key. The scheduler may generate the internal `task_id`.
- task `attempt` identifies the active execution attempt and is used to reject stale results.

Breaking protocol changes require team review because all modules depend on generated classes.
