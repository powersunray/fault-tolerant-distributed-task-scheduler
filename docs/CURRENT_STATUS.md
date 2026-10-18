# Current Implementation Status

**Baseline commit:** `7cb09bd`  
**Status:** infrastructure and RPC smoke-test baseline complete.

## What already works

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
4. scheduler returns its own `NODE_ID` as the leader ID (placeholder until leader election exists).

There is currently no persistent/in-memory task repository behind this service.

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

### Leader election (HUY-02)

Scheduler nodes elect a leader with a Raft-inspired quorum election over the `RequestVote` RPC (`ElectionManager`, `SchedulerCoordinationServiceImpl`): randomized election timeout, term increment and self-vote, one vote per term, majority of the 3-node cluster. A node answers `SubmitTask` with the leader it currently knows (empty during an election).

Leader heartbeats are not implemented yet (HUY-03), so followers keep timing out and leadership moves to a new term every 1.5–3 s by default. Each term still has at most one leader; this is tested by repeated in-process three-node runs, including an isolated node and a cluster without a majority. The "log at least as up-to-date" voting rule is deferred to HUY-04 (no log exists yet).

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

Each scheduler container listens on `50051` internally and receives its `NODE_ID`, `PORT`, and `PEER_LIST` through `environment:`. The three schedulers start with their own configuration but do not yet communicate with each other.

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

- real task repository / queue;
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
- leader heartbeat;
- scheduler-state replication;
- majority commit;
- follower catch-up;
- client redirect/hint when contacting a follower;
- automated tests outside `scheduler-node` (JUnit is set up in `scheduler-node` only);
- integration tests;
- GitHub Actions CI;
- experiment scripts and final demo automation.

## Known temporary hard-coding

These are intentional smoke-test shortcuts and should disappear during implementation:

- client connects to `localhost:50051`;
- worker smoke client connects to `localhost:50061`;
- client request payload is fixed;
- worker smoke task is fixed;
- each scheduler reports its own `NODE_ID` as leader ID until election is implemented.

Do not build new logic that depends on these hard-coded values. Move addresses, node IDs, and timing values to configuration/environment variables as features are implemented.

## Protocol note

`scheduler.proto` is a working baseline, not a permanently frozen API.

Two semantic decisions for implementation:

- `client_request_id` is the client idempotency key. The scheduler may generate the internal `task_id`.
- task `attempt` identifies the active execution attempt and is used to reject stale results.

Breaking protocol changes require team review because all modules depend on generated classes.
