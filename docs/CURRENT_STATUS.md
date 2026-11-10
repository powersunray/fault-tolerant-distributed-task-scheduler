# Current Implementation Status

**Baseline:** Java 21, three scheduler nodes and a separate worker pool; Raft-inspired election and majority-replicated, in-memory task state.

**Status:** NAM-01/02/03/04/05, BIEU-01/02/03/04/05, and HUY-01/02/03/04/05 implemented: task state, leader-routed client RPCs, leader-gated dispatch, attempt limits/stale-result protection, worker registration, execution, results, liveness, worker recovery and measurements, scheduler configuration, quorum leader election, leader heartbeat, the replicated scheduler-state log with majority commit, and follower catch-up with leader-failover recovery.

## What already works

### Final integrated academic drafts

[FINAL_REPORT.md](FINAL_REPORT.md) integrates the architecture, task/worker recovery,
coordination reasoning, separately attributed experiments, limitations and team
contributions. [FINAL_SLIDES.md](FINAL_SLIDES.md) provides 12 slides with visuals
and speaker notes; [FINAL_DEMO.md](FINAL_DEMO.md) covers the three existing demos.
[FINAL_CHECKLIST.md](FINAL_CHECKLIST.md) records the post-HUY-06 baseline, fresh
verification, issue housekeeping and remaining human review/export/rehearsal steps.
These are final drafts, not exported submission artifacts.

### HUY-06 election and replication report draft

[The election and replication report first draft](HUY-06.md) covers the election
protocol, term and quorum reasoning, scheduler-state replication, and leader-failure
and catch-up results. `LeaderFailoverProcessIT` adds a repeatable packaged-process
experiment: three scheduler JVMs, repeated leader kills, committed-state checks,
old-leader catch-up, and one leader per term across all process generations
(3 rounds in the normal build, 5 rounds per run for the reported evidence).
The integrated report and slide-content drafts are linked above; member review,
export and rehearsal remain.

### BIEU-06 worker report draft

[The worker report first draft](BIEU-06.md) covers worker architecture, failure
detection, task reassignment, measured worker-failure results, and limitations.
It distinguishes historical process and Docker observations and records a fresh
Java 21 full-reactor verification on 2026-11-08. Integrated academic drafts are
linked above; member review, export and rehearsal remain.

### NAM-06 Phase 3: demonstrations and recovery measurements

`scripts/demo-normal.sh`, `demo-worker-failure.sh` and `demo-leader-failure.sh`
create isolated Compose projects and use the public client CLI, bounded polling
and stable logs. They discover the actual ready leader, assert task result/attempt,
and clean up only their own containers. Failure scripts append monotonic timing
observations to ignored `results/nam06-recovery-metrics.csv`.

`RecoveryMeasurements` records all seven required recovery/catch-up durations from
the process harness. `CombinedFailureProcessIT` kills the leader and owning worker
before reattachment, observes committed takeover requeue, completes attempt 2,
and rejects a delayed attempt-1 result. Full-system and combined scenarios each
passed three consecutive focused runs. Seven Python mock tests verify demo control
flow, parsing, timeout and cleanup; they are not Docker runtime evidence.

See [NAM-06 runbook](NAM-06.md) for commands, per-run observations, min/median/max,
and observation boundaries. Docker was unavailable during Phase 3 implementation.
Final verification closed that gap: the daemon was available, Compose images built,
and isolated six-container stacks started successfully. Normal, worker-failure and
leader-failure demos passed sequentially; cleanup removed their containers/networks
and preserved all four unrelated existing containers. The one-run Docker observations
are recorded separately from the three-run process measurements. Final member
review, export and rehearsal remain outstanding.

### NAM-06 Phase 2: packaged full-system scenarios and client CLI

`FullSystemProcessIT` shares one dynamic-port cluster of three scheduler JVMs and
three worker JVMs through `ProcessCluster`, also reused by `WorkerLeaderFailoverIT`.
Workers start before schedulers and retry through arbitrary startup/election order.
The real leader-aware client verifies executable tasks, replicated idempotency,
worker crash/reassignment to attempt 2, stale-result rejection, and leader failure
with the same worker process completing attempt 1. It then restarts a follower
empty, verifies that follower's local applied state, and checks that an isolated
leader cannot commit a new submission without a majority. All waits are bounded;
failures dump process logs. Paired leader/worker failure is covered separately by
`CombinedFailureProcessIT`.

`TaskClient` now supports `submit <client_request_id> <payload...>`,
`status <task_id>`, and `wait <task_id> [timeout_seconds]` through the existing
leader-aware client. The packaged executable JAR prints stable single-line fields
with UTF-8 form-encoded values. Wait has a finite overall deadline. See README
for commands and exit codes. The old invalid fixed demo payload is removed.

`SCHEDULER_DIAGNOSTICS=true` enables a narrow, read-only local interceptor; it is
off by default. `LOCAL_STATE` reports role/readiness and log indices; `LOCAL_TASK`
contains locally applied task snapshots and client keys observed by the
interceptor; `COMMITTED_EVENT` reports received entries only after local commit.
Protobuf values are URL-safe Base64. This is observational output, not a complete
audit log or a new control RPC. Follower catch-up assertions read that restarted
process's output, not a leader-routed status query. Network responses and output
remain outside coordination locks. Consensus and task transitions are unchanged.

Compose retains three schedulers, static peer lists, and three workers with full
scheduler endpoint lists. Full Compose runtime execution still requires a usable
Docker daemon. Phase 3 adds demo scripts and recorded measurements; integrated
academic drafts are linked above.

### NAM-06 Phase 1: worker leader routing

All production worker RPCs require a ready leader (the current-term no-op has
committed). Followers, candidates, and unready leaders return the shared
`FAILED_PRECONDITION` / `NOT_LEADER` error with an optional `leader-id` trailer;
an unready node does not advertise itself. Registration/heartbeat checks and local
registry updates share the coordination monitor. Task reports still use
`TaskCommands` and majority commit; uncertain commit returns `UNAVAILABLE`, while
committed stale/duplicate rejection returns `accepted=false` and stops report retries.

Each worker shares one `LeaderAwareWorkerSchedulerClient` across registration,
heartbeat, and task reporting. It follows configured hints, bounds each fallback
round, and registers with a new leader before reporting. Registration is single-flight
per endpoint; heartbeats run independently of reports. Original immutable reports
are retained across transient retries until a definitive response or shutdown.
Channels and retry waits are closed/interrupted on worker shutdown.

`WorkerLeaderFailoverIT` runs three packaged scheduler JVMs and a real worker,
kills the elected leader during a running task, and verifies that the same worker
re-registers and completes attempt 1 through the replacement leader. It also
checks duplicate-result rejection and new work after failover.

Workers and clients share the ordered endpoint parser in `common`. Workers use
`SCHEDULER_ADDRESSES` with default
`node-1@localhost:50051,node-2@localhost:50052,node-3@localhost:50053`.
Explicit legacy `SCHEDULER_HOST`/`SCHEDULER_PORT` selects deprecated single-endpoint
mode; mixing it with `SCHEDULER_ADDRESSES` is rejected. Empty/malformed address
lists fail startup. Existing worker registration, heartbeat, and report timing
defaults are unchanged. Compose supplies all three internal scheduler endpoints.

Takeover grace also protects inherited ownership/attempts from ordinary recovery
against retained `UNAVAILABLE` registry entries. New assignments by the current
leader remain subject to normal worker-failure recovery. Re-registration after a
recovery proposal cannot undo that event. `WorkerRegistry` remains process-local
and ephemeral; worker incarnation fencing, persistent logs, and exactly-once
physical execution are absent. Normal, worker-failure and leader-failure Compose
demos passed during final verification.

### HUY-05 follower catch-up and leader-failover recovery

A follower that lagged or restarted empty receives what it lacks from the leader and converges. A new leader dispatches and serves status only after its no-op commits, so it holds all committed state. After a grace period of `WORKER_FAILURE_TIMEOUT_MS`, it requeues inherited tasks whose ownership it cannot confirm: any `ASSIGNED` task, and any `RUNNING` task of a worker unknown to it (`docs/TECHNICAL_SPEC.md` section 12.3).

Tests cover each recovery decision with a fake clock, a stopped follower restarting empty, an empty node unable to win over a committed log, and a status read before the no-op commits. Verified by hand with three scheduler JVMs and real workers: with a task `RUNNING` on attempt 1, `kill -9` of the leader left the task `RUNNING` during grace and `PENDING` after it, and a worker registered with the new leader completed it on attempt 2. The three-scheduler Compose stack was not exercised at that HUY-05 milestone; NAM-06 final Docker verification is recorded above.

Workers configured with all scheduler endpoints now discover and re-register with
the replacement leader. Deprecated single-endpoint worker configuration cannot fail over.

### HUY-04 replicated scheduler-state log

Task state changes only by applying committed log entries, in order, on every scheduler (`ReplicatedTaskLog`, `TaskCommands`, `TaskEventApplier`). Events carry settled values and a condition, so replay is deterministic and racing decisions resolve the same way on every node. An entry commits on a majority, and only through an entry of the leader's current term. `SubmitTask` and worker reports answer after commit, and an assignment is delivered only after it commits. `AppendEntries` replaces the scheduler `SendHeartbeat`, and votes apply the "log at least as up-to-date" rule. See `docs/TECHNICAL_SPEC.md` sections 10.5-10.6.

Tests cover follower append validation, majority commit, the current-term commit rule, overwritten proposals, the vote rule, and in-process three-node runs: a task surviving leader failure, a cut-off leader unable to commit, follower catch-up, and racing events. Verified by hand with three real JVMs over gRPC: a committed task survived two successive `kill -9`s of the leader, a retry returned the same task ID, and a restarted node caught up. The three-scheduler Compose stack with workers was not exercised at that HUY-04 milestone; NAM-06 final Docker verification is recorded above.

Limits: nothing is persisted, so losing a majority at once loses committed state
(section 10.6). NAM-06 Phase 1 routes worker reports to a ready leader without
bypassing the replicated log.

### BIEU-04/05 worker recovery and measurements

Each leader dispatch cycle scans immutable `ASSIGNED`/`RUNNING` snapshots and
conditionally requeues unchanged tasks of currently `UNAVAILABLE` workers.
Role, health and task checks use coordination -> registry -> repository lock order.
Heartbeat/re-registration before the health check cancels eligibility. Suspected
or missing workers are skipped. Requeue retains the attempt; bounded dispatch
assigns the next attempt or fails an exhausted task even without healthy workers.

`WorkerRecoveryProcessIT` kills a real worker JVM during a task, checks completion
elsewhere, rejects stale results, and verifies execution after restart. Measurements
are written to `worker/target/worker-recovery-metrics.csv`. See [BIEU-04/05](BIEU-04.md).
Recovery is validated by CI through `mvn clean verify`, including deterministic
`WorkerRecoveryTest` coverage and real-process `WorkerRecoveryProcessIT` scenarios.
Final NAM-06 verification also passed three-scheduler Compose worker-failure
recovery; worker leader routing is implemented in Phase 1.

### BIEU-03 heartbeat and liveness

Workers send periodic heartbeats on a separate thread, with per-RPC deadlines and
re-registration when the scheduler no longer recognizes their ID. Scheduler receipt
time drives `HEALTHY -> SUSPECTED -> UNAVAILABLE`; new heartbeat/registration restores
health. The shared registry exposes `lastSeenAt` and excludes expired workers from
`listHealthyWorkers()`. A background monitor and reads refresh liveness.

See [BIEU-03](BIEU-03.md) for configurable intervals, exact timeout semantics, and
packaged-process kill/restart tests. BIEU-04 consumes detection during leader dispatch.

### BIEU-02 execution and result reporting

Workers execute bounded `SLEEP`, `FIBONACCI`, and `PRIME_COUNT` payloads asynchronously.
The new `ReportTaskStarted` RPC changes an owned current attempt to `RUNNING` before
execution; `ReportTaskResult` commits a terminal result through the replicated log.
Unknown/stale/duplicate results are rejected. Both successful output and failure
diagnostics are stored and exposed in `Task.result` (new field 6).

See [BIEU-02](BIEU-02.md) for payload syntax, queue limits, RPC retry behavior, shared
protocol compatibility, and the NAM-03 integration contract. NAM-03 supplies automatic dispatch and BIEU-04 supplies failed-worker recovery. Packaged-worker integration tests run during Maven verify.

### BIEU-01 worker registration and registry

Workers register their configured ID and advertised address after starting their
assignment RPC server. The scheduler shares one thread-safe `WorkerRegistry` with
immutable snapshots and stable worker-ID ordering. Duplicate IDs update the existing
address instead of creating another worker. Invalid registrations return
`INVALID_ARGUMENT`. Transient connection failures retry with a per-call deadline.

NAM-03 injects the same registry and calls `listHealthyWorkers()` to obtain worker
IDs, hosts, ports, status, and last-seen time. BIEU-03 adds heartbeat-based liveness
and scheduler-restart re-registration. NAM-06 routes worker RPCs to the ready leader;
task reports commit through HUY-04, while the worker registry stays process-local.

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
attempts from current repository state; NAM-04 enforces the configured attempt budget
and preserves atomic stale-result checks. Completion requires a non-null result (empty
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
operations provide process-local atomicity only, with no leader authorization.
In a running scheduler only HUY-04's log writes to the repository, applying committed
events with the timestamps the leader settled, so replay is deterministic.

Task identity uses client-supplied `client_request_id` and scheduler-generated
internal task IDs. Both identifiers are preserved. The recovery/error edges above
follow the NAM-01 requirements and recovery semantics in technical-spec section 12.

### Build and code generation

- Java 21 LTS Maven multi-module project.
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

NAM-05 routes both client RPCs to the leader. A successful `SubmitTask` response
reports that leader's own ID. Followers/candidates return the shared `NOT_LEADER`
error described below, including on status queries, so their local repositories
cannot produce a misleading `NOT_FOUND`. Validation, idempotency, and `NOT_FOUND`
behavior are preserved once the request reaches a leader. With HUY-04 the idempotency
index is replicated state and survives leader failure, but it is not persisted
(`docs/TECHNICAL_SPEC.md` section 10.6).

The client CLI accepts explicit request IDs/payloads and status/wait commands;
its scheduler endpoints are configurable and leader discovery is automatic.
NAM-03 dispatches submitted tasks; workers execute tasks and report results through BIEU-02. NAM-02 tests cover
atomic repository creation, mapping, and real loopback gRPC submission/query/error
behavior, including concurrent duplicate submissions.

### NAM-03 scheduler dispatcher and assignment pipeline

`SchedulerServer` starts one `TaskDispatcher` using the same repository and registry
as the client/registration services, and stops it during shutdown. Runtime dispatch
uses `LeaderAuthority.forNode(coordination)`. One scheduled
thread runs cycles with a fixed delay, without busy-waiting. Configuration:

| Environment variable | Default | Meaning |
|---|---|---|
| `DISPATCH_INTERVAL_MS` | `250` | Positive delay after each completed cycle |
| `ASSIGNMENT_TIMEOUT_MS` | `2000` | Positive deadline for each assignment RPC |

Each cycle takes an immutable snapshot of `PENDING` tasks ordered by creation time,
then task ID. There is no separate pending queue. The dispatcher rotates through
`listHealthyWorkers()` in stable worker-ID order and retains its cursor between
cycles. With no registered healthy workers, eligible tasks stay `PENDING`; exhausted
tasks become `FAILED` even without a worker. This policy does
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
consumed attempt. A later claim increments again if budget remains, or atomically
fails the exhausted task without an assignment RPC. Conditional failure compensation
cannot overwrite a newer assignment, `RUNNING`, or terminal state. This check is
specific to assignment delivery, not NAM-04 worker-result acceptance semantics.

Transport failure is ambiguous: the worker may have received the task even when
its ACK is lost. Requeue/reassignment can cause duplicate physical execution;
the design supports at-least-once execution, not exactly-once. BIEU-02 provides
execution, result reporting, and basic stale/duplicate guards. BIEU-03 supplies
worker failure detection; NAM-04 supplies retry limits; BIEU-04 supplies failed-worker recovery.
Client/dispatcher authority is implemented in NAM-05; replication and majority
commit in HUY-04. NAM-06 workers use `SCHEDULER_ADDRESSES` and shared leader-aware
routing to discover and automatically re-register with the replacement ready leader.
`WorkerRegistry` remains process-local and is reconstructed through re-registration;
task state is replicated separately.

Tests cover claims/concurrency, round-robin selection, failure compensation,
lifecycle/delay, real gRPC acceptance/rejection/errors/deadlines, channel cleanup,
and registration -> client submission -> dispatcher -> worker assignment.

### NAM-04 attempt budget and stale-result protection

`MAX_TASK_ATTEMPTS` configures the total assignment budget, including the initial
assignment, with a default of **3**. It must be a positive integer; explicitly blank,
non-numeric, zero, negative, and overflowing values fail startup. Surrounding
whitespace is accepted. `SchedulerServer` parses one immutable `TaskRetryPolicy`
and injects it into the existing dispatcher.

A new task starts at attempt **0**. Only a successful pending-task claim consumes
the next attempt: **1**, **2**, then **3** with the default policy. Requeue clears
ownership and retains the consumed attempt. Under the repository monitor, a bounded
claim checks current state and budget before assigning; an exhausted `PENDING` task
instead becomes terminal `FAILED` with an attempt-limit diagnostic in `Task.result`.
There is no attempt 4 or corresponding assignment RPC. The dispatcher checks
exhaustion even without healthy workers. Internal no-limit claim and explicit-state
APIs remain available for tests/lower-level use; runtime dispatch uses bounded claims.

`reportResult` still atomically requires the current worker ID, current attempt,
and `RUNNING` state. Wrong-worker, old/future-attempt, premature, and duplicate
terminal reports return `accepted=false` without changing any field or timestamp.
Exactly one competing terminal report can commit for the current logical attempt.
Rejected results log `STALE_RESULT_IGNORED` with task/worker IDs, reported attempt,
and the current attempt/state captured by that same atomic decision. Worker-reported
`success=false` remains terminal `FAILED`; it does not trigger an infrastructure retry.

`requeueForRetry(observation)` is a conditional hook for BIEU-04: only an exact
current `ASSIGNED` or `RUNNING` snapshot may return to `PENDING`. Progressed,
already recovered, newer-attempt, and terminal snapshots cannot be overwritten by
a delayed observer. BIEU-04 now invokes this hook for tasks of unavailable workers.
Subsequent bounded claims enforce the same retry policy.

At-least-once physical execution remains possible after ambiguous delivery.
Current-attempt result suppression protects logical state; it does not provide
exactly-once physical execution, persistence, or majority commit.

### NAM-05 leader-aware client and dispatcher authority

`SubmitTask` and `GetTaskStatus` on a follower/candidate return gRPC
`FAILED_PRECONDITION` with the exact description `NOT_LEADER`. If the node knows
the leader ID, it adds ASCII trailing metadata `leader-id`; otherwise no hint is
sent. `common` defines this contract once in `LeaderRouting`, used by server and
client. No normal response accompanies this error, and no host/port is advertised.
The client resolves IDs using its own reachable endpoint configuration.

Client configuration:

| Environment variable | Default | Meaning |
|---|---|---|
| `SCHEDULER_ADDRESSES` | `node-1@localhost:50051,node-2@localhost:50052,node-3@localhost:50053` | Ordered client-reachable ID/hostname-or-IPv4/port entries |
| `CLIENT_RPC_TIMEOUT_MS` | `1000` | Maximum deadline per RPC |
| `CLIENT_RETRY_TIMEOUT_MS` | `10000` | Total retry window per submission/query, covering the default election timeout |
| `CLIENT_RETRY_BACKOFF_MS` | `200` | Pause between complete fallback rounds |

IDs must be nonblank and unique, hosts nonblank, and ports in 1..65535. Malformed,
duplicate, empty, or trailing-empty entries are rejected; surrounding entry/field
whitespace is trimmed. Timing values must be positive integers no greater than
one day; explicitly blank values are invalid. `PEER_LIST` is not reused because
peer addresses and client-reachable Docker host ports can differ.

`LeaderAwareTaskClient` caches successful leader routing and reuses one channel per
configured scheduler. It follows a valid configured hint promptly, otherwise probes
in configured order. It retries only `NOT_LEADER`, `UNAVAILABLE`, and
`DEADLINE_EXCEEDED`; other application errors propagate. A scheduler is tried at
most once per fallback round, preventing stale/cyclic hints from causing a hot loop.
Per-RPC deadlines are capped by the remaining overall window, backoff is bounded,
and exhaustion returns `DEADLINE_EXCEEDED`. Every submission retry uses the same
immutable request ID and payload. All channels are closed by `close()`.

Follower/candidate client calls cannot mutate the repository. The short role check
and local repository operation share the coordination monitor; response delivery
does not. The runtime dispatcher similarly gates exhaustion and claims under that
monitor, rechecks authority before sending, and conditionally requeues an unchanged
claim if authority is observed lost. The same running dispatcher responds to role
changes without restart. Network RPCs never run under the coordination monitor.
Lower-level dispatcher constructors without authority remain test helpers.

Remaining limits: a role change can still occur after the final delivery check;
worker assignments are not term-fenced. An isolated old leader retains its role
until it observes a higher term, with no quorum-loss step-down, but it cannot commit.
Since HUY-04, committed tasks and idempotency keys reach a new leader through the log.

NAM-06 Phase 1 extends the same routing contract to workers. Workers reconstruct a
new leader's ephemeral registry through re-registration; the registry is not replicated.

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

### Scheduler coordination state (HUY-01)

`scheduler-node` has a `coordination` package with `CoordinationState`: role (`FOLLOWER`/`CANDIDATE`/`LEADER`), `currentTerm`, `votedFor`, and `leaderId`, guarded by one lock and changed only through atomic transitions. Unit tests cover every transition, the late-vote case, and a multi-threaded stress test of the invariants. Term and vote are not persisted across restarts (known limitation, `docs/TECHNICAL_SPEC.md` section 9.2).

### Leader election and heartbeat (HUY-02, HUY-03)

Scheduler nodes elect a leader with a Raft-inspired quorum election over the `RequestVote` RPC (`ElectionManager`, `SchedulerCoordinationServiceImpl`): randomized election timeout, term increment and self-vote, one vote per term, majority of the 3-node cluster. A node answers `SubmitTask` with the leader it currently knows (empty during an election).

The leader sends `AppendEntries` to every peer immediately after winning and then every `HEARTBEAT_INTERVAL_MS` (default 500 ms). Followers that accept a heartbeat restart their election timer, so leadership stays stable while the leader is healthy. When the leader stops (crash or network cut), a follower times out (leader suspected), and the majority elects a new leader in a higher term. A returning old leader steps down on the first higher-term message.

Heartbeat-loop startup and cancellation are term-scoped: delayed startup or an old tick cannot cancel a newer term's loop. Deterministic interleaving tests cover both cases.

Tests cover each rule plus in-process three-node runs: stable leadership, killing the leader (repeated), a reconnecting old leader, an isolated node, and a cluster without a majority; each run checks at most one leader per term. A leader cut off from the majority keeps its role until it sees a higher term (no quorum-loss step-down).

Interaction with NAM-03: each node starts a dispatcher over committed task state;
production dispatch requires a ready leader. NAM-06 Phase 1 makes workers follow
and re-register with that leader.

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

Each scheduler container listens on `50051` internally and receives its `NODE_ID`, `PORT`, and `PEER_LIST` through `environment:`. The schedulers elect a leader and replicate task-state events through `AppendEntries`. Workers receive all scheduler endpoints through `SCHEDULER_ADDRESSES`.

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

- durable storage, snapshots, dynamic membership, quorum leases and worker incarnation fencing;
- final artifact export, member review, rehearsal and submission checks.

## Known temporary hard-coding

These are intentional smoke-test shortcuts and should disappear during implementation:

- worker smoke client connects to `localhost:50061`;
- worker smoke task is fixed;

Do not build new logic that depends on these hard-coded values. Move addresses, node IDs, and timing values to configuration/environment variables as features are implemented.

## Protocol note

`scheduler.proto` is a working baseline, not a permanently frozen API.

Two semantic decisions for implementation:

- `client_request_id` is the client idempotency key. The scheduler may generate the internal `task_id`.
- task `attempt` identifies the active execution attempt and is used to reject stale results.

Breaking protocol changes require team review because all modules depend on generated classes.
