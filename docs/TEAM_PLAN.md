# Team Implementation Plan

**Internal code freeze:** 2026-11-25  
**Official deadline:** 2026-12-12

## Working agreement

The project is split by ownership, not by isolation. Each member owns a subsystem but may touch another module when the feature requires an RPC endpoint on both sides.

Every task below has a task ID. Use the ID in branch names, PR titles, and commit context.

Example:

```text
feature/NAM-01-task-state-machine
[NAM-01] Implement task state machine and repository
```

## Nguyen Viet Nam — Scheduler core and integration

### NAM-01 — Task model, state machine, and in-memory repository
**Target:** 11/10  
**Why:** all scheduling, recovery, and replication need one authoritative task-state model.

Deliverables:
- internal `TaskRecord`;
- valid state transitions;
- in-memory task repository;
- unit tests for valid/invalid transitions.

Acceptance:
- can create/query a task;
- transition rules are enforced;
- repository is thread-safe enough for concurrent RPC handlers.

### NAM-02 — Real ClientSchedulerService
**Target:** 17/10  
**Depends on:** NAM-01

Deliverables:
- real `SubmitTask`;
- real `GetTaskStatus`;
- `client_request_id` deduplication/idempotency;
- remove hard-coded response behavior.

Acceptance:
- duplicate client request does not create a second logical task;
- returned state matches repository state.

### NAM-03 — Scheduler dispatcher and assignment pipeline
**Target:** 24/10  
**Depends on:** NAM-01, BIEU-01

Deliverables:
- pending-task selection;
- healthy-worker selection, initially round-robin;
- `PENDING -> ASSIGNED`;
- scheduler calls `AssignTask`.

Acceptance:
- multiple submitted tasks are distributed across registered healthy workers.

### NAM-04 — Attempt semantics and stale-result protection
**Target:** 31/10  
**Depends on:** BIEU-02

Deliverables:
- attempt increments on reassignment;
- accept only current attempt result;
- ignore/log stale or duplicate result;
- retry-limit handling.

Acceptance:
- delayed attempt 1 result cannot overwrite attempt 2 state.

### NAM-05 — Client leader behavior and system integration
**Target:** 10/11  
**Depends on:** HUY-03

Deliverables:
- non-leader scheduler does not accept state mutation;
- known leader hint/redirection behavior;
- configurable scheduler addresses;
- integrate client path with elected leader.

### NAM-06 — End-to-end integration, demo flow, and final assembly
**Target:** 25/11  
**Shared with all members**

Deliverables:
- stable Compose topology;
- reproducible full demo;
- merge coordination;
- final architecture/results consolidation;
- coordinate first complete report/slides draft.

Engineering integration includes leader-aware workers, repeatable packaged-process
failure scenarios, isolated Compose demo scripts and monotonic recovery observations.
See [NAM-06 runbook](NAM-06.md). Final Docker verification passed normal,
worker-failure and leader-failure demos with isolated cleanup; report/slides and
PR CI/review remain separate.

---

## Tran Lam Bieu — Worker subsystem and worker-failure recovery

### BIEU-01 — Worker registration and worker registry
**Target:** 11/10

Deliverables:
- worker startup configuration: ID, host, port, scheduler address;
- `RegisterWorker` implementation;
- scheduler worker registry;
- duplicate registration handling.

Acceptance:
- scheduler can list three registered workers with current addresses/status.

### BIEU-02 — Worker execution and result reporting
**Target:** 18/10  
**Depends on:** BIEU-01

Deliverables:
- deterministic demo task execution;
- recommended initial types: `SLEEP`, `FIBONACCI`, `PRIME_COUNT`;
- `RUNNING` behavior;
- `ReportTaskResult` RPC;
- success/failure result payload.

Acceptance:
- assigned task executes and returns a result to scheduler.

### BIEU-03 — Worker heartbeat and liveness tracking
**Target:** 24/10  
**Depends on:** BIEU-01

Deliverables:
- periodic worker heartbeat;
- scheduler records last-seen time;
- configurable heartbeat/failure timeout;
- worker status `HEALTHY/SUSPECTED/UNAVAILABLE`.

Acceptance:
- stopping one worker changes its registry state without stopping the scheduler.

### BIEU-04 — Worker-failure task recovery
**Target:** 31/10  
**Depends on:** BIEU-03, NAM-03, NAM-04

Implementation: BIEU-04 recovery and BIEU-05 tests/measurements are implemented and
validated by CI, including deterministic and real-process recovery tests; see
[BIEU-04/05](BIEU-04.md). Three-scheduler Compose worker-failure recovery passed
NAM-06 final verification. Automatic worker leader routing is
implemented by NAM-06 Phase 1.

Deliverables:
- identify tasks owned by failed worker;
- requeue unfinished task;
- reassignment to healthy worker;
- integration with attempt increment.

Acceptance:
- kill a worker during a long task; logical task eventually completes elsewhere.

### BIEU-05 — Worker recovery tests and measurements
**Target:** 18/11

Deliverables:
- automated/integration worker crash scenario;
- worker restart/re-registration scenario;
- measure detection and reassignment time;
- document limitations and observed behavior.

### BIEU-06 — Report ownership
**Target:** 25/11

First report draft: [BIEU-06 worker architecture, failure detection, and recovery](BIEU-06.md).

Own first draft of:
- worker architecture;
- failure detection;
- task reassignment;
- worker-failure experiments/results.

---

## Ho Minh Huy — Scheduler coordination, election, and replication

### HUY-01 — Scheduler node configuration and coordination state
**Target:** 11/10

Deliverables:
- scheduler ID/address configuration;
- static peer list;
- role `FOLLOWER/CANDIDATE/LEADER`;
- `currentTerm`, `votedFor`, `leaderId`;
- thread-safe coordination state.

Acceptance:
- three scheduler processes can start with distinct IDs/ports and peer configuration.

### HUY-02 — RequestVote and quorum leader election
**Target:** 24/10  
**Depends on:** HUY-01

Deliverables:
- randomized election timeout;
- transition follower -> candidate;
- increment term;
- one vote per term;
- RequestVote RPC;
- majority vote calculation;
- candidate -> leader.

Acceptance:
- a three-node scheduler cluster elects exactly one leader for a term in repeated local tests.

### HUY-03 — Leader heartbeat and term handling
**Target:** 03/11  
**Depends on:** HUY-02

Deliverables:
- periodic leader heartbeat;
- followers reset election timeout;
- higher-term message causes step-down;
- leader failure triggers new election.

Acceptance:
- killing the current leader automatically results in another node becoming leader.

### HUY-04 — Replicated scheduler-state log and majority commit
**Target:** 12/11  
**Depends on:** HUY-03, NAM-01

Deliverables:
- ordered task-state events with index/term;
- replication RPC extension as needed;
- follower append validation;
- majority acknowledgement;
- commit index;
- apply committed events to task state.

Acceptance:
- committed task metadata survives leader failure when a majority remains.

### HUY-05 — Follower catch-up and leader-failover recovery
**Target:** 18/11  
**Depends on:** HUY-04

Deliverables:
- lagging/restarted follower receives missing committed entries;
- new leader reconstructs committed scheduler state;
- safe recovery of unfinished tasks through shared task-recovery logic.

Acceptance:
- stop follower, commit events, restart follower, verify state converges;
- kill leader and verify new leader sees committed tasks.

### HUY-06 — Leader failure tests and report ownership
**Target:** 25/11

First report draft: [HUY-06 election, term and quorum reasoning, and scheduler replication](HUY-06.md).

Own first draft of:
- election protocol;
- term/quorum reasoning;
- scheduler replication;
- leader-failure and follower-catch-up experiments/results.

---

## Shared milestones

### M1 — Basic end-to-end scheduling: 18/10
Client submission -> scheduler state -> worker execution -> result -> `COMPLETED`.

### M2 — Worker fault tolerance: 31/10
Killing a worker causes automatic detection, requeue, and reassignment.

### M3 — Leader election: 10/11
Three scheduler nodes elect a leader and recover automatically from leader crash.

### M4 — Replicated scheduler state: 18/11
Committed scheduler state survives leader failure and restarted followers catch up.

### M5 — Full integration: 22/11
Normal run, worker-failure demo, leader-failure demo, repeatable tests, initial metrics.

### Code freeze — 25/11
No new major features after this date. Only bug fixes, experiments, report, slides, and rehearsal.

## Cross-team dependency rule

Do not wait silently when blocked.

If a task depends on another member's unfinished feature:
- agree on the interface first;
- mock/stub the dependency if possible;
- document the blocker in the PR/issue;
- integrate as soon as the upstream PR lands.

## Definition of Done for each task

A task is complete only when:

- code compiles from repository root;
- relevant tests pass;
- configuration is not unnecessarily hard-coded;
- public/protocol behavior is documented;
- no generated `target/` files are committed;
- a teammate has reviewed the PR;
- the acceptance criterion in this file is demonstrated.
