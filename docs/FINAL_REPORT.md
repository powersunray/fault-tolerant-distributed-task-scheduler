# Fault-Tolerant Distributed Task Scheduler

**Integrated final report draft — HCMUT Distributed Systems mini-project**

**Team:** Nguyen Viet Nam (2352780), Tran Lam Bieu (2352116), Ho Minh Huy (2352378)

**Implementation baseline:** `a7b79cd3519c133235e2ad94b2c54281cc0e7de0` on `develop`

**Assembly date:** 2026-11-10

**Status:** academic draft for member review and export; fresh verification is recorded in [FINAL_CHECKLIST.md](FINAL_CHECKLIST.md).

## 1. Introduction

A centralized scheduler is convenient because one coordinator decides where tasks
execute and records their outcomes. However, that coordinator can fail, and a worker
can disappear after receiving work but before reporting completion. Simply restarting
processes does not resolve whether an assignment was delivered, whether a result was
accepted, or which task attempt is current. Clients and workers must also locate the
replacement coordinator without manual endpoint changes.

The project objective is a **fault-tolerant distributed task scheduler with automatic
leader election, replicated scheduler state, worker failure detection, task
reassignment, and failure recovery**. Three scheduler processes coordinate a separate
worker pool. The implementation uses Java 21, Maven, gRPC, Protocol Buffers, and Docker
Compose. It implements Raft-inspired election and a replicated scheduler-state log,
with explicit limitations rather than a claim of production-grade or full Raft.

This report integrates the scheduler, worker, and coordination contributions into
one account of the implemented system. Measurements are taken from the merged
[NAM-06](NAM-06.md), [BIEU-06](BIEU-06.md), and [HUY-06](HUY-06.md) evidence, with
independent fixtures kept separate.

## 2. Requirements and failure model

The deployment contains three scheduler nodes, a separate pool of three workers in
Compose, and a client process. Schedulers have static peer lists. Workers execute
tasks but never vote or become scheduler-election candidates. The system must
support submission and status queries, automatic assignment, worker-loss recovery,
leader replacement, and follower catch-up.

The failure model includes crash-stop behavior and processes restarting with empty
local memory. Communication may be delayed or temporarily unavailable. Timeouts
produce failure suspicion, not proof that a process has physically failed. Progress
requires a communicating scheduler majority: two of the three configured nodes.
Execution additionally needs a usable worker, a valid payload, and an unexhausted
attempt budget. Byzantine behavior is outside scope.

Two categories of scheduler state have different roles:

| State | Storage and recovery |
|---|---|
| Logical task state, ownership, attempts, results, and client-request idempotency | Replicated task-state log; applied locally after commit |
| WorkerRegistry: worker addresses and recent liveness observations | Process-local and ephemeral; reconstructed by registration and heartbeat |

Replicated here does not mean durable. Task repositories, logs, terms, and votes are
in memory. Single-node failure and controlled catch-up are tested; simultaneous
majority restart is not a durable-storage recovery guarantee.

## 3. System architecture

```mermaid
flowchart TB
    C[Client] -->|Leader-aware submit and status| S
    subgraph S[Three scheduler processes]
        S1[Scheduler 1: FOLLOWER / CANDIDATE / LEADER]
        S2[Scheduler 2: FOLLOWER / CANDIDATE / LEADER]
        S3[Scheduler 3: FOLLOWER / CANDIDATE / LEADER]
        S1 <-->|RequestVote / AppendEntries| S2
        S2 <-->|RequestVote / AppendEntries| S3
        S3 <-->|RequestVote / AppendEntries| S1
    end
    S -->|Ready leader delivers committed assignment| W[Separate worker pool]
    W -->|Leader-aware registration, heartbeat and reports| S
```

The ready leader is a role held by one scheduler, not a fourth scheduler process.
It coordinates dispatch using committed task state. Followers receive and apply
committed state and participate in elections. A newly elected leader becomes ready
after committing its current-term no-op; dispatch and status queries wait for this
readiness condition.

| Maven module | Responsibility |
|---|---|
| `common` | Protobuf/gRPC contracts and shared endpoint/routing helpers |
| `scheduler-node` | Task repository, dispatcher, worker registry/liveness, election, replication, commit and takeover recovery |
| `worker` | Assignment server, bounded execution pool, registration, heartbeat and task reports |
| `client` | Leader-aware submission/status client and minimal submit/status/wait CLI |

Clients and workers each map scheduler IDs to reachable endpoints through
`SCHEDULER_ADDRESSES`. This is separate from scheduler-to-scheduler `PEER_LIST`
addresses. Followers and candidates return `FAILED_PRECONDITION`, description
`NOT_LEADER`, with an optional `leader-id` trailer. Worker RPCs also reject an
unready leader; an unready client status read returns `UNAVAILABLE`. Routing follows
configured hints and falls back through the endpoint list without another election
algorithm. The elected scheduler is the dynamically selected coordinator; workers
are its execution agents.

## 4. Task scheduling and execution

The client supplies `client_request_id`; the scheduler generates the internal task
ID. Matching committed submissions return the same logical task. Reusing a key with
a different payload returns `INVALID_ARGUMENT`. The idempotency index is reproduced
by committed task events and therefore follows the retained log across leader
failover. It is not persistent across loss of the in-memory replicated state.

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> ASSIGNED: committed claim; next attempt
    ASSIGNED --> RUNNING: current worker start committed
    RUNNING --> COMPLETED: valid successful result committed
    RUNNING --> FAILED: execution failure committed
    ASSIGNED --> PENDING: delivery failure or conditional recovery
    RUNNING --> PENDING: conditional recovery
    PENDING --> FAILED: attempt budget exhausted
```

`COMPLETED` and `FAILED` are terminal. The dispatcher selects pending snapshots in
creation-time/task-ID order from the repository, without a second pending queue.
Workers are chosen by round-robin over healthy workers ordered by worker ID. This
is a simple fair selection policy, not capacity-aware load balancing.

Assignment records the worker and consumes the next attempt **before delivery**, by
committing an assignment event. A new task has attempt 0; its first claim consumes
1. Requeue clears ownership and retains the consumed number; a later claim consumes
2, then 3 with default `MAX_TASK_ATTEMPTS=3`. An exhausted pending task becomes
`FAILED` without another assignment RPC. Worker-reported execution failure is also
terminal; it is not automatically treated as an infrastructure retry.

`AssignTask` uses the worker's advertised host and port and a finite deadline.
Acceptance means the task was queued, not completed. Rejection or delivery failure
conditionally requeues only the unchanged assignment for a later cycle. An ACK may
be lost after delivery, so this can lead to another physical execution.

Workers execute bounded `SLEEP`, `FIBONACCI`, and `PRIME_COUNT` payloads in a bounded
pool. Before computing, a worker reports its task ID, worker ID, and attempt through
`ReportTaskStarted`; computation proceeds after the start is accepted. It then sends
success/output or failure diagnostics through `ReportTaskResult`. Current-owner,
current-attempt, and `RUNNING` validation protects the terminal transition. Repeated
start reports for the same running attempt are idempotently acceptable; stale or
duplicate terminal reports return `accepted=false`.

Physical execution is **at-least-once**. Logical stale results are rejected by
worker/attempt/state validation. This does not provide exactly-once external side
effects or a durable result outbox.

## 5. Worker failure detection and recovery

Each worker sends heartbeat RPCs independently of task execution and result retries.
The scheduler measures elapsed time since accepted contact using its own monotonic
receipt clock. It does not require synchronized worker clocks. Default thresholds
are `HEALTHY` below 1500 ms without contact, `SUSPECTED` from 1500 ms, and
`UNAVAILABLE` from 3000 ms. Later registration or heartbeat restores health. A live
heartbeat does not establish that an individual computation is making progress.

The ready leader scans unfinished ownership observations before selecting pending
work. Ordinary worker recovery requires a currently unavailable owner; suspected or
missing owners are skipped by that path. Recovery is conditional on the task still
having the observed state, worker, and attempt when the event applies. A report or
new assignment that progresses the task prevents an obsolete recovery event from
overwriting it. Requeue retains the attempt, and the next assignment consumes the
next number subject to the retry budget.

Consequently, an attempt-1 result arriving after assignment of attempt 2 cannot
modify the task: its reported attempt no longer matches. The same rejection holds
if attempt 2 has already completed or failed. A duplicate terminal result also
cannot replace the first committed terminal transition.

Restarted workers re-register with the same logical ID and their current address.
There is no incarnation token: a restarted process using an existing ID can obscure
execution lost by its predecessor. [BIEU-06](BIEU-06.md) documents the worker
architecture, deterministic recovery tests, kill/restart scenarios, and this limit.

## 6. Scheduler leader election

Each scheduler maintains `FOLLOWER`, `CANDIDATE`, or `LEADER`, a current term, its
vote for that term, and a known leader ID. An election timeout on a non-leader
increments the term, records a self-vote, and sends `RequestVote` to peers. Default
randomized election timeouts are 1500–3000 ms; default heartbeat interval is 500 ms.
A candidate requires a majority of distinct voter IDs, including itself.

A voter adopts a higher term and grants a vote only if it has not voted for a
different candidate in that term and the candidate's log is sufficiently fresh.
Freshness compares last-log term first, then index when terms match. Role/vote/log
checks use the coordination synchronization model. Delayed votes cannot elect a
node that has already moved out of that candidacy and term.

The leader sends `AppendEntries` immediately after election and periodically
thereafter. Accepted leader contact resets follower election timers. Higher-term
requests or responses supersede the previous term and cause step-down. If a first
election does not produce a majority, nodes retry after new randomized timeouts.
This provides the project's Raft-inspired election and replicated scheduler-state
log; it is not full production Raft.

## 7. Scheduler-state replication

Task mutations are represented as ordered log entries with a term and index.
`TaskCommands` proposes settled events: generated task IDs, timestamps, ownership,
attempt numbers, and transition conditions are chosen before replication. Only
committed entries are applied to each local repository, in order, by the common
event application logic. Applying the same committed prefix therefore produces the
same logical task state on each scheduler.

`AppendEntries` validates the preceding index and term. Matching entries are kept;
a conflicting uncommitted suffix may be replaced. The implementation refuses to
truncate committed entries. A follower advances its commit index only through the
prefix verified by the request and the leader's advertised commit boundary.

The leader tracks per-follower progress, including `nextIndex` and acknowledged
indices. Rejection lets it backtrack to the missing prefix and send the required
entries. An empty restarted follower can receive the log in bounded batches.
Majority acknowledgement alone advances the leader's commit boundary only through
an entry of its **current term**; older entries commit with that prefix. Election
appends a no-op so the new leader can establish current-term commitment and readiness.

A committed task survives a tested single-scheduler failure because the retained
majority/log prefix and election freshness rules constrain the replacement leader,
and the no-op makes its inherited committed state available before dispatch/status.
These arguments assume remembered votes and retained log copies. Volatile storage
weakens textbook Raft guarantees across restart; majority acknowledgement here is
not a durable-storage acknowledgement.

## 8. Leader failover and takeover recovery

After leader failure, missed heartbeats cause a new election. The replacement
becomes ready after its no-op commits. Clients discover that leader; workers share
one leader-aware routing/registration state across heartbeat and task reports.
A configured hint is prioritized, but unknown or unreachable hints fall back to
other configured endpoints.

A replacement may initially have no worker entries. Workers re-register before
reporting there. An unknown-worker heartbeat returns `accepted=false` and triggers
registration on that same leader. For task reports, however, `accepted=false` is a
definitive logical rejection and stops routing. `NOT_LEADER` prompts discovery;
`UNAVAILABLE` or `DEADLINE_EXCEEDED` prompts retry of the exact immutable report.
Per-call deadlines and endpoint rounds are bounded. Registration/report retries
continue while the worker lives and stop on a definitive response, permanent error,
shutdown, or interruption.

Takeover snapshots inherited unfinished ownership and grants
`WORKER_FAILURE_TIMEOUT_MS` grace for worker reattachment. During grace, ordinary
recovery cannot bypass this protection through a retained local `UNAVAILABLE`
entry. Work assigned by the current leader still uses ordinary failure recovery.
After grace, inherited `ASSIGNED` work is requeued; unknown/unavailable owners of
inherited running work are recovered through takeover/ordinary recovery as
appropriate. A known surviving worker can complete its original running attempt.
Registration cannot roll back recovery that has already been proposed and commits.

The surviving-worker case can therefore finish attempt 1 without re-execution. If
both leader and owner disappear, recovery can assign attempt 2 elsewhere. These
outcomes depend on reattachment timing and the remaining attempt budget, not on an
exactly-once execution guarantee.

## 9. Experiments and results

All durations below are monotonic, poll-observed elapsed milliseconds. They include
routing, polling, process startup/termination, and host scheduling overhead where
applicable. Fixtures, sample sizes, task durations, and environments differ. No
measurements from different batches are pooled. Fresh assembly checks are recorded
separately in [FINAL_CHECKLIST.md](FINAL_CHECKLIST.md).

### 9.1 Normal execution

The real Docker normal demonstration submitted `FIBONACCI 10` and obtained `55` at
attempt 1, with a nonblank task ID and assigned worker. A repeated submission with
the same client request ID and payload returned the same task ID. Packaged system
tests additionally verify conflicting-payload rejection, committed assignment/start/
finish events, and one replicated logical task per key. The observed leader IDs
are outcomes of election, not fixed routing assumptions.

### 9.2 Worker failure — packaged process

Source: the recorded three-run NAM-06 process batch in [NAM-06](NAM-06.md), also
summarized by [BIEU-06](BIEU-06.md). It used three scheduler JVMs and three worker
JVMs over loopback gRPC on macOS Apple Silicon, Java 21.0.11 and Maven 3.9.9.
Worker failure timeout was 4000 ms, dispatch interval 50 ms, and the task was
`SLEEP 5000`. Each run killed the running owner, observed committed recovery,
completed attempt 2 elsewhere, and rejected a delayed attempt-1 result.

| Metric (3 observations each, ms) | Min | Median | Max |
|---|---:|---:|---:|
| `worker_kill_to_requeue_ms` | 3963 | 4063 | 4073 |
| `worker_kill_to_attempt2_running_ms` | 3967 | 4068 | 4077 |
| `worker_kill_to_completion_ms` | 8979 | 9072 | 9085 |

BIEU-06 separately retains earlier WSL worker-only experiments, including replacement
startup. Those observations support the isolated recovery mechanism but are not
combined statistically with this integrated three-run fixture.

### 9.3 Worker failure — real Docker

Source: the recorded NAM-06 final Docker batch, using default Compose timings and
`SLEEP 15000`. With node-3 leading, worker-1 was killed and worker-3 completed
attempt 2 with `Slept 15000 ms`.

| Observation | Elapsed ms |
|---|---:|
| Kill to committed requeue | 3226 |
| Kill to attempt 2 `RUNNING` | 4316 |
| Kill to completion | 18999 |

This is **one Docker run**, not a statistical performance guarantee. It uses a
longer task and different timing configuration than section 9.2.

### 9.4 Leader failure — HUY-06 experiment

Source: [HUY-06](HUY-06.md), measured on 2026-11-09 at `849d09f` plus its new test,
on macOS 27.0.1, Apple M1 Max, Java 21.0.1 and Maven 3.9.16. Three runs of
`LeaderFailoverProcessIT`, each with five failovers, produced **15 leader failures**
and 15 empty old-leader restarts. There were three scheduler JVMs and no workers;
committed tasks remained pending so scheduling did not alter the preserved state.
The fixture used heartbeat 100 ms, election 800–1400 ms and two active processors
per child JVM.

| Metric (15 observations, ms) | Min | Median | Max |
|---|---:|---:|---:|
| Leader kill to replacement ready | 893 | 1088 | 2336 |
| Old-leader restart to caught-up local state | 917 | 1138 | 1906 |

Every round retained all previously committed tasks; the collected process logs
showed at most one elected leader per term. Two slower failovers, 2336 ms and
1950 ms, required another election term: the first round produced no leader,
so another randomized timeout and election were needed. The other 13 failovers
used one term. Readiness includes no-op commit, and restart/catch-up includes JVM
startup. The small, short-log experiment does not establish a production latency
bound or isolate every source of scheduling variation.

### 9.5 Leader failure — real Docker

Source: the separate recorded NAM-06 Docker leader demo. Leadership moved from
node-2 to node-3. Worker-1 re-registered automatically, retained its PID, and
completed the original attempt 1 with `Slept 15000 ms`.

| Observation | Elapsed ms |
|---|---:|
| Leader kill to replacement ready | 2347 |
| Leader kill to worker re-registration | 2638 |
| Leader kill to completion | 12069 |

This is **one Docker observation**, separate from both HUY-06's scheduler-only
experiment and NAM-06's process batch. The surviving computation did not stop;
completion time must not be described as physical task resume time.

### 9.6 Follower restart / catch-up

`FullSystemProcessIT` stops an actual follower, commits additional task state with
the remaining quorum, and restarts that follower empty. Opt-in read-only diagnostics
provide its local applied task snapshots and commit index. Assertions require the
restarted process to match task state through a committed barrier; a successful
leader-routed status query alone is insufficient evidence of catch-up. The recorded
NAM-06 three-run restart-to-convergence values were min/median/max 914/920/1103 ms.
This batch is separate from HUY-06's 15 old-leader restarts.

### 9.7 No-majority behavior

The process test stops both followers and attempts a new submission at the isolated
old leader. The submission cannot obtain a confirmed commit; the committed index
and applied task state remain unchanged. The old node may retain local `LEADER`
role and serve stale reads until it learns a higher term. There is no quorum lease
or automatic quorum-loss step-down. The verified property is no new task-state
commit without majority acknowledgement, not immediate local-role demotion.

### 9.8 Combined leader + worker failure

`CombinedFailureProcessIT` signals the ready leader and running task owner before
waiting for either to exit and verifies no owner reattachment. After takeover
recovery commits, another worker executes attempt 2 and completes `SLEEP 5000`.
An injected delayed attempt-1 result is rejected without changing the current task.
The recorded three-run NAM-06 paired-failure-to-completion min/median/max was
10035/10096/10104 ms. This has its own fixture and must not be pooled with either
single-failure measurement set. No production backdoor is used for stale replay.

## 10. Correctness reasoning

The arguments below explain the intended protocol invariants and are supported by
component and process tests. They are not formal verification of full Raft.

- **Election exclusion while votes are remembered:** two majorities intersect.
  If every intersecting voter grants at most one candidate its vote in a term,
  two distinct candidates cannot both obtain a majority in that term.
- **Term supersession:** adopting a higher term invalidates the previous candidacy
  or leadership. Delayed responses from an older election cannot restore it.
- **Committed-state preservation:** log freshness, matching prefixes, majority
  acknowledgement, and current-term commitment constrain replacement leaders.
  A no-op establishes readiness before dispatch/status over inherited state.
  The claim relies on retained log copies and remembered votes; volatile restart
  prevents extending it into a durable Raft guarantee.
- **Deterministic application:** generated values are settled in the event, and
  all nodes apply the same committed prefix in the same order.
- **Idempotency:** the first effective committed submission establishes the key and
  task. Later identical submissions resolve to it; payload conflicts are rejected.
- **Attempt/result safety:** only the current worker and attempt in `RUNNING` may
  commit a terminal result. After completion, another terminal event is ineffective;
  after reassignment, an older attempt is ineffective.
- **Conditional recovery:** recovery carries expected ownership/state/attempt.
  An intervening accepted state change invalidates an obsolete requeue event.

Crash/restart can erase votes and previously acknowledged log entries. Thus quorum
intersection alone is insufficient if the intersecting process has forgotten its
state. This is an accepted limitation, explicitly separated from the single-node
failure/catch-up behavior demonstrated by the experiments.

## 11. Limitations

- Task/log/term/vote state is in memory; there is no persistent consensus WAL.
  Simultaneous majority restart may lose committed state, and forgotten votes or
  acknowledgements weaken safety across restart.
- WorkerRegistry is process-local and must be rebuilt by re-registration.
- No worker incarnation fencing distinguishes successive processes using one ID.
- Physical execution is at-least-once; duplicate external side effects are possible.
- Assignments have no term fence at workers; leadership can change after a final
  local authority check and before delivery.
- There is no quorum lease. An isolated old leader may retain its local role and
  serve stale reads even though it cannot commit new mutations.
- Scheduler membership is static; there is no log compaction or snapshot mechanism.
- Byzantine fault tolerance, authentication and production security are not provided.
- Experiments use small samples, short logs and deterministic bounded tasks.
  There is no sustained-load performance study, throughput claim or latency SLA.
- A bounded attempt budget can terminate work as `FAILED` after repeated faults;
  successful completion is not guaranteed for an arbitrary failure sequence.

## 12. Reproducibility

From the repository root with Java 21 and Maven:

```bash
mvn clean verify
python3 -B -m unittest discover -s scripts/tests -v
docker compose config --quiet
bash -n scripts/lib/demo-common.sh scripts/demo-normal.sh scripts/demo-worker-failure.sh scripts/demo-leader-failure.sh
```

Fresh assembly verification on 2026-11-10 passed 433 Maven tests: 425 unit/component
and 8 process integration tests, with no failures, errors or skips, plus 7 separate
Python tests. Compose and shell checks passed. Fresh Docker executions also passed;
the leader demo's initial pre-start registry TLS failure and unchanged successful
rerun are recorded in [FINAL_CHECKLIST.md](FINAL_CHECKLIST.md), separately from the
historical measurement batches in section 9.

With Python 3, Docker Compose and a running daemon, run the demos sequentially
after packaging the JARs (the full verification above packages them):

```bash
./scripts/demo-normal.sh
./scripts/demo-worker-failure.sh
./scripts/demo-leader-failure.sh
```

The scripts allocate isolated project/container/network names and host ports,
discover the actual ready leader, poll with deadlines, assert expected results,
and clean up their resources. They never require changing worker endpoints after
election. Generated CSVs and build outputs are ignored. The detailed commands,
configuration, measurement definitions and historical batches are in
[NAM-06](NAM-06.md); the presentation procedure is [FINAL_DEMO.md](FINAL_DEMO.md).
A fresh normal Maven build includes `LeaderFailoverProcessIT` with its default
three rounds; the reported 15-failure experiment separately used five rounds in
each of three runs.

## 13. Team contribution

Ownership follows [TEAM_PLAN.md](TEAM_PLAN.md) and the merged subsystem reports.
These are primary responsibilities, not claims of exclusive authorship; integration,
RPC changes, review and experiment reproduction involved shared team work.

| Member | Primary contribution |
|---|---|
| Nguyen Viet Nam | Task model/repository, client service, dispatcher, attempt/stale-result semantics, leader-aware client and worker integration, end-to-end tests and demos, final assembly coordination |
| Tran Lam Bieu | Worker registration, execution/results, heartbeat/liveness, worker-failure recovery, worker experiments and worker report draft |
| Ho Minh Huy | Scheduler coordination state, election, heartbeat/term handling, replication/majority commit, follower catch-up and leader failover, coordination experiments and report draft |

NAM-06 is a shared integration task. The integrated report synthesizes the BIEU-06
and HUY-06 drafts rather than attributing their subsystem work to final assembly.
All members must review the final presentation and contribution description.

## 14. Conclusion

The project demonstrates a scheduler cluster that elects a coordinator, commits
replicated task metadata, dispatches to separate workers, and continues through
the tested worker and scheduler failures. A lost worker leads to conditional
reassignment with stale-result protection; a surviving worker can finish its
original attempt after leader replacement. Restarted followers converge locally,
and an isolated minority cannot commit new task mutations.

The evidence consists of deterministic component tests, separate-JVM integration
scenarios, repeated leader failures, and real Docker demonstrations. It supports
those observed behaviors under the stated assumptions. It does not establish
persistent Raft safety, exactly-once physical execution, or production performance.
Human review, export, rehearsal and submission checks remain necessary.

### Evidence and implementation references

- [Architecture](ARCHITECTURE.md) and [technical specification](TECHNICAL_SPEC.md).
- [NAM-06 runbook and distinct process/Docker batches](NAM-06.md).
- [BIEU-06 worker subsystem synthesis](BIEU-06.md).
- [HUY-06 election/replication experiments and reasoning](HUY-06.md).
- [Wire contract](../common/src/main/proto/scheduler.proto).
- [Task commands](../scheduler-node/src/main/java/vn/edu/hcmut/distsys/scheduler/replication/TaskCommands.java), [replicated log](../scheduler-node/src/main/java/vn/edu/hcmut/distsys/scheduler/replication/ReplicatedTaskLog.java), and [dispatcher](../scheduler-node/src/main/java/vn/edu/hcmut/distsys/scheduler/TaskDispatcher.java).
- [Full-system process test](../worker/src/test/java/vn/edu/hcmut/distsys/worker/FullSystemProcessIT.java), [leader-failure experiment](../worker/src/test/java/vn/edu/hcmut/distsys/worker/LeaderFailoverProcessIT.java), and [combined-failure test](../worker/src/test/java/vn/edu/hcmut/distsys/worker/CombinedFailureProcessIT.java).
