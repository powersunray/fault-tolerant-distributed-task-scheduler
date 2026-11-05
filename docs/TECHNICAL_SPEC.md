# Fault-Tolerant Distributed Task Scheduler — Technical Specification

**Project:** Design and Implementation of a Fault-Tolerant Distributed Task Scheduler with Automatic Leader Election and Failure Recovery  
**Course:** Distributed Systems — HCMUT  
**Team:** Nguyen Viet Nam (2352780), Tran Lam Bieu (2352116), Ho Minh Huy (2352378)  
**Target code freeze:** 2026-11-25  
**Official submission deadline:** 2026-12-12  
**Document status:** Technical Specification v1.1 — implementation baseline aligned with repository as of 2026-10-01

---

## 1. Purpose

This document defines the implementation scope, system model, architecture, communication protocol, leader-election mechanism, replicated task-state model, failure-recovery behavior, testing plan, and acceptance criteria for the mini project.

The project is intentionally scoped as a **small but technically meaningful distributed system**, not as a production scheduler. The priority is to demonstrate core Distributed Systems concepts correctly and visibly:

- RPC-based communication;
- partial failure and timeout-based failure detection;
- automatic leader election;
- replicated scheduler state;
- task reassignment after node failure;
- retry, idempotence, and duplicate suppression;
- crash recovery and continued execution.

---

## 2. Course-Grounded Design Decisions

The design is based on the concepts covered in the course slides.

### 2.1 Leader election

The Coordination chapter defines two essential properties for leader election:

- **Safety:** at most one leader at a given time;
- **Liveness:** the election eventually completes.

The same chapter presents the Bully algorithm, where processes have unique IDs and higher-ID processes take priority during an election.

### 2.2 Why this project will not use plain Bully as the final protocol

Bully is a useful baseline and may be implemented in an isolated experiment, but the final scheduler will use a **Raft-inspired election mechanism** because the Consensus chapter directly introduces:

- follower / candidate / leader roles;
- election terms;
- heartbeat timeouts;
- one vote per node per term;
- majority quorum for electing a leader;
- the need to prevent split-brain behavior.

The project does **not** claim to implement full production-grade Raft. It implements the subset required for:

1. leader election;
2. leader heartbeats;
3. replicated scheduler-state log;
4. majority-based commit of scheduler metadata;
5. follower catch-up after recovery.

Not included: dynamic cluster membership, log compaction/snapshots, Byzantine fault tolerance, advanced persistent-storage guarantees, or formal verification.

### 2.3 Replication and retries

The Replication chapter emphasizes that replicas must remain consistent when data changes, and that retry semantics interact with idempotence and duplicate requests.

Therefore:

- task metadata is replicated across scheduler-capable nodes;
- task IDs are globally unique;
- state updates carry monotonically ordered log indices;
- task attempts carry attempt numbers;
- `client_request_id` idempotency is represented in replicated task state: matching
  committed submissions retain the same logical task after leader failover, while
  conflicting payloads under the same key return `INVALID_ARGUMENT`;
- repeated/stale worker results are ignored safely.

This is not persistent durability across simultaneous majority loss/restart:
task state, log, terms and votes remain in memory (section 10.6).

The execution model is therefore best described as:

> **at-least-once task execution with scheduler-side deduplication of task state/results**

The project does not claim true end-to-end exactly-once execution for arbitrary side-effecting tasks.

---

## 3. Scope

### 3.1 Core scope — required for project completion

The final system must support all of the following:

1. Start a fixed cluster of at least **3 scheduler-capable nodes**.
2. Accept task submissions from a client.
3. Maintain a replicated task queue/state across the cluster.
4. Elect exactly one leader per election term using a quorum-based protocol.
5. Send periodic heartbeats from leader to followers.
6. Detect leader failure using election timeout.
7. Detect worker/node failure using missed health acknowledgements / RPC failures.
8. Assign pending tasks to healthy worker-capable nodes.
9. Requeue unfinished tasks after worker failure.
10. Reject stale or duplicate task results.
11. Continue scheduling after leader failure and re-election.
12. Allow a restarted node to rejoin as a follower and catch up with committed scheduler state.
13. Run the cluster reproducibly using Docker Compose.
14. Provide automated unit and integration tests for major failure scenarios.

### 3.2 Stretch goals — only after core scope is stable

The following are optional and must not delay the core project:

- persistent local write-ahead log;
- task-state snapshots / log compaction;
- network-partition fault injection UI/script;
- simple scheduling policies beyond round-robin;
- Lamport timestamps for distributed event tracing;
- web dashboard;
- performance experiments at larger node counts;
- separate Bully-election comparison experiment.

### 3.3 Explicit non-goals

The project will not attempt to implement:

- full Kubernetes-style scheduling;
- full Apache Spark/Hadoop execution semantics;
- Byzantine fault tolerance;
- arbitrary dynamic membership;
- multi-datacenter deployment;
- distributed transactions across external services;
- exactly-once execution for non-idempotent external side effects;
- production security/authentication.

---

## 4. Technology Stack

### 4.1 Language

**Java 21 LTS**

Rationale:

- suitable for concurrent and networked systems;
- strong gRPC/Protobuf ecosystem;
- mature testing/tooling;
- appropriate for backend/distributed-system engineering;
- reduces project risk compared with learning a new language during the implementation period.

### 4.2 Communication

**gRPC + Protocol Buffers**

Primary reasons:

- directly reflects the RPC concepts studied in the Communication chapter;
- strongly typed service contracts;
- explicit request/response message formats;
- convenient deadlines/timeouts and status handling;
- appropriate for node-to-node communication.

REST is not required for the core system. A REST gateway may be added only as a stretch goal.

### 4.3 Build and runtime

- Maven multi-module project
- Docker
- Docker Compose
- JUnit 5
- Awaitility or equivalent library for asynchronous integration assertions
- SLF4J + Logback for structured logs

Exact dependency versions should be pinned during repository setup.

---

## 5. System Model and Assumptions

### 5.1 Failure model

Core implementation assumes **crash-stop / crash-recovery failures**.

A node may:

- stop responding;
- crash during task execution;
- restart later and rejoin.

Byzantine behavior is out of scope.

### 5.2 Timing model

The implementation assumes a **partially synchronous environment** for progress:

- messages may be delayed;
- timeouts may occasionally fire late;
- eventually, communication among healthy nodes becomes sufficiently timely for leader election and task scheduling to make progress.

Safety must not depend on exact clock synchronization.

### 5.3 Membership

Core cluster membership is static.

Default configuration:

- `node-1`
- `node-2`
- `node-3`

Every node knows the addresses and IDs of all other scheduler-capable nodes.

Minimum recommended cluster size: **3 nodes**.

### 5.4 Scheduler and worker process roles

The implementation uses **separate scheduler-node and worker processes**.

Every scheduler node can be in exactly one coordination role:

- `FOLLOWER`
- `CANDIDATE`
- `LEADER`

Scheduler nodes participate in leader election, scheduler-state replication, majority commit, client coordination, and task dispatch.

Workers do **not** participate in scheduler leader election. Workers register with the current scheduler leader, send worker heartbeats, execute assigned tasks, and report results.

The final core topology is:

- at least **3 scheduler nodes** for quorum-based election and replicated scheduler state;
- at least **3 worker processes** for task execution and worker-failure recovery;
- one client process/tool for submission and status queries.

This separation matches the actual Maven modules `scheduler-node` and `worker` and makes coordination/replication concerns independent from task execution.

---

## 6. High-Level Architecture

```text
                         +------------------+
                         |      Client      |
                         +--------+---------+
                                  |
                           Submit / Query
                                gRPC
                                  |
                                  v
           +---------------- Scheduler Cluster ----------------+
           |                    |                    |
           v                    v                    v
   +---------------+    +---------------+    +---------------+
   | Scheduler 1   |    | Scheduler 2   |    | Scheduler 3   |
   | F/C/L role    |    | F/C/L role    |    | F/C/L role    |
   | Replicated    |<-->| Replicated    |<-->| Replicated    |
   | task state    |    | task state    |    | task state    |
   +-------+-------+    +---------------+    +---------------+
           |
           | current leader dispatches tasks
           v
        +---------------------- Worker Pool ----------------------+
        |                         |                         |
        v                         v                         v
  +-------------+           +-------------+           +-------------+
  | Worker 1    |           | Worker 2    |           | Worker 3    |
  | Execute     |           | Execute     |           | Execute     |
  | Heartbeat   |           | Heartbeat   |           | Heartbeat   |
  | Report      |           | Report      |           | Report      |
  +-------------+           +-------------+           +-------------+
```

A scheduler follower may later become candidate and then leader. Workers remain execution processes and never become scheduler leaders.

The Docker Compose setup starts three scheduler containers and three workers. Each scheduler receives its node ID, port, and peer list through environment variables (section 9.6); election and replication between them are implemented in later tasks.

---

## 7. Main Components

### 7.1 Client

Responsibilities:

- submit task;
- query task status;
- query current cluster status;
- follow leader hints when contacting a follower;
- retry a submission using the same `client_request_id` and payload if the response is lost.

### 7.2 Scheduler / Leader

Responsibilities:

- accept client task submissions;
- append scheduler-state events to replicated log;
- commit state changes after quorum acknowledgement;
- maintain task queue;
- select healthy workers;
- dispatch tasks;
- monitor node liveness;
- requeue tasks from failed workers;
- reject stale task results.

### 7.3 Scheduler Follower

Responsibilities:

- receive scheduler heartbeats and replicated log entries;
- maintain local replicated scheduler state;
- vote during election;
- become candidate on election timeout;
- rejoin and catch up after restart.

A scheduler follower does not execute worker tasks.

### 7.4 Worker

Responsibilities:

- register with the current scheduler leader;
- send periodic worker heartbeats;
- accept a task assignment;
- execute deterministic demo tasks;
- return result with `taskId` and `attempt`;
- avoid changing replicated scheduler state directly.

Recommended initial task types:

- `PRIME_COUNT(rangeStart, rangeEnd)`
- `FIBONACCI(n)` with safe input bounds
- `SLEEP(durationMs)` only for deterministic failure/testing scenarios

---

## 8. Task Model

### 8.1 Task identity

Each submission includes a globally unique `client_request_id` (UUID recommended).
The scheduler generates the internal `task_id`. A duplicate key with the same
payload returns the existing task within that scheduler's repository; conflicting
payload reuse is rejected. Until HUY-04 replication exists, this idempotency is
process-local and does not extend across leader changes or scheduler restarts.

### 8.2 Task states

```text
PENDING
   |
   v
ASSIGNED
   |
   v
RUNNING
   |
   +-----------> COMPLETED
   |
   +-----------> PENDING      (worker failure / retry)
   |
   +-----------> FAILED       (retry limit or terminal error)
```

Recommended task record:

```text
TaskRecord {
    taskId
    taskType
    payload
    status
    attempt
    assignedNodeId
    result
    createdAt
    updatedAt
}
```

### 8.3 Attempt number

A new task starts at attempt **0**. An atomic `PENDING -> ASSIGNED` claim consumes
the next execution attempt: the first assignment uses **1**, and each subsequent
assignment increments the stored attempt. Requeue itself clears ownership and
retains the consumed attempt; it does not increment it.

Example:

```text
Task A, attempt 1 -> Worker 2
Worker 2 crashes
Task A -> PENDING
Task A, attempt 2 -> Worker 3
```

If Worker 2 later returns the result for attempt 1, the leader rejects it as stale.

This prevents an old worker response from overwriting the current scheduler state.

### 8.4 Assignment attempt limit (NAM-04)

`MAX_TASK_ATTEMPTS` is a positive integer, default **3**, counting the initial
assignment as well as subsequent assignments. An explicitly blank, non-numeric,
zero, negative, or overflowing value is invalid; surrounding whitespace is trimmed.
This budget includes delivery attempts whose RPC fails or whose worker rejects the
assignment, because a transport error cannot establish whether execution began.

`TaskRetryPolicy` is parsed once by the scheduler and injected into its dispatcher.
Under the repository monitor, bounded claims check eligibility and the current
attempt before mutation. When a `PENDING` task has consumed the configured budget,
it becomes terminal `FAILED` with an exhaustion diagnostic, retaining its attempt
count. No assignment RPC is sent and no attempt beyond the maximum is generated.
Dispatch also applies exhaustion when no healthy worker is available. The internal
two-argument claim API remains unrestricted for lower-level/test use; production
dispatch uses the policy-aware overload.

A worker-reported execution error (`success=false`) remains terminal `FAILED`,
regardless of remaining budget. It is not automatically treated as a retryable
infrastructure failure. At-least-once physical execution remains possible; exactly
one terminal result for the current logical attempt may be applied, and only while
the task is `RUNNING` and worker ID/attempt both match.

---

## 9. Leader Election Protocol

### 9.1 Selected approach

Use a **Raft-inspired quorum-based election**, not plain Bully.

### 9.2 Persistent/replicated election fields

Each node maintains:

```text
currentTerm
votedFor
role
leaderId
lastHeartbeatTime
```

For log-aware voting it also tracks:

```text
lastLogIndex
lastLogTerm
```

Implementation (`CoordinationState` in `scheduler-node`): `role`, `currentTerm`, `votedFor`, and `leaderId` are guarded by a single lock and change only through atomic transition methods (`becomeCandidate`, `observeTerm`, `acceptLeader`, `becomeLeader`). Readers that need several fields together take a `CoordinationSnapshot` under the same lock. No RPC is made while the lock is held.

Known limitation — persistence: `currentTerm` and `votedFor` are kept in memory only. Raft requires both to be written to stable storage before a node replies to any RPC. Without that, a node that votes, crashes, and restarts within the same term can vote again for a different candidate, so two candidates could each collect a majority and two leaders could exist in one term. In this project, a restarted node starts at term 0 and adopts the current term from the first message it receives; the double-vote window only exists if the restart happens before that term ends. This limitation is accepted for the mini-project scope and is listed in the report.

### 9.3 Election behavior

1. Every node starts as `FOLLOWER`.
2. Leader sends periodic heartbeat messages.
3. If follower does not receive leader heartbeat before its randomized election timeout:
   - increment `currentTerm`;
   - become `CANDIDATE`;
   - vote for itself;
   - send `RequestVote` RPC to all peers.
4. A node grants at most one vote per term.
5. Candidate becomes leader only after receiving votes from a majority of the cluster.
6. New leader immediately starts heartbeat/AppendEntries messages.
7. Any node receiving a message with a higher term updates its term and becomes follower.
8. A candidate that fails to get a majority waits for another randomized timeout and retries.

Implementation (`ElectionManager`, HUY-02 and HUY-03): all eight steps are implemented. Details:

- the election timer is re-armed with a new random delay in `[ELECTION_TIMEOUT_MIN_MS, ELECTION_TIMEOUT_MAX_MS]` whenever an election starts, whenever the node grants a vote, and whenever it accepts `AppendEntries` from a leader; a timeout on a leader is ignored;
- votes for one election are collected as a set of voter IDs, so a repeated response is counted once; majority = `(cluster size / 2) + 1` with cluster size = peers + 1;
- leadership is taken only if the node is still candidate in the election's term (`becomeLeader(term)`), so votes arriving after a newer term was seen are ignored;
- a new leader runs an `AppendEntries` round immediately and then every `HEARTBEAT_INTERVAL_MS`; a request with no entries is the heartbeat, and each round first checks that the node is still leader of that term and otherwise stops the loop;
- a heartbeat with an older term is rejected and answered with the receiver's term; a heartbeat with an equal or newer term makes the receiver a follower of the sender (a candidate of the same term keeps its self-vote);
- any request or response carrying a higher term makes the node adopt it and step down, including a leader receiving a heartbeat reply from a node that has moved on;
- coordination RPCs carry a deadline of `min(HEARTBEAT_INTERVAL_MS, ELECTION_TIMEOUT_MIN_MS / 2)`; an unanswered request counts as no vote or no acknowledgement (peer suspected unreachable).

Right after startup, two nodes can time out within milliseconds of each other and run back-to-back elections before the first leader's heartbeat arrives; this is normal and settles within one election timeout.

HUY-03 first used a separate `SendHeartbeat` RPC. HUY-04 folded it into `AppendEntries` (section 13.2), so a heartbeat also carries `prev_log_index`, `prev_log_term` and `leader_commit`.

### 9.4 Voting rule

A vote is granted only if:

- candidate term is not older than receiver term;
- receiver has not already voted for another node in that term;
- candidate's replicated log is at least as up-to-date as the receiver's log.

Implementation: `ElectionManager.handleRequestVote` compares the candidate's `last_log_term` and `last_log_index` with this node's log (last term first, then length) and passes the answer to `CoordinationState.handleVoteRequest`, all under the coordination monitor. A higher term in the request is adopted even if the vote is refused.

### 9.5 Default timing configuration

Initial local-development defaults:

```text
heartbeatInterval     = 500 ms
electionTimeout       = randomized 1500-3000 ms
workerFailureTimeout  = 3000 ms
```

All values must be configurable through environment variables or application configuration.

These are engineering defaults, not theoretical guarantees.

### 9.6 Scheduler node configuration

Each scheduler node reads its configuration from environment variables at startup (`SchedulerConfig.parse` in `scheduler-node`). Invalid configuration stops the process before it serves any RPC (fail fast) with a `ConfigException` naming the offending variable.

| Variable | Required | Default | Format / allowed values |
|---|---|---|---|
| `NODE_ID` | yes | — | non-blank string, unique in the cluster |
| `PORT` | no | `50051` | integer 1–65535 |
| `PEER_LIST` | yes | — | comma-separated `id@host:port` entries for every *other* scheduler node |
| `HEARTBEAT_INTERVAL_MS` | no | `500` | positive integer |
| `ELECTION_TIMEOUT_MIN_MS` | no | `1500` | positive integer |
| `ELECTION_TIMEOUT_MAX_MS` | no | `3000` | positive integer |
| `COMMIT_TIMEOUT_MS` | no | `3000` | positive integer |

Example for `node-1` in a 3-node cluster:

```text
NODE_ID=node-1
PORT=50051
PEER_LIST=node-2@scheduler-2:50051,node-3@scheduler-3:50051
```

Validation rules:

- a blank value (empty or whitespace only) is treated as missing: required variables fail, optional variables fall back to their default;
- numeric values are trimmed and must parse as integers within the allowed range;
- `PEER_LIST` entries are trimmed; an empty entry (for example a trailing comma), a missing `@` or `:`, a blank id/host/port, or an extra separator is rejected;
- a peer port follows the same 1–65535 rule as `PORT`;
- `PEER_LIST` must not contain this node's own `NODE_ID`, and peer IDs must be unique;
- `ELECTION_TIMEOUT_MIN_MS < ELECTION_TIMEOUT_MAX_MS`;
- `HEARTBEAT_INTERVAL_MS < ELECTION_TIMEOUT_MIN_MS`.

The last four rules are enforced in the `SchedulerConfig` record constructor, so they hold for every instance, not only for configurations parsed from the environment.

Rationale:

- **Self or duplicate peers break quorum.** The cluster size, and therefore the majority, is derived from `PEER_LIST`. A node listed in its own peer list counts itself twice, so the cluster looks larger than it is and the majority becomes unreachable after a single failure. A duplicate peer ID lets one node's vote be counted twice, which can produce a false majority and two leaders in one term. Votes are additionally counted as a set of voter IDs, so a duplicate response can never count twice.
- **`MIN < MAX`.** Each election round picks a new random timeout in `[MIN, MAX]`. Randomization makes it unlikely that two nodes time out together, so split votes do not repeat round after round. `MIN == MAX` would remove the randomness.
- **Heartbeat shorter than `MIN`.** A follower that waits less than one heartbeat interval times out between heartbeats from a healthy leader and starts unnecessary elections, raising the term on every round.
- **Single values only need to be positive.** 1500–3000 ms is the *default* window, not a limit. Fast test configurations (for example 150–300 ms), slow environments, and slowed-down demos are all legitimate. The safety-relevant rules are relations between values, which are checked above.
- **No enforced safety margin.** Only the strict inequalities are enforced. A configuration such as heartbeat 1499 ms with `MIN` 1500 ms is accepted, even though one slightly late heartbeat would then trigger an election. Choosing a comfortable margin (typically `MIN` of several heartbeats) is left to the operator; the defaults use a 3x margin.

---

## 10. Scheduler-State Replication

### 10.1 Replicated log

The leader maintains an ordered log of scheduler events.

Example event types:

```text
TASK_SUBMITTED
TASK_ASSIGNED
TASK_RUNNING
TASK_COMPLETED
TASK_REQUEUED
TASK_FAILED
```

Each log entry contains:

```text
LogEntry {
    index
    term
    eventType
    taskId
    eventPayload
}
```

### 10.2 Replication process

For every scheduler-state change:

1. leader appends log entry locally;
2. leader sends `AppendEntries` to followers;
3. followers append the entry if log consistency checks succeed;
4. leader waits for majority acknowledgement;
5. entry becomes committed;
6. committed event is applied to local task state machine;
7. updated commit index is propagated to followers.

### 10.3 Follower catch-up

A restarted or lagging follower must be able to request/receive missing log entries until its committed scheduler state matches the leader.

Snapshotting is not required in the core scope.

### 10.4 Why majority commit is required

A scheduler-state transition must not be treated as durable merely because the old leader observed it locally. Replicating to a majority makes it possible for the next valid leader to recover committed scheduler state from the surviving quorum.

### 10.5 Implementation (HUY-04)

`ReplicatedTaskLog` in `scheduler-node` implements sections 10.1-10.3. Every scheduler-state change follows one path: `TaskCommands` builds an event, `ReplicatedTaskLog.propose` appends it, and the repository changes only when the entry commits and `TaskEventApplier` applies it.

**Events are settled and conditional.** The leader decides every generated value before appending (task ID, timestamp, attempt number), so applying an entry on any node gives the same result. Each event carries the condition under which it takes effect, for example `TaskRequeuedEvent` applies only if the task still has the expected status, worker and attempt. Two decisions made from the same view therefore cannot both win: the first in the log takes effect and the second has no effect, on every node. A rejected event still occupies its log index.

**Commit before acting.** `SubmitTask` and worker reports are answered after commit. `TaskDispatcher` delivers an assignment only after the assignment commits, so a new leader knows that attempt number was consumed. The wait never holds a lock.

**Rules:**

- a follower accepts entries only if it holds `prev_log_index` with `prev_log_term`; a conflicting suffix is removed, matching entries are kept, and overwriting a committed entry is refused as a safety violation;
- a follower's commit index becomes `min(leader_commit, prev_log_index + entries sent)`, never more than this request verified;
- the leader commits index N only if a majority holds N and N has the leader's current term. Older entries commit together with a later entry of the current term (Raft section 5.4.2);
- a new leader appends a no-op entry in the same step as becoming leader, so its term has something to commit. It serves `GetTaskStatus` (`UNAVAILABLE` until then) and dispatches only after the no-op commits, because only then does it hold everything committed earlier;
- a rejection carries the follower's `last_log_index`, which moves `nextIndex` straight to what the follower lacks. If that is below the leader's `matchIndex`, the follower restarted and lost its log, so `matchIndex` is lowered too. Entries go in batches of at most 100, one request per peer at a time.

**Result unknown.** If no majority confirms within `COMMIT_TIMEOUT_MS`, the proposal fails but its entry may still commit later. Clients get `UNAVAILABLE` and retry with the same `client_request_id`; workers get `UNAVAILABLE` and retry the report; a timed-out assignment logs a conditional requeue behind itself, so it cannot stay `ASSIGNED` with no delivery. A worker report that repeats one already committed may be answered `accepted=false`.

**Locks.** Log state shares the `CoordinationState` monitor, so role, term and log change together. Lock order is coordination -> registry -> repository. RPCs and future completions run outside these locks.

### 10.6 Known limitations

- **No persistence.** The log, like `currentTerm` and `votedFor` (section 9.2), is in memory. A restarted node rejoins empty and is caught up by the leader. This protects committed state against failure of a minority of nodes that stay down or rejoin one at a time. It does not protect against a majority restarting at once: all copies of a committed entry can be lost. A restarted node may also have acknowledged an entry and then forgotten it, so a majority acknowledgement is weaker than in Raft, which writes to stable storage first. This limitation is accepted for the project scope and is listed in the report.
- **No compaction.** The log grows for the life of the process; snapshotting is out of scope (section 10.3).
- **Leader reads may be stale when cut off.** A leader cut off from the majority still answers `GetTaskStatus` from its committed state until it sees a higher term. Reads do not go through the log. Mutations cannot commit there.
- **Worker registry is not replicated.** A new leader knows only the workers that registered with it, so it treats other owners as lost (section 12.3).

---

## 11. Failure Detection

### 11.1 Leader failure

Followers use leader heartbeat timeout.

No heartbeat within election timeout -> leader is **suspected** -> start election.

The system should use the wording "suspected failure" in logs/documentation because timeout does not prove physical failure.

Implementation (HUY-03): a leader that crashes or is cut off stops sending heartbeats; the first follower whose randomized election timeout expires logs `election timeout, leader suspected` and starts an election, and the remaining majority elects a new leader in a higher term. If the old leader comes back, the first higher-term message it sees (a heartbeat reply or the new leader's heartbeat) makes it step down and follow the new leader. A leader that is cut off from the majority keeps believing it leads until it hears a higher term; it cannot commit anything without a majority, and the optional quorum-loss step-down of section 16 is not implemented.

### 11.2 Follower/worker failure

The leader marks a node unavailable when:

- heartbeat/AppendEntries acknowledgement is missing for the configured timeout; or
- task-dispatch RPC fails repeatedly / deadline expires.

Any task assigned to the unavailable worker becomes eligible for requeue.

### 11.3 Recovery

On node restart:

1. node starts as follower;
2. discovers current term/leader through peer communication;
3. receives missing replicated log entries;
4. becomes available for new task assignments only after catch-up.

---

## 12. Task Recovery Semantics

### 12.1 Worker crashes before task completion

Implemented BIEU-04 behavior:

```text
Worker failure detected
        -> exact observed ASSIGNED/RUNNING task becomes PENDING (attempt retained)
        -> next claim consumes the next attempt and assigns another healthy worker
           OR marks the task FAILED if its attempt budget is already exhausted
```

NAM-04 exposes `requeueForRetry(observation)` under the repository monitor. Only an
exact current `ASSIGNED`/`RUNNING` snapshot is eligible. A delayed observation cannot
overwrite a progressed, newer-assignment, already recovered, or terminal snapshot.
BIEU-04 scans unfinished snapshots before each dispatch cycle and calls this hook
only while leader and while the owner is still `UNAVAILABLE`. Lock order is
coordination -> registry -> repository. Heartbeat/re-registration before the check
prevents recovery. `SUSPECTED` and unknown workers are skipped. Recovery uses the
existing `DISPATCH_INTERVAL_MS`; bounded in-flight assignment calls may delay scans.

BIEU-05 measures real worker kill/restart using a fixed in-process leader. NAM-06
adds real three-scheduler failure scenarios and leader-aware worker routing, with
recovery through committed task events. Incarnation fencing remains absent: a
worker restart before recovery may hide lost execution under the same ID. See
`docs/BIEU-04.md` and the NAM-06 runbook.

### 12.2 Result arrives after reassignment

Result contains:

```text
taskId
attempt
workerNodeId
```

The scheduler accepts a result only if its worker ID and positive attempt match the
current task ownership and the current task is `RUNNING`. The check and terminal
update are atomic, so two competing terminal reports cannot both commit.

Otherwise the result is rejected (`accepted=false`) and logged as
`STALE_RESULT_IGNORED`, including task ID, worker ID, reported attempt, and the
current attempt/state observed by that atomic check. Rejection leaves state,
result, worker, attempt, and timestamps unchanged. Duplicate results after
`COMPLETED` or `FAILED` are rejected even if their output is identical.

### 12.3 Leader crashes during scheduling

After a new leader is elected:

1. rebuild task state from committed replicated log;
2. identify tasks in `ASSIGNED` or `RUNNING` state whose worker ownership cannot be confirmed;
3. move them to `PENDING` using a new committed event;
4. reschedule them;
5. continue normal execution.

Duplicate physical computation is acceptable; duplicate committed task completion is not.

Implementation (HUY-05): steps 1 and 5 follow from the replicated log. Every node applies committed entries as they commit, and a new leader's no-op commits anything it holds from older terms before it dispatches or serves status (section 10.5). `TaskDispatcher` does steps 2-4:

- the first dispatch cycle of a term takes a snapshot of unfinished tasks. Dispatch has not run yet in that term, so these are exactly the tasks an earlier leader assigned;
- after a grace period of `WORKER_FAILURE_TIMEOUT_MS`, which lets workers re-register or start, each snapshot task that has not changed is decided as follows, under the same lock order as worker recovery:

| Inherited task | Decision | Why |
|---|---|---|
| `ASSIGNED`, any worker | requeue | the old leader may have died before delivering, and nothing else would ever recover it |
| `RUNNING`, worker unknown here | requeue | the worker registry is not replicated, and worker recovery skips unknown workers |
| `RUNNING`, worker known here | keep | worker recovery watches its liveness from now on |

The requeue is the same conditional `TaskRequeuedEvent` that worker recovery uses, so the attempt is retained and the next claim applies the retry budget. If its outcome is unconfirmed, the task stays on the list and the next cycle tries again. Leading again in a later term starts a new snapshot and grace period.

A wrong decision is safe but not free. A worker that is alive but unknown to this leader, or that holds the task in its queue past the grace period, loses the task: duplicate computation is possible, and the old attempt's start or result is rejected as stale. Each new claim of such a task consumes an attempt, so repeated failovers can take a task to `FAILED`.

---

## 13. RPC/API Specification

The following service split is recommended.

### 13.1 ClientSchedulerService

```proto
service ClientSchedulerService {
  rpc SubmitTask(SubmitTaskRequest) returns (SubmitTaskResponse);
  rpc GetTaskStatus(GetTaskStatusRequest) returns (GetTaskStatusResponse);
  rpc GetClusterStatus(GetClusterStatusRequest) returns (GetClusterStatusResponse);
}
```

NAM-05 implementation for `SubmitTask` and `GetTaskStatus`:

- a follower/candidate returns gRPC `FAILED_PRECONDITION` with exact description `NOT_LEADER`;
- if a leader is known, ASCII trailing metadata `leader-id` contains that scheduler ID; otherwise the trailer is absent;
- no normal response or server-supplied host/port accompanies the error;
- `LeaderRouting` in `common` defines the shared Java contract; `scheduler.proto` is unchanged;
- the leader preserves input validation, process-local submission idempotency, and `NOT_FOUND` status-query behavior;
- a successful submission reports the serving leader's own ID in `leader_id`.

Status queries are leader-routed because followers have independent repositories;
they must not return misleading local `NOT_FOUND`. The short role check and local
repository access share the coordination monitor; no RPC response is sent while
that monitor is held.

### 13.1.1 Client endpoints and bounded retries (NAM-05)

`SCHEDULER_ADDRESSES` is an ordered mapping encoded as
`node-1@localhost:50051,node-2@localhost:50052,node-3@localhost:50053`, which is also
the local-development default. IDs are nonblank and unique; hosts are nonblank
hostnames/IPv4 addresses and ports are 1..65535. Entry/field whitespace is trimmed;
malformed, duplicate, and empty entries are rejected. These are client-reachable
addresses, independent of scheduler `PEER_LIST` and Docker-internal peer ports.

`LeaderAwareTaskClient` owns one channel per configured endpoint. It caches a
successful leader, prioritizes configured leader hints from trailing metadata,
and probes remaining endpoints in configured order when hints are absent, unknown,
stale, or unreachable. Each endpoint is tried at most once per fallback round.
Only `NOT_LEADER`, `UNAVAILABLE`, and `DEADLINE_EXCEEDED` trigger retry; application
errors such as `INVALID_ARGUMENT` or leader-side `NOT_FOUND` propagate immediately.

Timing configuration (positive integer milliseconds, at most one day; blank values
are invalid):

| Variable | Default | Meaning |
|---|---|---|
| `CLIENT_RPC_TIMEOUT_MS` | `1000` | Per-RPC deadline, capped by the remaining retry window |
| `CLIENT_RETRY_TIMEOUT_MS` | `10000` | Total budget per submission/query; covers the default 1500–3000 ms election timeout |
| `CLIENT_RETRY_BACKOFF_MS` | `200` | Delay after a complete fallback round |

Every retry sends the same immutable request, including `client_request_id` and
payload. Retry-window exhaustion returns `DEADLINE_EXCEEDED`. The same client
instance can discover another leader without configuration changes; `close()`
shuts down all channels. This provides client routing failover, not replicated
task-state failover: an old leader's tasks may be absent on the new leader, and a
request accepted before a lost response/leader crash may be recreated on a new
leader despite reusing its idempotency key. HUY-04 must supply replicated state
and cluster-wide deduplication; NAM-05 does neither.

### 13.1.2 Dispatcher authority and integration limits (NAM-05)

Production dispatch uses the shared `CoordinationState` through `LeaderAuthority`.
Followers/candidates do not claim, increment attempts, send assignments, or fail
exhausted tasks. Short exhaustion/claim operations share the role monitor so
step-down cannot interleave with those mutations. The dispatcher rechecks authority
before delivery and conditionally requeues an unchanged claim if step-down is
observed. No network call holds the coordination monitor. A role change after the
final check can still race delivery: worker assignments have no term fencing yet.
No quorum-loss step-down, replicated log, or majority commit is introduced.

NAM-06 Phase 1 extends worker routing to the full `SCHEDULER_ADDRESSES` list
(section 13.3). Workers re-register with a ready leader and reconstruct its local,
ephemeral worker registry; registry replication is not required. Deprecated
single-endpoint worker configuration cannot follow leader changes.

### 13.2 CoordinationService

```proto
service CoordinationService {
  rpc RequestVote(RequestVoteRequest) returns (RequestVoteResponse);
  rpc AppendEntries(AppendEntriesRequest) returns (AppendEntriesResponse);
}
```

`AppendEntries` is used for both:

- heartbeat when no log entries are included;
- replicated scheduler-state updates when entries are included.

Implemented as `SchedulerCoordinationService` in `scheduler.proto`, with `VoteRequest`/`VoteResponse`. HUY-04 removed the unimplemented `ReplicateTaskState` and the separate scheduler `SendHeartbeat`; no module outside `scheduler-node` used them. `AppendEntriesResponse` returns `last_log_index` rather than `match_index`, because the leader computes the match from the request it sent. NAM-06 Phase 1 distinguishes worker report routing failure (`NOT_LEADER`) from commit uncertainty (`UNAVAILABLE`), as specified below.

### 13.3 WorkerService

NAM-06 Phase 1 enforces ready-leader authority for all `WorkerSchedulerService`
RPCs. Followers/candidates/unready leaders return `FAILED_PRECONDITION` with exact
description `NOT_LEADER` and optional ASCII `leader-id` metadata; an unready leader
omits a self-hint. Registration/heartbeat mutate only the ready leader's ephemeral
registry. An unknown-worker heartbeat returns `accepted=false`, meaning re-register
on that same leader. Task reports go through `TaskCommands` and majority commit:
`NotLeaderException` maps to `NOT_LEADER`, commit timeout to `UNAVAILABLE`, and
unexpected failures to `INTERNAL`. A committed stale/duplicate report returns
`accepted=false`; workers do not seek another scheduler after that response.

Workers share one routing client, leader cache, and single-flight registration
state. `SCHEDULER_ADDRESSES` uses the client endpoint syntax/default from section
13.1.1. Explicit legacy host/port configuration is supported only as deprecated
single-endpoint mode, and cannot be combined with the address list. Retry timing
remains worker-specific. Heartbeats use one bounded routing round per cycle;
registration/reports retry transient failures with interruptible backoff while
the worker lives. Each report is constructed once and retains task/worker/attempt,
success, and result across retries. No replicated task state is written by routing.

During takeover grace, ordinary worker recovery defers only inherited ownership
observations still covered by grace, including retained unavailable registry entries.
Assignments made by the current leader are not protected by an older attempt's
grace. Registration cannot roll back a recovery event already proposed/committed.

```proto
service WorkerService {
  rpc AssignTask(AssignTaskRequest) returns (AssignTaskResponse);
  rpc ReportTaskResult(TaskResultRequest) returns (TaskResultResponse);
}
```

Implementation may combine services into one server process per node while keeping the interfaces logically separated.

---

## 14. Suggested Protobuf Data Model

Illustrative only; exact syntax belongs in `/proto`.

```text
TaskSpec
- task_id
- task_type
- payload

TaskState
- task_id
- status
- attempt
- assigned_node_id
- result

RequestVoteRequest
- term
- candidate_id
- last_log_index
- last_log_term

RequestVoteResponse
- term
- vote_granted

AppendEntriesRequest
- term
- leader_id
- prev_log_index
- prev_log_term
- entries[]
- leader_commit

AppendEntriesResponse
- term
- success
- match_index

AssignTaskRequest
- task
- attempt

TaskResultRequest
- task_id
- attempt
- worker_node_id
- success
- result
```

---

## 15. Safety and Liveness Invariants

The implementation and tests should explicitly target the following invariants.

### 15.1 Election safety

For a given term, at most one node becomes leader.

### 15.2 Leader authority

Only the current leader may accept scheduler-state mutations from clients or dispatch new task assignments.

### 15.3 Replicated-state safety

A task-state transition is considered committed only after majority acknowledgement.

### 15.4 Task completion safety

A task may have multiple physical execution attempts, but only the current valid attempt may commit the task's final result.

### 15.5 Duplicate submission safety

Submitting the same `client_request_id` and payload more than once to the same
scheduler repository does not create multiple logical tasks. Cluster-wide
deduplication across leader changes requires HUY-04 replicated state and is not
provided by NAM-05 client retries alone.

### 15.6 Liveness under assumptions

If a majority of nodes are alive and communication eventually stabilizes:

- an election eventually chooses a leader;
- pending tasks are eventually scheduled to an available worker;
- cluster operation resumes after a crash.

---

## 16. Network Partition Behavior

The core protocol should be designed so that a partition without a majority cannot elect a valid leader or commit new scheduler-state entries.

For a 3-node cluster:

```text
Partition A: 2 nodes -> can elect/commit
Partition B: 1 node  -> cannot elect/commit
```

Explicit automated partition injection is a stretch goal, but the protocol logic must not assume that all nodes are always mutually reachable.

If an old leader loses contact with a quorum, it must stop committing new state. The implementation may proactively step it down after a configurable quorum-loss timeout.

---

## 17. Logging and Observability

Every important event should be logged in a machine-readable and human-readable form.

Required fields where applicable:

```text
timestamp
nodeId
role
term
eventType
taskId
attempt
peerId
```

Important events:

- `NODE_STARTED`
- `ROLE_CHANGED`
- `ELECTION_STARTED`
- `VOTE_GRANTED`
- `LEADER_ELECTED`
- `HEARTBEAT_TIMEOUT`
- `TASK_SUBMITTED`
- `TASK_ASSIGNED`
- `TASK_COMPLETED`
- `TASK_REQUEUED`
- `STALE_RESULT_IGNORED`
- `NODE_UNAVAILABLE`
- `NODE_REJOINED`

A web dashboard is unnecessary for the core project; Docker logs plus a CLI status command are sufficient.

---

## 18. Repository Structure

Current Maven multi-module structure:

```text
fault-tolerant-distributed-task-scheduler/
├── README.md
├── pom.xml
├── docker-compose.yml
├── .gitignore
├── docs/
│   ├── TECHNICAL_SPEC.md
│   ├── ARCHITECTURE.md
│   ├── CURRENT_STATUS.md
│   ├── ONBOARDING.md
│   └── TEAM_PLAN.md
├── common/
│   ├── pom.xml
│   └── src/main/proto/scheduler.proto
├── scheduler-node/
│   ├── Dockerfile
│   └── src/main/java/...
├── worker/
│   ├── Dockerfile
│   └── src/main/java/...
└── client/
    └── src/main/java/...
```

Additional test/scripts directories may be introduced as implementation progresses.

---

## 19. Git Workflow

Recommended lightweight workflow for a 3-person team:

```text
main
  └── develop
       ├── feature/<name>
       ├── feature/<name>
       └── fix/<name>
```

Rules:

- no direct feature commits to `main`;
- feature branches merge to `develop` by pull request;
- at least one teammate reviews non-trivial PRs;
- `main` contains stable milestone versions;
- tag important milestones, for example:
  - `v0.1-basic-scheduling`
  - `v0.2-worker-recovery`
  - `v0.3-leader-election`
  - `v0.4-state-replication`
  - `v1.0-final`

---

## 20. Testing Strategy

### 20.1 Unit tests

Required unit-test areas:

- task state-machine transitions;
- duplicate task submission;
- stale result rejection;
- vote-granting rules;
- term updates;
- log append/commit rules;
- worker selection;
- requeue logic.

### 20.2 Integration tests

All integration tests should run against multiple real node processes/containers.

#### Test A — Normal scheduling

1. start 3 nodes;
2. elect leader;
3. submit multiple tasks;
4. verify all tasks complete;
5. verify task state is visible on all replicas.

#### Test B — Worker crash during execution

1. submit long-running task;
2. kill worker executing it;
3. leader detects worker failure;
4. task returns to `PENDING`;
5. task is reassigned;
6. task eventually reaches `COMPLETED`.

#### Test C — Leader crash

1. start workload;
2. kill leader;
3. followers detect timeout;
4. new leader elected;
5. pending/running task state recovered;
6. workload completes.

#### Test D — Duplicate submission

1. send same `taskId` twice;
2. verify only one logical task exists.

#### Test E — Stale result

1. cause task reassignment from attempt 1 to attempt 2;
2. inject delayed result from attempt 1;
3. verify stale result is ignored.

#### Test F — Node recovery

1. stop follower;
2. continue committing scheduler events with remaining quorum;
3. restart follower;
4. verify follower catches up before becoming schedulable.

### 20.2.1 NAM-06 packaged system verification

NAM-06 Phase 2 adds `FullSystemProcessIT`, using packaged scheduler/worker/client
JARs over real gRPC with dynamic ports. One reusable process fixture covers normal
execution and replicated submission idempotency, worker failure and stale-attempt
suppression, leader failure preserving a surviving worker's attempt 1, empty
follower restart/catch-up, and no-majority mutation rejection. Existing component
tests retain commit-before-delivery and current-term commit-rule assertions.

The optional `SCHEDULER_DIAGNOSTICS=true` interceptor emits local role/readiness,
commit/log indices, observed task snapshots, and received committed events. Tests
decode these observations to verify a follower's local state and committed
requeue transitions that may be too brief to observe through client polling.
Diagnostics are off by default, do not mutate scheduler state, and add no RPC.
They are not a persistent or complete event log. Task/result fields in diagnostic
records use URL-safe Base64 Protobuf; client CLI fields use UTF-8 form encoding.

The minimal executable CLI supports submit/status/wait. Wait bounds its entire
polling operation, including each existing leader-routing call's remaining budget.
This does not change default routing behavior for other callers. Docker Compose
runtime validation remains a separate layer when a Docker daemon is available.

Phase 3 adds `CombinedFailureProcessIT`: signal the ready leader and owning worker
before reattachment, observe committed takeover requeue, complete attempt 2 on a
different worker, and reject a delayed attempt-1 result. It shares `ProcessCluster`
with the other packaged scenarios and uses bounded observations, not blind sleeps.

`RecoveryMeasurements` uses `System.nanoTime()` to record the seven recovery/catch-up
durations in section 22, plus paired-failure completion. Output defaults to
`worker/target/nam06-recovery-metrics.csv`; `-Dnam06.metrics.path=<absolute_path>` and
`-Dnam06.run.id=<id>` select a shared evidence file and run label. Existing BIEU-05
measurements are preserved. See [NAM-06](NAM-06.md) for three-run evidence and limits.

### 20.3 Optional advanced test — partition

For a 3-node cluster:

- isolate one node;
- verify two-node majority continues;
- verify isolated node cannot commit state;
- reconnect and verify convergence.

---

## 21. Demo Scenario for Final Presentation

Recommended final demo sequence:

```text
1. Start 3-node Docker cluster
2. Show elected leader
3. Submit 10-20 deterministic tasks
4. Show tasks distributed to workers
5. Kill one worker during execution
6. Show timeout -> requeue -> reassignment -> completion
7. Kill current leader
8. Show election term increase and new leader
9. Show remaining tasks continue
10. Restart old node
11. Show it rejoins as follower and catches up
12. Show final state: all logical tasks completed, no duplicate committed result
```

This demo is more important than adding cosmetic UI features.

Executable entry points are `scripts/demo-normal.sh`, `demo-worker-failure.sh` and
`demo-leader-failure.sh`. Each builds an isolated project from the base Compose
topology, allocates host ports, discovers the ready leader, uses the public CLI and
bounded polling, asserts its expected result/attempt, and removes its own containers
on exit. Failure demos record monotonic durations in ignored
`results/nam06-recovery-metrics.csv`. Stale-result replay and follower-local catch-up
remain automated packaged-process assertions; no production testing backdoor is
added. Final NAM-06 Docker verification built images, started isolated six-container
stacks, and passed all three demos with cleanup that preserved unrelated containers.
See [NAM-06](NAM-06.md) for the separate one-run Docker observations.

---

## 22. Performance / Evaluation Metrics

The project is primarily about correctness and fault tolerance, but the report should include simple measurements.

Suggested metrics:

- leader election recovery time;
- worker failure detection time;
- task recovery/reassignment time;
- total workload completion time with no failure;
- total workload completion time with worker failure;
- total workload completion time with leader failure;
- number of duplicate/stale results safely rejected;
- message count for election or replication experiment if convenient.

Results should be reported with the actual machine and Docker configuration used.

NAM-06 records these poll-observed elapsed durations, in milliseconds:

- `leader_kill_to_new_leader_ms`: before the kill request to a replacement ready leader;
- `leader_kill_to_worker_reregister_ms`: to observing the surviving worker's new registration ACK;
- `leader_kill_to_completion_ms`: to client-observed completion at attempt 1;
- `worker_kill_to_requeue_ms`: to observing committed recovery;
- `worker_kill_to_attempt2_running_ms`: to client-observed `RUNNING` attempt 2;
- `worker_kill_to_completion_ms`: to completion of attempt 2;
- `follower_restart_to_catchup_ms`: before process start to the restarted follower's local applied convergence.

All durations for an observer use one monotonic clock, not log wall timestamps.
CSV schema: `scenario,run,metric,value_ms,old_leader,new_leader,worker,attempt`.
The Java tests use `System.nanoTime()`; demo helpers use Python `time.monotonic_ns()`.
These include polling, routing and process scheduling delay. In a surviving-worker
failover the computation continues; completion timing is not physical task resume.
Report every run and min/median/max with configuration; three runs are descriptive
evidence, not a benchmark or service guarantee. Generated CSVs are not committed.

---

## 23. Internal Timeline

### Phase 0 — Specification and setup: 01/10-07/10

Current status as of 01/10:

- [x] freeze core scope;
- [x] create repository;
- [x] Maven modules;
- [x] baseline Protobuf/gRPC contracts;
- [x] Client -> Scheduler RPC smoke test;
- [x] Scheduler -> Worker RPC smoke test;
- [x] Docker Compose baseline with 1 scheduler + 3 workers;
- [x] cross-platform onboarding and team work plan;
- [ ] CI/basic test pipeline;
- [ ] expand Compose to 3 scheduler nodes during coordination implementation.

### Phase 1 — Basic scheduler: 08/10-19/10

- client submission;
- leader accepts task;
- worker execution;
- result reporting;
- basic task state machine.

**Milestone:** tasks complete successfully without failures.

### Phase 2 — Worker failure recovery: 20/10-31/10

- node health tracking;
- timeout handling;
- task attempt numbers;
- requeue and reassignment;
- stale result suppression.

**Milestone:** killing a worker does not lose the logical task.

### Phase 3 — Leader election: 01/11-10/11

- follower/candidate/leader states;
- term handling;
- RequestVote;
- randomized election timeout;
- quorum leader election;
- client leader redirection.

**Milestone:** killing the leader results in automatic re-election.

### Phase 4 — Replicated scheduler state: 11/11-18/11

- AppendEntries;
- majority commit;
- task event log;
- follower catch-up;
- recovery after leader failure.

**Milestone:** new leader continues from committed scheduler state.

### Phase 5 — Hardening and freeze: 19/11-25/11

- integration/failure tests;
- repeatable demo script;
- bug fixing;
- measurements;
- documentation;
- code cleanup;
- first complete report/slides draft.

**Code freeze target:** **25/11/2026**.

### Buffer: 26/11-12/12

No major new features unless absolutely necessary.

Use buffer for:

- bug fixes;
- final report;
- final slides;
- experiment reruns;
- presentation rehearsal;
- repository cleanup.

---

## 24. Definition of Done

The project is considered technically complete when all of the following are true:

- [ ] `docker compose up` starts a working multi-node cluster.
- [ ] Exactly one leader is elected per term.
- [ ] Client can submit and query tasks.
- [ ] Tasks are distributed to worker-capable nodes.
- [ ] Worker crash is detected automatically.
- [ ] Unfinished task is reassigned automatically.
- [ ] Leader crash triggers automatic election.
- [ ] New leader continues scheduling without manual state reconstruction.
- [ ] Scheduler metadata is replicated and committed by quorum.
- [ ] Duplicate submissions are deduplicated.
- [ ] Stale task results are ignored safely.
- [ ] Restarted follower catches up before taking new work.
- [ ] Core unit tests pass.
- [ ] Core integration failure scenarios pass repeatedly.
- [ ] Demo script is reproducible.
- [ ] README explains how to build, run, test, and demo the project.
- [ ] Final report contains architecture, protocol design, failure model, experiments, limitations, and results.

---

## 25. Technical Risks and Mitigation

| Risk | Impact | Mitigation |
|---|---|---|
| Scope grows into full Raft implementation | High | Implement only election + task-state log subset needed by project |
| Leader election works but state recovery is weak | High | Treat majority-committed replicated task metadata as core, not stretch |
| Duplicate task execution after timeout | Medium | Use task IDs + attempt numbers + stale-result rejection |
| Integration becomes difficult | High | Freeze Protobuf contracts early and use Docker Compose from Phase 1 |
| Too much time spent on UI | Medium | CLI/log-based demo only until core is complete |
| Timeout tuning causes flaky tests | Medium | Make all timing configurable and use generous test timeouts |
| Network partitions produce ambiguous behavior | Medium | Quorum-based election/commit; partition injection remains optional |

---

## 26. Decisions Frozen by This Specification

Unless the team explicitly revises this document, the following are considered agreed decisions:

- **Language:** Java 21 LTS
- **Communication:** gRPC + Protobuf
- **Deployment:** Docker Compose
- **Cluster membership:** static, minimum 3 nodes
- **Failure model:** crash-stop / crash-recovery
- **Leader election:** Raft-inspired, term + one vote per term + majority quorum
- **State recovery:** replicated scheduler event log with majority commit
- **Task semantics:** at-least-once execution with deduplication/stale-attempt rejection
- **Core persistence:** in-memory replicated state; durable disk persistence optional
- **Primary priority:** fault-tolerance correctness and reproducible failure demo
- **Internal code freeze:** 25/11/2026

---

## 27. Current Implementation Handoff

The repository setup baseline is complete. Feature implementation is now split across the team and tracked in `docs/TEAM_PLAN.md` and GitHub Issues.

Before coding, every contributor should read:

1. `README.md`;
2. `docs/ONBOARDING.md`;
3. `docs/CURRENT_STATUS.md`;
4. `docs/ARCHITECTURE.md`;
5. this technical specification;
6. `docs/TEAM_PLAN.md`;
7. `common/src/main/proto/scheduler.proto`.

Development branches are created from `develop` and merged back through pull requests. `main` is reserved for stable milestones.
