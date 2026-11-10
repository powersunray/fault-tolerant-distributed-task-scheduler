# Final presentation content plan

**Draft:** 12 slides for human review, visual layout and export.

**Baseline:** `a7b79cd3519c133235e2ad94b2c54281cc0e7de0`, assembled 2026-11-10.

**Source:** [Integrated report](FINAL_REPORT.md), [NAM-06](NAM-06.md), [BIEU-06](BIEU-06.md), [HUY-06](HUY-06.md).

Bullets are display content; notes are spoken explanation. Diagrams below are
layout recommendations, with reusable architecture/lifecycle diagrams in the report.
Choose the presentation duration and speaker handovers during rehearsal; no lecturer
slide template or time limit is assumed.

## Slide 1 — Fault-Tolerant Distributed Task Scheduler

- HCMUT Distributed Systems mini-project.
- Objective: continue scheduling through worker and coordinator failures.
- Team: Nguyen Viet Nam, Tran Lam Bieu, Ho Minh Huy.
- Java 21, gRPC/Protobuf, Maven and Docker Compose.

**Recommended visual:** title plus a small three-scheduler/separate-worker topology.

**Speaker notes:** We built a task scheduler whose coordinator is selected dynamically.
The system also detects unavailable workers and reassigns unfinished work. The three
members owned scheduler integration, the worker subsystem, and coordination respectively,
with shared integration and review. This is a Raft-inspired educational subset with
explicit limits, rather than production-grade consensus.

## Slide 2 — Problem and failure model

- A fixed coordinator is a failure concern.
- A worker may disappear between assignment and result.
- Two of three schedulers are required for new commits.
- Timeouts indicate suspicion; crash/restart is modeled, Byzantine faults are not.

**Recommended visual:** two failure icons: coordinator loss and worker loss; highlight
an available two-node scheduler quorum.

**Speaker notes:** Killing the coordinator must not require clients or workers to
edit endpoints. Losing a worker also must not leave its task permanently running.
Our model requires a communicating majority and usable worker capacity for progress.
Because clocks and networks can be delayed, failure detection is a suspicion rather
than proof of physical failure.

## Slide 3 — One cluster, separate worker pool

- Three schedulers: FOLLOWER / CANDIDATE / LEADER.
- Clients and workers route to the elected ready leader.
- Task state is replicated; WorkerRegistry is local and ephemeral.
- Workers execute tasks and never participate in election.

**Recommended visual:** reuse report section 3's architecture diagram; color the
currently leading scheduler and show worker-to-leader registration/report arrows.

**Speaker notes:** The modules separate protocol, scheduling, execution and client
responsibilities. Readiness means the new leader has committed its current-term no-op.
Workers reconstruct that process's worker registry by re-registering after failover.
Replicated task ownership is different from those transient liveness observations.

## Slide 4 — Normal task lifecycle

- Same committed client request key and payload return the same task ID.
- PENDING → ASSIGNED → RUNNING → COMPLETED or FAILED.
- Assignment commits before delivery; start commits before computation.
- Attempts start at 0; first assignment consumes 1.

**Recommended visual:** report section 4's lifecycle diagram and a short commit-before-
delivery sequence; label `FIBONACCI 10 → 55` as the normal example.

**Speaker notes:** Submission records logical identity before workers receive work.
The dispatcher selects healthy workers by deterministic round-robin order. A worker
acknowledges queue acceptance, reports start, computes, then reports its result.
Conflicting payloads under the same request key are rejected rather than silently
substituting another task.

## Slide 5 — Worker failure detection and recovery

- Heartbeat receipt drives HEALTHY → SUSPECTED → UNAVAILABLE.
- Requeue applies only to the observed ownership/state/attempt.
- Requeue retains attempt 1; reassignment consumes attempt 2.
- Default maximum is 3 attempts; stale/duplicate results cannot overwrite current state.

**Recommended visual:** worker A fails → conditional requeue → worker B; show an old
attempt-1 result crossing a rejection marker beside attempt 2.

**Speaker notes:** Default suspicion and unavailability thresholds are 1500 and
3000 milliseconds since accepted contact. Task execution and heartbeat use independent
worker activity, so a long task does not itself stop heartbeats. Recovery checks are
conditional and cannot undo a newer accepted state change. Physical duplicate execution
remains possible even though an old logical result is rejected.

## Slide 6 — Election chooses the coordinator

- Randomized election timeout starts a new term and self-vote.
- RequestVote checks one vote per term and log freshness.
- A majority elects; failed elections retry in another term.
- AppendEntries heartbeats maintain contact; higher terms cause step-down.

**Recommended visual:** three nodes exchanging votes, followed by a term timeline
showing leader loss and a replacement election.

**Speaker notes:** Two of three votes are needed, and duplicate responses are counted
only once. Freshness compares the last log term before considering its index. While
votes are remembered, majority intersection prevents two elected leaders in one term.
Votes are volatile, so crash/restart weakens that textbook argument and is discussed
explicitly in the limitations.

## Slide 7 — Replicated task state and catch-up

- Ordered events carry term, index and deterministic values.
- AppendEntries validates the preceding log index and term.
- Majority commitment advances through a current-term entry.
- Election no-op establishes readiness; lagging followers receive missing entries.

**Recommended visual:** three aligned log rows with a shaded committed prefix, an
uncommitted suffix and a follower catch-up arrow.

**Speaker notes:** Applying the same committed event prefix produces the same logical
state on every node. Conditional events make races resolve in log order. The no-op
lets a replacement establish its committed inherited prefix before dispatch and status.
Follower restart is checked against that follower's local applied state, not merely
a successful query routed back to the leader.

## Slide 8 — Four failure scenarios

- Worker dies: another worker completes attempt 2.
- Leader dies, worker survives: re-register and complete attempt 1.
- Leader and owner die: takeover recovery can produce attempt 2.
- Follower restarts: local state catches up; no majority means no new commit.

**Recommended visual:** a four-panel storyboard with separate task and scheduler
failure arrows; highlight takeover grace in the surviving-worker panel.

**Speaker notes:** Leader loss does not imply the worker computation has stopped.
Takeover grace gives surviving workers time to re-register and protects inherited work
from stale unavailable entries. If ownership cannot be confirmed after grace, recovery
uses the existing conditional task event. This timing distinction separates preserving
attempt 1 from legitimately starting attempt 2.

## Slide 9 — Experimental results: keep batches separate

- NAM-06 process worker recovery: 3 observations per metric.
- HUY-06 leader experiment: 3 runs × 5 failovers, 15 observations.
- Recorded Docker demos: one run per scenario, default Compose timing.
- Monotonic polling observations; no pooled statistics or performance guarantees.

**Recommended visual:** two clearly separated panels using these tables. If needed,
show only medians on the slide and retain ranges in the spoken notes.

**Panel A — packaged processes (ms):**

| Source and metric | Min / median / max |
|---|---|
| NAM-06 worker kill → requeue, n=3 | 3963 / 4063 / 4073 |
| NAM-06 worker kill → attempt 2 RUNNING, n=3 | 3967 / 4068 / 4077 |
| NAM-06 worker kill → completion, n=3 | 8979 / 9072 / 9085 |
| HUY-06 leader kill → replacement ready, n=15 | 893 / 1088 / 2336 |
| HUY-06 old leader restart → catch-up, n=15 | 917 / 1138 / 1906 |

**Panel B — recorded Docker observations (ms), n=1 per scenario:**

| Scenario | Distinct milestones |
|---|---|
| Worker failure | Requeue 3226; attempt 2 RUNNING 4316; completion 18999 |
| Leader failure | Replacement ready 2347; worker re-registration 2638; completion 12069 |

**Speaker notes:** The process and Docker tasks use different durations and timing
settings, so their numbers are not a controlled performance comparison. HUY's experiment
also has no workers and includes readiness after no-op commit. Two of its fifteen
failovers needed another election term and were the slowest rounds. Catch-up includes
JVM startup, and every duration includes observation overhead. These results demonstrate
the tested recovery paths, not an SLA.

## Slide 10 — Correctness and guarantees within scope

- Remembered votes plus majority intersection constrain election winners.
- Committed conditional events govern logical task changes.
- Idempotency preserves the committed task for a repeated request key.
- Current worker/attempt/state checks suppress stale results.

**Recommended visual:** four invariant cards, each paired with its component/process
verification; show no-majority non-commit beneath the cards.

**Speaker notes:** The safety mechanisms compose rather than replacing one another.
Election chooses a coordinator, replication determines committed task state, and attempt
checks decide whether a report still belongs to it. Tests verify no new commit on an
isolated minority and committed-state preservation during the tested failures. These
arguments remain conditional on retained in-memory state and remembered votes.

## Slide 11 — Deliberate limitations

- In-memory state/log/terms/votes: no WAL, snapshots or durable majority-restart recovery.
- Local WorkerRegistry; no worker incarnation or assignment term fencing.
- At-least-once physical execution; static membership; no Byzantine tolerance.
- No quorum lease; isolated leaders may retain role and serve stale reads; small samples, no sustained-load study.

**Recommended visual:** a boundary table contrasting demonstrated scenarios with
explicitly excluded guarantees; keep detailed caveats in speaker notes.

**Speaker notes:** A restarted node can forget a vote or an acknowledged log entry.
An isolated old leader may still believe it leads until it sees a higher term, although
it cannot commit new state without a majority. Duplicate physical side effects are not
rolled back by stale-result checks. The project therefore makes no full Raft,
exactly-once or production-performance claim.

## Slide 12 — Conclusion and live demonstration

- Normal: FIBONACCI 10 completes once logically, result 55.
- Worker crash: different worker, attempt 2, correct completion.
- Leader crash: automatic routing, same surviving PID, attempt 1.
- Finish with cleanup evidence and the limitations, not a production-readiness claim.

**Recommended visual:** three command labels beside expected PASS lines; keep
[FINAL_DEMO.md](FINAL_DEMO.md) available as the operator runbook.

**Speaker notes:** The live scripts dynamically discover the actual leader and task
owner. Each script starts and cleans up its own isolated six-container project.
We will distinguish a live result from the previously recorded evidence if execution
is slow or unavailable. The conclusion is that the tested integration survives these
failures under the stated model, with final human review and submission checks still
required.
