# HUY-06: Leader Election, Term and Quorum Reasoning, and Scheduler Replication

**Draft status:** first report draft, prepared from the implemented behavior and recorded test evidence.  
**Project:** Fault-Tolerant Distributed Task Scheduler  
**Authoring area:** scheduler coordination, election, replication, and leader-failure experiments

**Task:** [HUY-06 / Issue #18](https://github.com/powersunray/fault-tolerant-distributed-task-scheduler/issues/18)  
**Implementation baseline reviewed:** `849d09f` on `develop`

## Summary

The three scheduler nodes run a Raft-inspired protocol: they elect one leader per term by
majority vote, the leader replicates every scheduler-state change as an entry in an ordered
log, and an entry is committed only after a majority stores it. Every node applies committed
entries in log order to its own task repository, so all nodes that have applied the same
prefix hold the same task state. Workers and clients are outside the protocol; they follow
whichever node is the current ready leader.

When the leader stops, followers stop receiving its heartbeats, suspect a failure after a
randomized election timeout, and elect a replacement in a higher term. The replacement holds
every committed entry, so committed task state survives. A restarted node rejoins with an
empty log and is caught up by the leader.

The experiments show this behavior in the tested configurations: 15 consecutive leader
failures on packaged scheduler processes each produced a single replacement leader in a newer
term, kept all committed tasks, and caught the restarted old leader up. The timings are
observations from a small sample on one machine, not guarantees. The implementation is a
deliberate subset of Raft: terms, votes and the log are kept in memory only, which weakens
safety across restarts (see "Limitations").

## Election protocol

Implementation: `CoordinationState` and `ElectionManager` in
`scheduler-node/.../coordination`, `RequestVote` and `AppendEntries` in
`SchedulerCoordinationService`.

**State.** Each node holds a role (`FOLLOWER`, `CANDIDATE` or `LEADER`), `currentTerm`,
`votedFor` (the candidate it voted for in the current term) and `leaderId`. All four are
guarded by one lock, and each change is one atomic transition:

| Transition | Trigger | Effect |
|---|---|---|
| become candidate | election timeout on a non-leader | `currentTerm + 1`, vote for self, leader unknown |
| observe higher term | any request or response with a larger term | adopt the term, become follower, clear vote and leader |
| accept leader | `AppendEntries` with a term not older than ours | become follower of the sender; the vote of that term is kept |
| become leader | votes from a majority | only if still candidate in the same term the votes were for |

Three invariants hold whenever the lock is free: a leader knows itself as leader,
`currentTerm` never decreases, and `votedFor` changes only when the term increases (or from
empty to a candidate).

**Timer.** A follower restarts a randomized election timer (default 1,500–3,000 ms) whenever
it accepts `AppendEntries` from the leader or grants a vote. If the timer fires, the leader is
*suspected* failed: the timeout does not prove a crash. The node becomes candidate in a new
term and sends `RequestVote` to both peers. The timer is re-armed with a new random delay at
every election start, so a failed or split election is retried at a different moment on each
node.

**Votes.** A node grants a vote only if the candidate's term is at least its own, it has not
voted for another candidate in that term, and the candidate's log is at least as up-to-date
as its own. Up-to-date compares the term of the last log entry first and the log length only
when those terms are equal (`last_log_term`, `last_log_index` in `VoteRequest`). The check and
the recording of the vote happen under the same lock, so two concurrent requests cannot both
receive the vote.

**Winning.** The candidate collects votes as a set of voter IDs, so a duplicated response
cannot be counted twice. A majority is 2 of 3 nodes, counting its own vote. Because votes can
arrive after the node has already moved to a newer term, the node becomes leader only if it is
still candidate in the term the votes were for. In the same step it appends a no-op log entry
(see "Scheduler replication").

**Heartbeats.** The leader sends `AppendEntries` to every peer immediately after winning and
then every heartbeat interval (default 500 ms). A request with no entries is the heartbeat.
Any reply with a higher term makes the leader step down, and its heartbeat loop stops on the
next tick.

## Term and quorum reasoning

**At most one leader per term (election safety).** A node votes at most once per term, and a
leader needs votes from a majority. Any two majorities of three nodes share at least one
node, and that node cannot have voted for two different candidates in the same term. Two
leaders in one term are therefore impossible while every node remembers its vote. The code
treats a second leader for the same term as an internal error and refuses it.

**Terms only move forward.** Every message carries the sender's term. A node that sees a
higher term steps down, and a request with an older term is rejected with the receiver's term
in the reply, so the outdated sender learns it is behind. A returning old leader therefore
steps down on the first message from the new term, and it cannot interfere by continuing to
send in its old term.

**Committed entries survive a leader change (leader completeness).** An entry is committed
only when a majority stores it. A candidate needs a majority of votes. Those two majorities
overlap in at least one node, and that node refuses its vote unless the candidate's log is at
least as up-to-date as its own. Comparing the last entry's term first matters: a node that
missed recent entries can have a longer log made of older-term entries, and it must not win
over a node holding the newer committed entries.

**Only current-term entries are committed by counting replicas.** A leader commits index N
only if a majority holds N *and* N belongs to the leader's current term; older entries commit
together with it. Counting replicas of an older term's entry is not enough: such an entry can
still be overwritten by a leader of a later term that never received it (Raft §5.4.2,
Figure 8). The no-op appended at election gives a new leader a current-term entry to commit
immediately, which also commits everything before it.

**No majority, no progress.** A node alone, or any minority, cannot gather the votes to
become leader, and a leader cut off from the majority cannot commit. Its log entries stay
uncommitted and are discarded when it rejoins a newer term. Safety is preserved in a partition
at the cost of availability on the minority side.

**Randomized timeouts make split votes short-lived.** If two nodes time out together, they may
split the vote so that neither wins the term. Both then retry after new random delays, and the
first to time out usually wins the next term. The experiments below show this: the only two
failovers that needed a second term were also the two slowest.

## Scheduler replication

Implementation: `ReplicatedTaskLog`, `TaskCommands`, `TaskEventApplier` in
`scheduler-node/.../replication`; spec sections 10.5 and 12.3.

**One path for every change.** Every scheduler-state mutation (submission, assignment, start,
result, requeue, failure) is an event appended to the log. The repository is written only when
an entry commits, by applying it in index order. The leader decides every generated value
(task ID, timestamp, attempt number) before appending, so applying an entry gives the same
result on every node. Events carry the condition under which they take effect, for example a
requeue applies only if the task still has the expected status, worker and attempt. When two
decisions race, the first in the log wins and the second has no effect, on every node.

**Commit before acting.** Client submissions and worker reports are answered after their entry
commits. An assignment is delivered to a worker only after the assignment entry commits, so a
later leader knows that attempt number was used. If no majority confirms within
`COMMIT_TIMEOUT_MS` (default 3,000 ms) the caller gets `UNAVAILABLE` and retries; the entry may
still commit later, which is why events are conditional.

**Follower rules.** A follower accepts entries only if it holds `prev_log_index` with
`prev_log_term`. Matching entries are kept, a conflicting suffix is removed, and removing a
committed entry is refused as a safety violation. Its commit index becomes
`min(leader_commit, prev_log_index + entries received)`, never more than the request verified.

**Catch-up.** A rejection carries the follower's `last_log_index`, so the leader moves its
`nextIndex` for that follower straight to what the follower lacks instead of stepping back one
entry per round trip. A restarted node, whose log is empty, is detected the same way and is
sent the whole log in batches of at most 100 entries. A new leader serves `GetTaskStatus` and
dispatches tasks only after its no-op commits, because only then is its state complete.

**Takeover.** A new leader inherits tasks that an earlier leader assigned. After a grace
period it requeues inherited tasks whose delivery or worker it cannot confirm, using the same
conditional requeue event as worker recovery (spec 12.3).

## Experiments and results

Two evidence sets are reported separately because they use different fixtures and observation
methods. Durations are measured with a monotonic clock, start immediately before the failure
request, and end when the test observes the stated condition. Polling, RPC deadlines, process
startup and host scheduling contribute to every value.

Environment for both sets: macOS 27.0.1 on Apple M1 Max, Java 21.0.1, Maven 3.9.16, run on
2026-11-09 at baseline `849d09f` plus the HUY-06 test.

### In-process cluster suites (three consecutive runs)

These tests run several nodes inside one JVM with real timers and an in-memory network that
can disconnect nodes. They check correctness conditions, not timing. Each run executed 89
tests; all three runs passed with zero failures or errors.

| Suite | Tests per run | Scenarios |
|---|---:|---|
| `ElectionClusterTest` | 23 | stable leader while heartbeats flow (10 repetitions); killing the leader elects another (10 repetitions); a reconnected old leader steps down; a majority elects with one node cut off; a minority cannot elect |
| `ReplicationClusterTest` | 8 | commit reaches every node; a committed task survives leader failure with its attempts; a cut-off leader cannot commit and its entry is discarded on return; a lagging follower catches up; concurrent duplicate submissions commit one task; racing result and requeue resolve the same way on every node; a stopped follower restarts empty and converges; a restarted empty node cannot win over a committed log |
| `CoordinationStateTest`, `ElectionManagerTest`, `ReplicatedTaskLogTest` | 23 + 19 + 16 | transition and vote rules, a multi-threaded stress test of the invariants, scripted-peer election cases, and follower append, truncation and commit rules |

Every `ElectionClusterTest` scenario also asserts that no term had more than one leader.

### Packaged-process leader-failure experiment

`LeaderFailoverProcessIT` (worker module, shared `ProcessCluster` fixture) runs three real
scheduler JVMs over loopback gRPC with no workers. Fixture timings: heartbeat 100 ms, election
timeout 800–1,400 ms, `-XX:ActiveProcessorCount=2` per process. Each round:

1. submits a task and waits until it is committed;
2. kills the ready leader with `SIGKILL` and waits for a different ready leader;
3. checks that every task committed so far is returned unchanged;
4. restarts the old leader with an empty log and waits until its local state reaches the new
   leader's commit index.

After all rounds, it checks the logs of every scheduler process, including restarted
generations, for at most one elected leader per term. "Ready" means the new leader has
committed its no-op and answers status queries; that wait is included in the failover time.

Three runs of 5 rounds each passed: 15 leader failures, 15 old-leader restarts, every
committed task intact, and no term with two leaders.

**Leader kill to replacement ready leader (ms):**

| Run | Round 1 | Round 2 | Round 3 | Round 4 | Round 5 |
|---|---:|---:|---:|---:|---:|
| 1 | 1,220 | 906 | 1,152 | 1,033 | 2,336 † |
| 2 | 1,088 | 1,216 | 1,099 | 1,950 † | 1,070 |
| 3 | 1,119 | 1,000 | 1,082 | 893 | 911 |

**Old leader restart to caught-up local state (ms):**

| Run | Round 1 | Round 2 | Round 3 | Round 4 | Round 5 |
|---|---:|---:|---:|---:|---:|
| 1 | 1,147 | 1,004 | 1,138 | 921 | 1,823 |
| 2 | 1,252 | 1,227 | 1,051 | 1,906 | 1,113 |
| 3 | 1,226 | 917 | 1,106 | 1,213 | 1,038 |

| Metric (15 observations) | Min | Median | Max |
|---|---:|---:|---:|
| Leader kill to replacement ready leader | 893 | 1,088 | 2,336 |
| Old leader restart to caught-up state | 917 | 1,138 | 1,906 |

† In these two rounds the replacement leader's term was two above the old leader's: the first
election round produced no leader and a second randomized timeout was needed. In the other 13
rounds one term was enough, and the failover took 893–1,220 ms (median 1,082 ms).

**Interpretation.** A failover cannot complete before the election timeout expires: at least
800 ms after the last heartbeat, which can be up to 100 ms before the kill. It then needs one
vote round, the no-op commit, and a readiness poll. Single-term failovers fall inside the
configured 800–1,400 ms timeout window plus that overhead. A failed first round adds roughly
one more timeout, matching the two slow rounds. Catch-up includes JVM startup, so most of its
1 s is process start rather than log transfer; the logs here are short (at most 11 entries).
The two slowest catch-ups happened in the same two rounds as the two-term elections; this run
did not isolate the cause. With default timings (heartbeat 500 ms, timeout 1,500–3,000 ms)
failover is expected to be correspondingly slower; the NAM-06 Docker run observed 2,347 ms
for one leader failure with default Compose timings.

The values are a 15-observation sample on one machine. They show that the behavior repeats and
is in line with the timing design. They are not an average to quote as a guarantee, and they
are not pooled with the NAM-06 process or Docker measurements, which use other fixtures.

### Reproducing the experiments

```bash
mvn clean install -DskipTests
# packaged-process failover, three runs of five rounds; timings appended to one CSV
for run in 1 2 3; do
  mvn -pl worker verify -Dtest=NoSuchTest -Dsurefire.failIfNoSpecifiedTests=false \
    -Dit.test=LeaderFailoverProcessIT -Dhuy06.rounds=5 \
    -Dnam06.metrics.path="$PWD/results/huy06-metrics.csv" -Dnam06.run.id="run-$run"
done
# in-process suites
mvn -pl scheduler-node test \
  -Dtest='ElectionClusterTest,ReplicationClusterTest,CoordinationStateTest,ElectionManagerTest,ReplicatedTaskLogTest'
```

`LeaderFailoverProcessIT` also runs in the normal `mvn verify` build with 3 rounds.

## Limitations and conclusion

- **No persistence.** `currentTerm`, `votedFor` and the log are in memory. A node that votes,
  crashes and restarts within the same term can vote again, which weakens the election-safety
  argument above. A restarted node may also have acknowledged an entry and then lost it, so a
  majority acknowledgement is weaker than in Raft. A simultaneous restart of a majority can lose
  committed state. The tested case is the failure or restart of one node at a time.
- **No PreVote and no quorum lease.** A node that was cut off raises its term on every timeout.
  On return, its higher term forces the healthy leader to step down and a new election to run,
  even though the cluster had a working leader; if its log is behind, it cannot win that
  election itself. A leader
  cut off from the majority keeps its role, and may answer status reads from its committed
  state, until it sees a higher term; it cannot commit anything new.
- **Static membership, no log compaction.** The three nodes are fixed in configuration, and the
  log grows for the life of the process.
- **Subset of Raft.** The protocol follows Raft's election, log-matching and commit rules but
  makes no claim of full Raft compliance.

Within these limits, the tests and experiments support the conclusion that the scheduler
cluster elects at most one leader per term, replaces a failed leader automatically within
about one election timeout plus a vote and commit round, keeps every committed task across
leader failures, and brings a restarted node back to the committed state. Larger samples,
sustained load, network partitions between live processes, and simultaneous majority failure
were not evaluated here.

## Draft verification (2026-11-09)

The full Java 21 Maven reactor passed `mvn -B -ntp clean verify` on macOS (Apple M1 Max) at
`849d09f` plus the HUY-06 test. All modules succeeded: 425 unit and component tests (14 in
`common`, 308 in `scheduler-node`, 66 in `client`, 37 in `worker`) and 8 worker process
integration tests, with zero failures, errors, or skips. The integration tests included
`LeaderFailoverProcessIT` with its default 3 rounds (replacement leaders in terms 2, 3 and 4,
one term per failover), `FullSystemProcessIT`, and `CombinedFailureProcessIT`. Docker
demonstrations were not repeated for this documentation change.

## Source material

- [Technical specification: election (section 9), replication (section 10), failure detection
  (section 11), task recovery (section 12)](TECHNICAL_SPEC.md)
- [NAM-06 integration and demonstration runbook](NAM-06.md)
- [BIEU-06: worker architecture, failure detection, and recovery](BIEU-06.md)
- [Architecture](ARCHITECTURE.md)
- D. Ongaro and J. Ousterhout, *In Search of an Understandable Consensus Algorithm*, USENIX ATC
  2014 (Raft), sections 5.2–5.4.
