# Architecture

## Process topology

The Java 21 Maven modules implement a **three-node scheduler cluster and a separate
worker pool**. Docker Compose starts three schedulers and three workers. Clients
and workers know all scheduler endpoints; neither assumes `node-1` is the leader.

```text
                    Client (submit / status)
                              |
                       leader-aware routing
                              |
             +----------------+----------------+
             |                |                |
        Scheduler-1      Scheduler-2      Scheduler-3
        F / C / L        F / C / L        F / C / L
             +---- RequestVote / AppendEntries ----+
                              |
                     ready leader dispatch
                              |
             +----------------+----------------+
             |                |                |
          Worker-1         Worker-2         Worker-3
             +---- leader-aware register / heartbeat / reports
```

Workers execute tasks and follow the result of scheduler election. They never vote
or stand as election candidates. Shared Protobuf contracts and routing/endpoint
helpers live in `common`; scheduler coordination lives in `scheduler-node`,
execution in `worker`, and public submit/status/wait commands in `client`.

## Dynamically elected coordinator

In Chapter 8 terminology, the leader is the dynamically elected coordinator and
the workers are its agents. Election safety uses terms, one vote per term and a
majority, with the log-up-to-date vote rule. Randomized timeouts and periodic
AppendEntries heartbeats provide election liveness when a majority survives and
communication stabilizes. This is a **Raft-inspired subset**, not full Raft or a
second distributed mutual-exclusion algorithm.

A newly elected leader becomes ready after its current-term no-op commits. The
shared production `LeaderAuthority.forNode(coordination, log::isReady)` gates
worker RPCs and dispatch. Followers/candidates reject client and worker RPCs with
`FAILED_PRECONDITION`, description `NOT_LEADER`, and an optional `leader-id` trailer
from shared `LeaderRouting`. Unready leaders reject worker RPCs without a self-hint;
client status returns `UNAVAILABLE` while catching up. New submissions use the
leader's proposal/commit path and answer after commit.

Role/registry decisions share the coordination monitor; network RPCs and commit
waits do not hold it. An isolated old leader may retain its local role until it
learns a higher term. There is no quorum lease: inability to commit without a
majority, rather than immediate role demotion, protects new task-state mutations.

## Replicated task state

Client submission, assignment, requeue, start, exhaustion and result operations use
`TaskCommands` and `ReplicatedTaskLog`. Only committed entries are applied, in order,
by `TaskEventApplier` to each node's local `InMemoryTaskRepository`. Events contain
settled values and conditional ownership/state observations for deterministic replay.
A leader commits through an entry of its current term with majority acknowledgement.

`SubmitTask` uses `client_request_id` as its idempotency key. Matching payloads return
the same task; conflicting payloads return `INVALID_ARGUMENT`. Committed tasks and
keys reach replacement leaders through the log. Clients retain the same immutable
request through bounded routing retries. Status queries also require a ready leader,
so a follower's local repository cannot cause a false authoritative `NOT_FOUND`.

The dispatcher selects pending tasks from repository state, with no separate queue,
and round-robins over healthy workers in stable worker-ID order. Assignment commits
before `AssignTask` is delivered to the worker's advertised host/port. Each delivery
has a finite deadline and closes its channel. Delivery failure conditionally requeues
only the unchanged assignment for a later cycle.

Attempts start at 0. Assignment consumes the next attempt; requeue retains it.
`MAX_TASK_ATTEMPTS` defaults to 3, including the first assignment. Exhaustion commits
`FAILED` without another delivery. Worker execution failure is terminal. A current
worker/attempt must report start before its result can commit. Stale/duplicate
results return `accepted=false`; only one terminal result for the current logical
attempt can commit. Physical execution remains at-least-once.

## Worker routing and recovery

Each worker shares one `LeaderAwareWorkerSchedulerClient` across registration,
heartbeat and task reporting, with one channel per configured endpoint, a shared
leader cache and single-flight registration. A configured leader hint is prioritized;
unknown/cyclic/unreachable hints fall back through a bounded endpoint round.

Registration and reports retry transient failures while the worker lives, preserving
the exact immutable report. Heartbeat routing is bounded per cycle. A heartbeat
`accepted=false` means the ready leader does not know the worker, so registration
is retried there. A report `accepted=false` is a logical rejection and stops retries;
`UNAVAILABLE`/`DEADLINE_EXCEEDED` mean uncertainty and allow safe retry. Shutdown
interrupts waits and closes channels. Workers execute bounded `SLEEP`, `FIBONACCI`
and `PRIME_COUNT` tasks outside scheduler processes.

`WorkerRegistry` remains process-local and ephemeral. Scheduler receipt time drives
`HEALTHY -> SUSPECTED -> UNAVAILABLE`. Timeout is suspicion, not proof of failure.
The ready leader conditionally commits recovery of unchanged unfinished ownership
observations for unavailable workers; a later claim consumes the next attempt.

On takeover, inherited observations receive `WORKER_FAILURE_TIMEOUT_MS` grace so
surviving workers can re-register. Grace protects them even against stale local
`UNAVAILABLE` entries, without delaying ordinary recovery of current-leader work.
After grace, inherited `ASSIGNED` work and `RUNNING` work of unknown/unavailable
owners are recovered. A known surviving owner can finish its original running
attempt. Registration cannot undo a recovery event already proposed and committed.
An empty/restarted follower catches up from the leader without becoming a second
coordinator; tests verify its local applied state, not only routed status responses.

## Runtime and verification

The base Compose file exposes schedulers at localhost ports 50051–50053 and workers
at 50061–50063. Internal peer lists use service names. Workers receive
`SCHEDULER_ADDRESSES=node-1@scheduler-1:50051,node-2@scheduler-2:50051,node-3@scheduler-3:50051`.
Clients use host-reachable addresses; `PEER_LIST` is not client configuration.

Packaged-process tests run real shaded scheduler, worker and client JARs over gRPC:
normal/idempotent execution, worker failure, surviving-worker leader failover,
combined leader/worker failure, follower restart and no-majority rejection. Optional
`SCHEDULER_DIAGNOSTICS=true` emits read-only local snapshots/committed-event
observations, not another control protocol. It is off by default.

[The NAM-06 runbook](NAM-06.md) describes isolated Compose demos, bounded assertions,
monotonic recovery measurements and actual observed results. Compose syntax is
validated. Final Docker verification built and started isolated six-container stacks
and passed normal, worker-failure and leader-failure demos with isolated cleanup.

## Architectural limitations

- Logs, task state, terms and votes are in memory; there is no durable Raft storage,
  snapshot or compaction. Minority restart/catch-up is covered; simultaneous loss
  of a majority can lose committed state and restart can weaken voting guarantees.
- WorkerRegistry is local; workers must re-register after leader change. There is
  no worker incarnation fencing, so restarting the same ID can hide lost execution.
- Physical execution is at-least-once. Ambiguous delivery or takeover recovery can
  execute a task again; attempt checks suppress stale logical results.
- Assignments have no term fence at workers. A final authority check can race with
  step-down; no claim of full Raft fencing or exactly-once execution is made.
- There is no quorum lease or quorum-loss role demotion, dynamic membership,
  authentication or Byzantine fault tolerance. Membership is statically configured.
