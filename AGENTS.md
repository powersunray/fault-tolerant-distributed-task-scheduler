# AGENTS.md

This file provides repository-specific instructions for Codex and other coding agents.

## Project context

This is an HCMUT Distributed Systems mini project:

**Design and Implementation of a Fault-Tolerant Distributed Task Scheduler with Automatic Leader Election and Failure Recovery**

The implementation language is Java 21 LTS with Maven, gRPC, Protobuf, and Docker Compose.

The project intentionally implements a **Raft-inspired subset**, not full production Raft.

## Read before making changes

Read these files first, in order:

1. `README.md`
2. `docs/ONBOARDING.md`
3. `docs/CURRENT_STATUS.md`
4. `docs/ARCHITECTURE.md`
5. `docs/TECHNICAL_SPEC.md`
6. `docs/TEAM_PLAN.md`
7. `CONTRIBUTING.md`
8. `common/src/main/proto/scheduler.proto`

If working on a tracked task, also read its GitHub Issue and treat its acceptance criteria as required behavior.

## Architecture to preserve

The chosen implementation topology is:

- a **3-node scheduler cluster** for leader election, scheduler-state replication, majority commit, and task dispatch;
- a **separate worker pool** for task execution;
- a client for task submission and status queries.

Workers do not participate in scheduler leader election.

Do not silently change this topology back to the older design where every scheduler node also contains a worker executor.

## Module responsibilities

### `common`

Shared Protobuf/gRPC contract and generated protocol classes.

### `scheduler-node`

Scheduler RPC server and, over time:

- task repository/state machine;
- worker registry;
- task dispatcher;
- leader/follower/candidate state;
- election;
- scheduler heartbeat;
- replicated scheduler-state log;
- majority commit;
- follower catch-up.

### `worker`

Worker process and, over time:

- worker registration;
- task execution;
- worker heartbeat;
- result reporting.

### `client`

Client-side task submission/status behavior and leader-aware retry/redirection.

## Important semantic rules

Preserve these project semantics unless the technical specification is intentionally revised:

- task execution is **at-least-once**, not claimed as true exactly-once;
- stale/duplicate worker results are rejected using task ID + attempt number;
- `client_request_id` is the client-side idempotency key;
- scheduler-state mutations are considered committed only after majority acknowledgement once replication is implemented;
- timeout-based detection means **suspected failure**, not proof of physical failure;
- only the valid current leader may accept scheduler-state mutations or dispatch new work;
- leader election uses term + one vote per term + majority quorum;
- do not claim full Raft compliance.

## Current baseline

At the setup baseline:

- Client -> Scheduler `SubmitTask` is only a smoke test;
- Scheduler -> Worker `AssignTask` is only a smoke test;
- each scheduler reports its own `NODE_ID` as leader ID (placeholder until election);
- worker task execution, registration, heartbeat, result reporting, election, replication, and recovery are not yet fully implemented;
- Docker Compose starts three scheduler nodes (configured via `NODE_ID`, `PORT`, `PEER_LIST`) and three workers; the schedulers do not yet coordinate with each other.

Do not mistake smoke-test behavior for completed functionality.

## Git workflow

Follow `CONTRIBUTING.md`.

Normal feature flow:

```text
latest develop
    ↓
feature/<TASK-ID>-<short-name>
    ↓ PR
develop
    ↓ stable milestone PR
main
```

Do not commit feature work directly to `main` or `develop`.

When asked to implement a tracked task:

1. confirm the task ID / issue;
2. work from the latest `develop`;
3. keep the change focused on that task;
4. avoid unrelated refactors;
5. open/prepare a PR back to `develop`.

## Shared files: coordinate before changing

Treat these as high-conflict shared files:

- `common/src/main/proto/scheduler.proto`
- root `pom.xml`
- `docker-compose.yml`
- shared architecture/spec documentation

Before making a breaking Protobuf/gRPC change, check the task dependency and explain the impact on all affected modules.

Never reuse an existing protobuf field number for a different meaning.

## Build and verification

Use Java 21 LTS.

From repository root, the normal verification command is:

```bash
mvn clean verify
```

For packaging Docker images:

```bash
mvn clean package -DskipTests
docker compose build
docker compose config
```

If runtime/Docker behavior changed, also exercise the relevant Compose scenario.

Do not commit generated `target/` directories.

## Testing expectations

Add or update tests for non-trivial behavior.

Important future test areas include:

- task-state transitions;
- duplicate client submission;
- stale result rejection;
- worker selection and requeue;
- vote-granting and term rules;
- leader election;
- scheduler-state replication and commit;
- worker-failure recovery;
- leader-failure recovery;
- follower catch-up.

Prefer deterministic tests and configurable timing values over hard-coded sleeps when possible.

## Configuration

Do not add new logic that depends on the current smoke-test hard-coded addresses or IDs.

Move node IDs, peer addresses, ports, heartbeat intervals, election timeouts, and worker failure timeouts to configuration/environment variables as the relevant features are implemented.

## Scope discipline

Core correctness and fault-tolerance behavior have priority over UI or cosmetic features.

Do not add dashboard/authentication/full-Raft/dynamic-membership features unless the core scope is already stable and the team explicitly chooses them as stretch work.

## Documentation

If implementation behavior, architecture, RPC semantics, or failure behavior changes, update the relevant documentation in the same PR.

The main authoritative documents are:

- `docs/ARCHITECTURE.md`
- `docs/TECHNICAL_SPEC.md`
- `docs/CURRENT_STATUS.md`
- `docs/TEAM_PLAN.md`
