# AGENTS.md

Repository-level instructions for Codex and other coding agents. These instructions apply to the whole repository unless a more specific nested `AGENTS.md` is added later.

## Before editing

Read the relevant project context before making changes:

1. `README.md`
2. `docs/CURRENT_STATUS.md`
3. `docs/ARCHITECTURE.md`
4. `docs/TECHNICAL_SPEC.md`
5. `docs/TEAM_PLAN.md`
6. `CONTRIBUTING.md`
7. `common/src/main/proto/scheduler.proto` when RPC/message contracts are involved
8. the GitHub Issue / task ID for the work being performed

Do not assume smoke-test code is production logic. Check `docs/CURRENT_STATUS.md` first.

## Architecture constraints

The intended topology is:

- a 3-node `scheduler-node` cluster for leader election, scheduler-state replication, and task dispatch;
- a separate worker pool for task execution;
- a separate client.

Workers do not participate in scheduler leader election.

The coordination protocol is **Raft-inspired**, not a claim of full production Raft.

Core execution semantics are **at-least-once task execution with scheduler-side deduplication and stale-attempt rejection**. Do not describe the system as providing arbitrary exactly-once execution.

## Technology constraints

- Java 21
- Maven multi-module build
- gRPC + Protocol Buffers
- Docker Compose
- current gRPC Java version is defined in the root `pom.xml`

Do not introduce a new framework or major dependency without a clear project need.

## Git workflow

Do not implement feature work directly on `main` or `develop`.

Normal flow:

```text
latest develop
    ↓
feature/<TASK-ID>-<short-name>
    ↓ Pull Request
develop
    ↓ stable milestone Pull Request
main
```

If the current branch is `main` or `develop` and the requested task requires code changes, stop before editing and tell the user to create or switch to the appropriate task branch.

Do not force-push shared branches or rewrite shared history.

Follow `CONTRIBUTING.md` for PR, review, and conflict-avoidance rules.

## Shared-file caution

Treat these as high-conflict shared files:

- `common/src/main/proto/scheduler.proto`
- root `pom.xml`
- `docker-compose.yml`
- shared architecture/specification documents

Before making a breaking protocol change, inspect all affected modules and explain the impact.

For Protobuf changes:

- preserve existing field numbers;
- never reuse a field number for a different meaning;
- rebuild from repository root after editing the proto;
- update documentation when protocol semantics change.

## Implementation expectations

Keep changes scoped to the assigned issue.

Prefer small, reviewable classes and clear ownership over broad refactors.

Where concurrency is involved, explicitly consider thread safety for shared scheduler/worker state.

Do not build new logic around temporary hard-coded smoke-test values such as fixed localhost ports, static payloads, or hard-coded leader IDs. Move runtime values to configuration/environment variables when the feature requires them.

Preserve these project invariants:

- at most one valid scheduler leader per term;
- only the current leader mutates scheduler state or dispatches new work;
- committed replicated state requires majority acknowledgement;
- duplicate client requests do not create duplicate logical tasks;
- stale worker results cannot overwrite the current task attempt.

## Validation

Before considering a change complete, run from repository root:

```bash
mvn clean verify
```

If Docker/runtime configuration changed, also validate:

```bash
docker compose config
docker compose build
```

Run the relevant failure/integration scenario when the task changes distributed behavior.

Do not commit generated `target/` directories.

## Documentation

Update documentation when behavior, architecture, configuration, protocol semantics, or implementation status changes.

Use:

- `docs/CURRENT_STATUS.md` for what is currently implemented;
- `docs/ARCHITECTURE.md` for topology/component responsibilities;
- `docs/TECHNICAL_SPEC.md` for project-wide technical decisions;
- `docs/TEAM_PLAN.md` only when ownership, dependencies, or milestones change.

Do not silently change a frozen technical decision. If implementation needs to diverge, make the divergence explicit in code review and documentation.

## Completion

A task is complete only when:

- its GitHub Issue acceptance criteria are met;
- relevant tests are added or updated;
- `mvn clean verify` passes;
- shared contracts/configuration impacts are documented;
- the PR is ready for teammate review;
- CI is green.
