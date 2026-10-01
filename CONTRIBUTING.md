# Contributing Guide

This repository is a 3-person HCMUT Distributed Systems course project.

The goal of this workflow is to keep integration predictable, make work easy to review, and reduce merge conflicts.

## Branch model

```text
main
  ↑ stable milestone PR only
develop
  ↑ feature/fix/docs PRs
feature/<TASK-ID>-<short-name>
fix/<TASK-ID>-<short-name>
docs/<TASK-ID>-<short-name>
```

Rules:

- Do not implement features directly on `main`.
- Do not implement features directly on `develop`.
- Start normal work from the latest `develop`.
- Open pull requests back into `develop`.
- Merge `develop` into `main` only for a stable milestone.
- Do not force-push shared branches such as `main` or `develop`.

## Task IDs

Every implementation task has an ID in `docs/TEAM_PLAN.md` and a matching GitHub Issue.

Examples:

- `NAM-01`
- `BIEU-03`
- `HUY-02`

Use the task ID in:

- branch name;
- PR title;
- preferably the first line of the PR description.

Example:

```text
feature/BIEU-01-worker-registration
[BIEU-01] Implement worker registration
```

## Starting a task

Update your local integration branch first:

```bash
git fetch origin
git switch develop
git pull --ff-only origin develop
```

Then create your task branch:

```bash
git switch -c feature/<TASK-ID>-<short-name>
```

Example:

```bash
git switch -c feature/HUY-01-coordination-state
```

## Before coding

Read:

1. `README.md`
2. `docs/ONBOARDING.md`
3. `docs/CURRENT_STATUS.md`
4. `docs/ARCHITECTURE.md`
5. `docs/TECHNICAL_SPEC.md`
6. `docs/TEAM_PLAN.md`
7. `common/src/main/proto/scheduler.proto`

Also read the GitHub Issue for your task because its acceptance criteria define when the task is complete.

## Keeping your branch current

Before opening a PR, update your branch with the latest `develop`:

```bash
git fetch origin
git switch develop
git pull --ff-only origin develop
git switch <your-feature-branch>
git merge develop
```

Resolve conflicts on your feature branch, then rebuild.

Do not resolve integration conflicts directly on `main`.

If two members need to change the same interface, agree on the interface first before both sides implement independently.

## Build requirement

From repository root:

```bash
mvn clean verify
```

The command must finish with:

```text
BUILD SUCCESS
```

If you changed Docker/runtime configuration, also run:

```bash
docker compose build
docker compose up
docker compose ps
docker compose down
```

## Protocol changes

`common/src/main/proto/scheduler.proto` is shared by every module.

A breaking Protobuf/gRPC change must be discussed with the team before merge.

When changing the protocol:

- explain why in the PR;
- describe which modules are affected;
- regenerate/build from repository root;
- update relevant documentation if semantics changed.

Do not reuse an existing protobuf field number for a different meaning.

## Pull requests

Target normal feature PRs at:

```text
develop
```

A PR should contain one tracked task when practical.

The PR template must be completed, including:

- task/issue;
- purpose;
- implementation summary;
- test evidence;
- protocol/config impact;
- checklist.

At least one teammate should review non-trivial PRs before merge.

Do not merge a PR while CI is failing.

## Commit guidance

Prefer small, meaningful commits.

Examples:

```text
feat: implement worker registration
feat: add scheduler election timeout
test: cover stale task result rejection
fix: prevent duplicate worker registration
docs: document leader election flow
```

Avoid commits such as:

```text
update
fix stuff
changes
final
```

## Conflict-avoidance rules

The main ways this team should avoid conflicts are:

- one owner per task;
- one feature branch per task;
- frequent small PRs instead of very large PRs;
- pull latest `develop` before starting and before PR;
- coordinate before editing shared files such as `scheduler.proto`, root `pom.xml`, and `docker-compose.yml`;
- do not make unrelated formatting changes in files owned by another task;
- never copy generated `target/` output into Git.

## Definition of Done

A task is done only when:

- acceptance criteria in its GitHub Issue are demonstrated;
- `mvn clean verify` passes;
- relevant tests are included;
- hard-coded values are avoided where configuration is expected;
- documentation is updated when behavior changes;
- CI passes;
- PR is reviewed;
- generated build files are not committed.

## Stable milestones

`main` is for stable milestone snapshots.

Expected milestones are documented in `docs/TEAM_PLAN.md`.

When a milestone is ready:

1. verify `develop` CI is green;
2. run the integration/demo scenario;
3. open a PR from `develop` to `main`;
4. review the milestone changes;
5. merge only after the milestone is reproducible.
