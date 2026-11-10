# Fault-Tolerant Distributed Task Scheduler

Distributed Systems Mini Project — HCMUT.

## Team

- Nguyen Viet Nam — 2352780
- Tran Lam Bieu — 2352116
- Ho Minh Huy — 2352378

## Project

**Design and Implementation of a Fault-Tolerant Distributed Task Scheduler with Automatic Leader Election and Failure Recovery**

Internal code-freeze target: **25/11/2026**  
Official submission deadline: **12/12/2026**

## Documentation Guide

Use this reading order when joining the project or returning after a break:

1. [Developer Onboarding & Run Guide](docs/ONBOARDING.md)  
   Environment setup, Java/Maven/Docker checks, build/run commands, macOS Apple Silicon and Windows notes, troubleshooting, and day-to-day developer setup.

2. [Current Implementation Status](docs/CURRENT_STATUS.md)  
   What the repository already does, which classes are still smoke-test placeholders, temporary hard-coded values, and what has not been implemented yet.

3. [Architecture](docs/ARCHITECTURE.md)  
   Final process topology, scheduler-cluster vs worker-pool separation, communication paths, responsibilities, and failure-model overview.

4. [Technical Specification](docs/TECHNICAL_SPEC.md)  
   Full project scope and technical design: task semantics, leader election, replication, majority commit, failure recovery, safety/liveness goals, testing strategy, demo plan, and limitations.

5. [Team Implementation Plan](docs/TEAM_PLAN.md)  
   Internal work allocation for Nam, Biểu, and Huy, task IDs, dependencies, acceptance criteria, milestones, and target dates.

6. [Contributing Guide](CONTRIBUTING.md)  
   Required Git workflow, branch naming, pull-request rules, build requirements, shared-contract rules, conflict avoidance, and definition of done.

7. [gRPC / Protobuf Contract](common/src/main/proto/scheduler.proto)  
   Shared RPC services and message definitions used across client, scheduler, and worker modules.

After that, read the Java source files for the subsystem assigned to you.

Final academic drafts: [integrated report](docs/FINAL_REPORT.md),
[12-slide content plan](docs/FINAL_SLIDES.md), [live-demo plan](docs/FINAL_DEMO.md),
and [verification/submission checklist](docs/FINAL_CHECKLIST.md). These synthesize
the merged NAM-06, BIEU-06 and HUY-06 evidence; member review, export and rehearsal remain.

> For a quick project overview, a lecturer or reviewer can usually start with this README, then read `docs/ARCHITECTURE.md` and `docs/TECHNICAL_SPEC.md`.

## Current baseline

The repository currently provides:

- Java 21 LTS + Maven multi-module build;
- Protobuf/gRPC code generation;
- Raft-inspired leader election, majority-committed task-state replication and follower catch-up;
- leader-aware Client -> Scheduler submission/status queries with bounded failover and replicated client-request idempotency;
- leader-aware worker registration/re-registration, bounded execution, result reporting and heartbeat liveness;
- leader-gated registered-worker round-robin dispatch with bounded `AssignTask` RPCs and delivery-failure requeue;
- executable shaded JARs;
- Docker Compose with three scheduler nodes and three workers;
- GitHub Actions CI for Java 21 Maven verification;
- PR template and contribution workflow.

Worker-failure recovery and process tests are described in [BIEU-04/05](docs/BIEU-04.md).
NAM-06 verifies normal scheduling, worker/leader failure, combined failure, and
follower restart using packaged Java processes. Workers discover the elected leader;
committed task state and idempotency survive minority scheduler failure. State is
in memory only. See `docs/CURRENT_STATUS.md` for coverage and limitations.

## Quick build

```bash
mvn clean package -DskipTests
```

For the same verification command used by CI:

```bash
mvn clean verify
```

## Quick run

```bash
docker compose build
docker compose up
```

In another terminal:

```bash
docker compose ps
```

Stop:

```bash
docker compose down
```

For macOS Apple Silicon and Windows setup details, manual RPC smoke tests, troubleshooting, and Git workflow, see [docs/ONBOARDING.md](docs/ONBOARDING.md).

## Client commands

After packaging and starting the cluster, use the executable client JAR:

```bash
java -jar client/target/client-1.0-SNAPSHOT.jar submit demo-001 "FIBONACCI 10"
java -jar client/target/client-1.0-SNAPSHOT.jar status <task_id>
java -jar client/target/client-1.0-SNAPSHOT.jar wait <task_id> 30
```

`SCHEDULER_ADDRESSES` defaults to
`node-1@localhost:50051,node-2@localhost:50052,node-3@localhost:50053`.
Output is one line of `key=value` fields; values use UTF-8 form encoding (`+` for
spaces, percent escapes for special characters). Status/wait include task ID,
state, attempt, assigned worker, and result. Exit codes: `0` success, `1` terminal
task failure from wait, `2` invalid CLI/configuration, `3` wait timeout, `4` RPC
error, and `130` interruption. Wait polls within an overall deadline, including
leader-routing retries.

Run the focused system scenarios without requiring Docker:

```bash
mvn -pl worker -am verify \
  -Dtest=TaskClientTest,SchedulerDiagnosticsTest \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dit.test=FullSystemProcessIT,CombinedFailureProcessIT,WorkerLeaderFailoverIT
```

## Reproducible demonstrations

With Java 21, Python 3, Docker Compose and a running Docker daemon:

```bash
mvn clean package -DskipTests
./scripts/demo-normal.sh
./scripts/demo-worker-failure.sh
./scripts/demo-leader-failure.sh
python3 scripts/lib/demo-support.py summarize results/nam06-recovery-metrics.csv
```

Each script builds and starts its own three-scheduler/three-worker Compose project,
uses allocated localhost ports, discovers the actual leader, asserts the result,
and removes its containers on exit. Existing Compose stacks are left alone. Failure
demos append monotonic elapsed times to the ignored CSV above. Follower catch-up
and stale-report replay are verified by packaged-process tests. See the
[NAM-06 runbook and measured evidence](docs/NAM-06.md) for timeouts, cleanup,
repeatability, limitations and successful final Docker runtime verification.

## Development workflow

```text
feature / fix / docs branch
          ↓ Pull Request
       develop
          ↓ stable milestone PR
         main
```

- `main`: stable milestone baseline;
- `develop`: integration branch;
- normal feature work starts from the latest `develop`;
- normal feature PRs target `develop`;
- do not implement features directly on `main` or `develop`;
- do not merge while CI is failing.

See [CONTRIBUTING.md](CONTRIBUTING.md) for the full workflow.

Task ownership and target dates are defined in [docs/TEAM_PLAN.md](docs/TEAM_PLAN.md) and tracked as GitHub Issues.
