# Developer Onboarding and Run Guide

This guide is for all three team members on macOS Apple Silicon and Windows.

## 1. Prerequisites

Install:

- Git
- JDK 21 LTS
- Apache Maven 3.9+
- Docker Desktop with Docker Compose v2

A separate `protoc` installation is not required. Maven downloads the required Protobuf/gRPC generators.

## 2. Clone

```bash
git clone https://github.com/powersunray/fault-tolerant-distributed-task-scheduler.git
cd fault-tolerant-distributed-task-scheduler
```

## 3. Verify environment

Run:

```bash
java -version
javac -version
mvn -version
docker --version
docker compose version
```

Required result:

- `java` and `javac` report Java 21;
- **Maven must also report Java 21**;
- Docker Desktop must be running before Docker commands are used.

### macOS Apple Silicon

If another JDK is the default:

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 21)
export PATH="$JAVA_HOME/bin:$PATH"
```

Then rerun `java -version` and `mvn -version`.

The project uses gRPC Java 1.84.0 because its macOS generator artifact contains native arm64 support.

### Windows

Use a JDK 21 distribution such as Microsoft OpenJDK, Eclipse Temurin, or Oracle JDK.

In PowerShell / Command Prompt, verify `JAVA_HOME` points to the JDK 21 installation and that `%JAVA_HOME%\bin` is on `PATH`.

The simplest check is:

```powershell
java -version
javac -version
mvn -version
```

If Maven reports a different Java version, fix `JAVA_HOME` in Windows Environment Variables before continuing.

Docker Desktop with the WSL2 backend is recommended.

## 4. Build the whole repository

From repository root:

```bash
mvn clean package -DskipTests
```

Expected Maven reactor modules:

```text
fault-tolerant-distributed-task-scheduler
common
scheduler-node
worker
client
```

Expected final result:

```text
BUILD SUCCESS
```

This command also:

- compiles `scheduler.proto`;
- generates Protobuf message classes;
- generates gRPC stubs;
- builds scheduler and worker shaded JARs.

## 5. Run the Docker baseline

First build the JARs:

```bash
mvn clean package -DskipTests
```

Then:

```bash
docker compose build
docker compose up
```

Current expected services:

```text
scheduler-1 -> localhost:50051
scheduler-2 -> localhost:50052
scheduler-3 -> localhost:50053
worker-1    -> localhost:50061
worker-2    -> localhost:50062
worker-3    -> localhost:50063
```

In another terminal:

```bash
docker compose ps
```

Stop everything:

```bash
docker compose down
```

Exit code 143 during normal Compose shutdown is expected for Java processes terminated by SIGTERM.

## 6. Run the current RPC smoke tests manually

Workers now register with the scheduler on startup. For advertised addresses,
registration retry settings, and the NAM-03 registry interface, see
[BIEU-01 worker registration](BIEU-01.md). Execution and heartbeat behavior are
documented in [BIEU-02](BIEU-02.md) and [BIEU-03](BIEU-03.md).
NAM-03 automatically dispatches submitted tasks to registered healthy workers.

For module-by-module Maven execution, first install local project artifacts:

```bash
mvn install -DskipTests
```

### Leader-aware client -> Scheduler

Terminal A:

```bash
cd scheduler-node
NODE_ID=node-1 PEER_LIST=node-2@localhost:50052,node-3@localhost:50053 \
mvn org.codehaus.mojo:exec-maven-plugin:3.5.0:java \
  -Dexec.mainClass=vn.edu.hcmut.distsys.scheduler.SchedulerServer
```

The scheduler requires `NODE_ID` and `PEER_LIST`; without them it exits with an `Invalid configuration` message. `PORT` defaults to `50051`. See `docs/TECHNICAL_SPEC.md` section 9.6 for all variables.

Start the other two schedulers in separate terminals (from `scheduler-node`):

```bash
NODE_ID=node-2 PORT=50052 PEER_LIST=node-1@localhost:50051,node-3@localhost:50053 \
mvn org.codehaus.mojo:exec-maven-plugin:3.5.0:java \
  -Dexec.mainClass=vn.edu.hcmut.distsys.scheduler.SchedulerServer
```

```bash
NODE_ID=node-3 PORT=50053 PEER_LIST=node-1@localhost:50051,node-2@localhost:50052 \
mvn org.codehaus.mojo:exec-maven-plugin:3.5.0:java \
  -Dexec.mainClass=vn.edu.hcmut.distsys.scheduler.SchedulerServer
```

Alternatively, `docker compose up -d scheduler-1 scheduler-2 scheduler-3` starts
the same three endpoints exposed on localhost. A single node in this configured
three-node cluster cannot elect a leader; the client then exhausts its retry window.

In another terminal from repository root:

```bash
mvn clean package -DskipTests
SCHEDULER_ADDRESSES=node-1@localhost:50051,node-2@localhost:50052,node-3@localhost:50053 \
java -jar client/target/client-1.0-SNAPSHOT.jar submit demo-001 "FIBONACCI 10"
java -jar client/target/client-1.0-SNAPSHOT.jar status <task_id>
java -jar client/target/client-1.0-SNAPSHOT.jar wait <task_id> 30
```

Expected client output includes:

```text
task_id=<generated-id> status=PENDING leader_id=node-2
```

`node-2` is illustrative; whichever scheduler wins the election supplies its own ID.
Submission is majority-committed: repeating the key and payload returns the same
logical task, including after a leader change with the surviving quorum. Conflicting
payloads under the same key return `INVALID_ARGUMENT`. CLI values are UTF-8 form
encoded; status/wait print state, attempt, worker and result. Wait is bounded.
Only the leader dispatches. If it has no healthy registered workers, eligible tasks
remain `PENDING`; workers that receive assignments execute/report through BIEU-02.

Client configuration:

| Variable | Default | Meaning |
|---|---|---|
| `SCHEDULER_ADDRESSES` | `node-1@localhost:50051,node-2@localhost:50052,node-3@localhost:50053` | Ordered scheduler ID -> client-reachable hostname/IPv4 and port |
| `CLIENT_RPC_TIMEOUT_MS` | `1000` | Deadline per RPC |
| `CLIENT_RETRY_TIMEOUT_MS` | `10000` | Total retry window per submission/query |
| `CLIENT_RETRY_BACKOFF_MS` | `200` | Delay between complete fallback rounds |

IDs must be nonblank/unique, hosts nonblank, and ports 1..65535. Surrounding
entry/field whitespace is trimmed; malformed/empty/duplicate entries are errors.
Timing values must be positive integer milliseconds up to one day; blank is invalid.
Do not reuse `PEER_LIST`: Docker peers use internal service addresses/ports while
this client uses host-reachable addresses.

Followers/candidates reject both submission and status queries with
`FAILED_PRECONDITION` / `NOT_LEADER` and optional `leader-id` trailing metadata.
`LeaderAwareTaskClient` follows configured hints, falls back across endpoints,
and retries transient transport/election errors within finite deadlines. The same
request ID/payload is retained on every retry. Other application errors propagate
without endless retry. The same client object can discover a newly elected leader.

Workers share leader discovery across registration, heartbeat and reports. Compose
supplies all three internal endpoints in `SCHEDULER_ADDRESSES`. Local workers use
the same three-localhost default as the client. Explicit legacy
`SCHEDULER_HOST`/`SCHEDULER_PORT` selects deprecated single-endpoint mode; mixing
legacy values with `SCHEDULER_ADDRESSES` is rejected. Blank/malformed address lists
fail startup. A new leader reconstructs its local worker registry by re-registration;
committed task state/idempotency is reconstructed through the replicated log.
Logs, votes and state remain in memory: simultaneous majority loss is not durable.

The scheduler accepts positive `DISPATCH_INTERVAL_MS` (default `250`) and
`ASSIGNMENT_TIMEOUT_MS` (default `2000`) environment values. Delivery failure requeues
for a later cycle and may cause duplicate execution if the original delivery was
received but its ACK was lost. See [NAM-03 details](CURRENT_STATUS.md#nam-03-scheduler-dispatcher-and-assignment-pipeline).

`MAX_TASK_ATTEMPTS` configures the total assignment budget per task (default `3`,
including the initial assignment). Set a positive integer in each scheduler's
environment; explicitly blank/non-numeric, zero, negative, or overflowing values
are rejected at startup. New tasks start at attempt `0`; assignment consumes the
next attempt and requeue retains it. Exhausted pending tasks become `FAILED` with
a diagnostic and no further assignment RPC. Worker-reported execution failures
remain terminal; BIEU-04 requeues unfinished tasks of unavailable workers.
Stale/duplicate results return `accepted=false` and log `STALE_RESULT_IGNORED`.
See [NAM-04 details](CURRENT_STATUS.md#nam-04-attempt-budget-and-stale-result-protection).

### Scheduler -> Worker

Run the automated worker scenarios from repository root with Java 21:

```bash
mvn clean verify
```

Failsafe runs packaged worker processes and verifies registration, execution,
queryable results, heartbeat during long tasks, and worker kill/restart detection.
The old fixed-ID `WorkerRpcSmokeClient` does not establish an owned task in the
scheduler repository, so it is no longer a complete execution demo. NAM-03 must
record `ASSIGNED` before calling the worker, as described in [BIEU-02](BIEU-02.md).

### NAM-06 demonstrations

After packaging, with Docker running, execute any of the independent scenarios:

```bash
./scripts/demo-normal.sh
./scripts/demo-worker-failure.sh
./scripts/demo-leader-failure.sh
```

Each creates and cleans up its own isolated six-container project, with dynamic
host ports and unchanged worker endpoint configuration through failover. See the
[NAM-06 runbook](NAM-06.md) for assertions, timeouts, measurement CSVs, repeated
packaged-process runs and final Docker evidence. Real normal, worker-failure and
leader-failure demos passed with isolated cleanup; mock tests cover orchestration only.

## 7. Before starting a feature

Always update your local branches:

```bash
git checkout develop
git pull origin develop
git checkout -b feature/<task-id>-<short-name>
```

Example:

```bash
git checkout -b feature/BIEU-01-worker-registration
```

Do not implement features directly on `main`.

Before opening a pull request:

```bash
mvn clean package
git status
```

The build must pass and generated `target/` files must not be committed.

## 8. Pull-request rules

- one tracked task per feature branch when practical;
- PR target: `develop`;
- at least one teammate reviews non-trivial changes;
- protocol changes require all members to agree;
- PR description must include how the change was tested;
- merge `develop` to `main` only at stable milestones.

## 9. First troubleshooting checks

If Maven fails:

```bash
mvn -version
```

Confirm it uses Java 21.

If a module run says `common:1.0-SNAPSHOT` is missing:

```bash
mvn install -DskipTests
```

from repository root.

If Docker build says a JAR is missing:

```bash
mvn clean package -DskipTests
docker compose build
```

If ports 50051 or 50061-50063 are already used, stop the conflicting process/container before retrying.
