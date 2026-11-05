# NAM-06 integration and demonstration runbook

This runbook covers the Java 21 engineering integration: a Raft-inspired scheduler
cluster, a separate worker pool, leader-aware client/workers and majority-committed
task state. Workers follow election results; they do not elect a coordinator.
Final report/slides and human review are separate deliverables.

## Prerequisites and runtime status

Use Java 21, Maven, Python 3, Bash and Docker Compose. Run from any directory; the
scripts resolve the repository root. Build the executable JARs first:

```bash
mvn clean package -DskipTests
java -version
docker info
docker compose config --quiet
```

**Historical Phase 3 verification:** Compose configuration passed but `docker info` could
not connect to `/Users/vnnguyen/.docker/run/docker.sock`. **Images were not built,
containers were not started, and container scenarios were not verified.** The
packaged-process results below are automated correctness evidence. Python mock
tests validate script orchestration only.

**Final engineering verification:** Docker was available. Compose images built,
isolated six-container stacks started, and the normal, worker-failure and
leader-failure demos passed sequentially. Cleanup removed each demo's containers
and network, preserving all four unrelated existing containers. The final Docker
observations are recorded separately below.

When Docker is available, the base topology can be checked manually:

```bash
docker compose build
docker compose up -d
docker compose ps
java -jar client/target/client-1.0-SNAPSHOT.jar submit manual-normal "FIBONACCI 10"
# Substitute the returned task_id, without angle brackets:
java -jar client/target/client-1.0-SNAPSHOT.jar wait TASK_ID 60
docker compose down --remove-orphans
```

Confirm all six services are running and the final result is 55, at attempt 1.
Always run the final down command, including after a failed manual assertion. It
only removes this Compose project's containers/network; do not prune Docker.

## Human-facing scenarios

```bash
./scripts/demo-normal.sh
./scripts/demo-worker-failure.sh
./scripts/demo-leader-failure.sh
```

Each script resolves the base Compose configuration into a temporary, isolated
project, with project-specific container/network names and allocated localhost
ports. It preserves the three-node peer lists, worker advertised addresses and
all three worker scheduler endpoints. It enables existing read-only scheduler
diagnostics; this does not add a protocol or mutation. Shared scheduler/worker
image tags are build caches, so run demo scripts sequentially.

The scripts refuse to alter a project that already has containers. They verify
six running services, discover the ready leader and wait for all three worker
registration ACKs. A single-endpoint public status probe returning `NOT_FOUND`
identifies a ready leader without guessing from a follower's repository. The
configured ID-to-service map locates that dynamically discovered leader to kill.

All commands have a timeout. State waits poll conditions with short pauses and a
monotonic deadline. A failed condition prints an explicit failure and recent logs.
EXIT/INT/TERM cleanup removes only the script's project, including killed services,
and deletes temporary configuration. Images remain cached. If cleanup fails,
configuration is retained outside the repository and an exact recovery command is
printed. No pre-existing stack, volume or unrelated resource is deleted.

| Script | Steps and assertions |
|---|---|
| `demo-normal.sh` | Submit `FIBONACCI 10`; observe committed RUNNING ACK in the assigned worker's log (the task can finish between status polls); query COMPLETED, attempt 1, result 55; repeat the same submission and assert the same task ID. |
| `demo-worker-failure.sh` | Submit bounded SLEEP; observe RUNNING attempt 1; kill its actual owner; observe committed `TASK_REQUEUED reason=WORKER_UNAVAILABLE`; observe another worker RUNNING attempt 2 and COMPLETED with the expected output. |
| `demo-leader-failure.sh` | Observe SLEEP RUNNING attempt 1; discover and kill the ready leader; find a different ready leader; observe the surviving worker's new registration ACK; verify its container PID is unchanged; assert COMPLETED, the same owner, attempt 1 and expected result. |

No worker configuration is edited or worker process restarted during leader
failover. The worker computation continues: this is coordination recovery, not a
physical computation resume measurement. Stale attempt replay and follower-local
catch-up are demonstrated automatically below; no production backdoor or extra
control RPC exists.

Configuration overrides:

| Variable | Default | Meaning |
|---|---|---|
| `DEMO_TIMEOUT_SECONDS` | `90` | Deadline for each polled condition, checked between bounded commands |
| `DEMO_COMMAND_TIMEOUT_SECONDS` | `180` | Upper bound per Docker/Java command, including image build |
| `DEMO_TASK_SLEEP_MS` | `15000` | Failure task duration; allowed range 5000–60000 ms; increase on slow machines |
| `DEMO_RUN_ID` | Random ID | CSV run label; default project name includes it |
| `DEMO_PROJECT` | `nam06-demo-<run-id>` | Isolated project; must have no existing containers |
| `DEMO_RESULTS` | `results/nam06-recovery-metrics.csv` | Append-only evidence CSV; ignored by Git |
| `DEMO_JAVA`, `DEMO_CLIENT_JAR` | Java from JAVA_HOME/PATH, packaged client JAR | Local executable locations |

Client calls use the allocated endpoint map throughout the scenario, with 500 ms
RPC deadlines, a 2000 ms routing window and 100 ms round backoff. Ready-leader
probes use a 400 ms window. Runtime timing defaults inside schedulers and workers
remain unchanged. A polling deadline can overrun by one bounded command. A slow
image build may require a larger command timeout.

## Automated scenarios and repeatability

```bash
mvn clean verify
python3 -B -m unittest discover -s scripts/tests -v
bash -n scripts/lib/demo-common.sh scripts/demo-normal.sh scripts/demo-worker-failure.sh scripts/demo-leader-failure.sh
```

Maven runs unit/component and real JAR process tests, without requiring Docker.
`FullSystemProcessIT` covers normal results and replicated idempotency/conflict
validation, worker death/requeue/reassignment with stale rejection, leader death
with the same surviving worker at attempt 1, empty follower restart with locally
applied convergence, and inability to commit without a majority. The local
`SCHEDULER_DIAGNOSTICS` output is observational, not a leader-routed status proxy.
Existing election, replication, client routing, retry and worker recovery tests
remain in the full build.

`CombinedFailureProcessIT` submits SLEEP 5000, waits for RUNNING attempt 1, signals
the actual leader and owner before waiting for either process to exit, and verifies
that the worker did not reattach. It waits for a committed takeover requeue, then
RUNNING attempt 2 on another worker. A replayed attempt-1 result is rejected without
changing that task; attempt 2 completes with `Slept 5000 ms`. Synchronization uses
state/log conditions and process termination, not a sleep to guess an election.

To repeat the important scenarios and retain all observations:

```bash
# Keep process evidence separate from the demo scripts' default CSV.
metrics_file="$PWD/results/nam06-process-metrics.csv"
for run in 1 2 3; do
  mvn -pl worker -am verify \
    -Dtest=RecoveryMeasurementsTest -Dsurefire.failIfNoSpecifiedTests=false \
    -Dit.test=FullSystemProcessIT,CombinedFailureProcessIT \
    -Dnam06.metrics.path="$metrics_file" -Dnam06.run.id="run-$run"
done
python3 scripts/lib/demo-support.py summarize "$metrics_file"
```

The two process scenarios each passed **three consecutive focused executions**.
Generated logs/CSVs are not committed. RecoveryMeasurements unit tests verify the
monotonic conversion, CSV escaping/header and rejection of a backwards test clock.
The separate standard-library Python tests use fake Docker/Java commands to check
leader discovery, CLI decoding, scenario assertions, isolation, timeout and cleanup.
Their mocked timing values are never mixed with real process evidence.

## Measurement definitions

Schema shared by demo and Java observations:

```text
scenario,run,metric,value_ms,old_leader,new_leader,worker,attempt
```

The Java harness defaults to `worker/target/nam06-recovery-metrics.csv`; an absolute
`nam06.metrics.path` preserves records across Maven clean. Existing BIEU-05
worker-recovery measurements are unchanged. Demo helpers use Python's single host
monotonic clock; the Java observer uses `System.nanoTime()`. Neither subtracts
wall-clock log timestamps. CSV appends are intended for sequential runs.

| Metric | End observation; start is immediately before the kill/start request |
|---|---|
| `leader_kill_to_new_leader_ms` | Replacement ready leader discovered |
| `leader_kill_to_worker_reregister_ms` | Surviving worker registration ACK to replacement observed after the kill boundary |
| `leader_kill_to_completion_ms` | Original attempt 1 completion returned by status query |
| `worker_kill_to_requeue_ms` | Exact task/attempt requeue committed, via diagnostic event (test) or post-commit recovery log (demo) |
| `worker_kill_to_attempt2_running_ms` | RUNNING attempt 2 returned by status query |
| `worker_kill_to_completion_ms` | Attempt 2 completion returned by status query |
| `follower_restart_to_catchup_ms` | Restarted process's local task snapshots and commit index converge to the observed committed barrier |
| `paired_failure_to_completion_ms` | Combined-failure attempt 2 completion (automated scenario) |

Measurements include polling, client routing, process startup/termination and host
scheduling overhead. Intermediate states may already have occurred by observation;
these are not exact internal event latencies. Each run uses the same start marker
for its failure scenario. No claim of physical task resume or throughput is made.

### Historical Phase 3 packaged-process evidence (three runs)

Environment: macOS Apple Silicon, Java 21.0.11, Maven 3.9.9, separate local JVMs
over loopback gRPC, `-XX:ActiveProcessorCount=2` per child. Process fixture:
heartbeat 100 ms, election 800–1400 ms, worker failure timeout 4000 ms, dispatch
50 ms; full-system worker SLEEP 5000 and leader SLEEP 8000; combined SLEEP 5000.
These differ from default Compose timings. That Phase 3 batch contained no Docker measurements.

All values are milliseconds, in execution order; all runs passed:

| Metric | Run 1 | Run 2 | Run 3 | Min | Median | Max |
|---|---:|---:|---:|---:|---:|---:|
| leader_kill_to_new_leader_ms | 824 | 1062 | 991 | 824 | 991 | 1062 |
| leader_kill_to_worker_reregister_ms | 906 | 1112 | 1031 | 906 | 1031 | 1112 |
| leader_kill_to_completion_ms | 8010 | 8015 | 8024 | 8010 | 8015 | 8024 |
| worker_kill_to_requeue_ms | 4063 | 3963 | 4073 | 3963 | 4063 | 4073 |
| worker_kill_to_attempt2_running_ms | 4068 | 3967 | 4077 | 3967 | 4068 | 4077 |
| worker_kill_to_completion_ms | 9085 | 8979 | 9072 | 8979 | 9072 | 9085 |
| follower_restart_to_catchup_ms | 914 | 920 | 1103 | 914 | 920 | 1103 |
| paired_failure_to_completion_ms | 10035 | 10096 | 10104 | 10035 | 10096 | 10104 |

This small sample is descriptive evidence of repeatability on this machine, not a
performance guarantee or a benchmark comparison. Keep further Docker results in a
separate evidence batch and record its environment/configuration.

### Final Docker verification evidence (one run per scenario)

The final verification executed the three demo scripts sequentially, using default
Compose timing and `SLEEP 15000` for failure scenarios. Images built and all six
containers started in each isolated project. All tasks reached `COMPLETED`:

| Scenario | Observed ownership and attempt | Result |
|---|---|---|
| Normal | Leader node-2, worker-1, attempt 1; duplicate submission returned the same task ID | `55` |
| Worker failure | Leader node-3; killed worker-1; replacement worker-3, final attempt 2 | `Slept 15000 ms` |
| Leader failure | node-2 -> node-3; surviving worker-1 kept the same PID, final attempt 1 | `Slept 15000 ms` |

Worker configuration was unchanged during failover. Cleanup passed: no demo
containers or networks remained, and unrelated existing containers were preserved.
Monotonic, poll-observed durations from this Docker batch, in milliseconds:

| Metric | Value |
|---|---:|
| worker_kill_to_requeue_ms | 3226 |
| worker_kill_to_attempt2_running_ms | 4316 |
| worker_kill_to_completion_ms | 18999 |
| leader_kill_to_new_leader_ms | 2347 |
| leader_kill_to_worker_reregister_ms | 2638 |
| leader_kill_to_completion_ms | 12069 |

These observations come from one final Docker run per scenario and are not pooled
with the three-run packaged-process dataset above. Task durations and timing settings
differ. The values are observations, not performance guarantees. Generated evidence
is retained separately in ignored `results/nam06-final-docker.csv`.

## Limits and remaining work

- Logs/state/terms/votes are in memory. There is no durable Raft storage, snapshot
  or compaction. Simultaneous majority loss can lose state and restart can weaken
  voting safety; minority restart/catch-up is the tested case.
- WorkerRegistry stays process-local and is reconstructed by re-registration.
  No worker incarnation fencing is implemented.
- Physical execution is at-least-once; stale logical results are suppressed by
  worker/attempt validation. There is no worker-side term fence.
- An isolated old leader can retain local LEADER role until a higher term arrives;
  there is no quorum lease. No majority means no new task-state commit.
- Membership is static, and Byzantine fault tolerance is outside scope.
- Docker build/start/normal/worker-failure/leader-failure execution and cleanup
  passed final verification. Follower/combined coverage is packaged-process based.
- Final report/slides, evidence consolidation and PR CI/review remain separate work;
  runtime verification success alone is not a merge-ready claim.
