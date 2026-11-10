# Final live-demo plan

**Purpose:** demonstrate the implemented normal, worker-loss and leader-loss paths
using the existing scripts. No live endpoint edits or extra failure-injection
implementation is required. Read [NAM-06](NAM-06.md) for configuration and recorded
measurements; [FINAL_SLIDES.md](FINAL_SLIDES.md) provides presentation handover points.

## Before the audience demonstration

From the repository root, prepare Java 21, Maven, Python 3 and Docker Compose:

```bash
java -version
mvn -version
docker info
mvn clean verify
docker compose config --quiet
```

Finish packaging and check Docker before presenting. Run scenarios sequentially;
each script builds/starts its own three-scheduler/three-worker project, allocates
host ports, waits for a ready leader and worker registrations, and removes its
project on exit. Do not start a second demo while the first is cleaning up. Image
tags are shared build caches. Existing unrelated containers must be left alone.

Record a baseline for cleanup comparison:

```bash
docker ps -a --format '{{.ID}} {{.Names}} {{.Status}}'
```

Placeholders in output examples below are illustrative, not expected literal IDs.
The elected leader and assigned worker must come from actual output. Default
failure tasks are `SLEEP 15000`; CLI fields encode spaces as `+`.

## Demo A — normal execution and idempotency

```bash
./scripts/demo-normal.sh
```

**Narration:** A coordinator is elected dynamically. The client submits
`FIBONACCI 10`, and a healthy worker executes the committed attempt. Repeating the
same client request key does not create another logical task.

Expected key output shape:

```text
[setup] ready_leader=<elected-node>
[submit] task_id=<T> status=PENDING leader_id=<elected-node>
[normal] RUNNING acknowledged by <worker>; task_id=<T> status=COMPLETED attempt=1 worker=<worker> result=55
[PASS] normal: ready_leader=<elected-node> worker=<worker> attempt=1 status=COMPLETED result=55 duplicate_task_id=<T>
```

| Observation | What it establishes |
|---|---|
| Ready leader and returned task ID | Routing reached the elected ready scheduler and submission was accepted |
| RUNNING acknowledgement | Worker received acceptance of its started report before computing; the short task may finish between status polls |
| COMPLETED, attempt 1, result 55 | Correct normal execution and a queryable committed result |
| Duplicate task ID equals T | Same-key/same-payload logical idempotency |

Do not call this proof of exactly-once physical execution. The assertion concerns
one logical task and its accepted result.

## Demo B — worker failure and reassignment

```bash
./scripts/demo-worker-failure.sh
```

**Narration:** The script waits for RUNNING attempt 1, identifies the actual owner,
and kills that worker. The scheduler suspects it unavailable, conditionally commits
requeue, and another healthy worker receives the next attempt. No scheduler election
is required for this scenario.

Expected key output shape:

```text
[failure] task_id=<T> original_worker=<A> attempt=1; killing worker
[measurement] worker_kill_to_requeue_ms=<observed-ms>
[measurement] worker_kill_to_attempt2_running_ms=<observed-ms>
[recovery] original_worker=<A> replacement_worker=<B> attempt=2
[measurement] worker_kill_to_completion_ms=<observed-ms>
[PASS] worker failure: task_id=<T> status=COMPLETED attempt=2 worker=<B> result=Slept+15000+ms
```

Explain that B must differ from A. The requeue measurement is printed only after
the script observes the post-commit `TASK_REQUEUED reason=WORKER_UNAVAILABLE` event
log; unavailability detection precedes that recovery decision. A transient PENDING
state need not appear in a CLI poll because dispatch may already have consumed it.
The final attempt and result show recovery rather than a lost task.

Stale attempt-1 replay is verified by `FullSystemProcessIT` and
`CombinedFailureProcessIT`, not by a production demo backdoor. Mention that automated
assertion rather than fabricating a live stale message.

## Demo C — leader failure with a surviving worker

```bash
./scripts/demo-leader-failure.sh
```

**Narration:** The worker computation is already running. The script discovers and
kills the actual ready leader; the surviving majority elects a replacement and
commits its readiness no-op. The worker follows the replacement, re-registers, and
reports the result without manual configuration or a process restart.

Expected key output shape:

```text
[failure] old_leader=<L1> task_id=<T> worker=<W> worker_pid=<P> attempt_before=1
[measurement] leader_kill_to_new_leader_ms=<observed-ms>
[measurement] leader_kill_to_worker_reregister_ms=<observed-ms>
[measurement] leader_kill_to_completion_ms=<observed-ms>
[PASS] leader failure: old_leader=<L1> new_leader=<L2> worker=<W> attempt_before=1 attempt_after=1 final_result=Slept 15000 ms
```

| Assertion in the script | What it establishes |
|---|---|
| L2 differs from L1 | A replacement ready leader was discovered |
| Registration ACK after the failure boundary | The surviving worker reattached automatically |
| Worker PID remains P | The worker process was not restarted |
| Same owner, attempt 1, expected completion | Original running work continued through coordinator replacement |

`SCHEDULER_ADDRESSES` is unchanged during the scenario. The observed IDs may differ
from the recorded node-2 → node-3 example. Do not describe the elapsed completion
time as physical task resume: the surviving computation never stopped. Combined
leader/owner loss is a separate automated attempt-2 scenario.

## If live execution is slow or fails

Let bounded polls reach their stated conditions or explicit timeout. Startup may
include image build, JVM startup, election, registration and routing. A task is not
complete merely because a chosen number of seconds passed.

If a script fails, preserve its terminal output and recent log dump, report the
specific failed assertion, and verify cleanup. Do not edit endpoints to force
scheduler-1 to lead, manually repair the task, weaken assertions, or announce a
PASS that did not occur. Configuration options for a deliberately longer rehearsal
payload are documented in NAM-06; state any change before a new run and keep its
measurements separate.

For presentation continuity, show the clearly labeled recorded evidence in report
sections 9.3 and 9.5, or an authentic saved terminal run if available. State explicitly
that it is recorded evidence and that the current live run did not pass. Investigate
a new failure before declaring final verification complete. Do not substitute Python
mock-test success for a Docker runtime result.

## Cleanup and closing statement

The scripts handle EXIT, INT and TERM cleanup for their own project. Check afterward:

```bash
docker ps -a
docker compose ps
docker ps -a --filter name=nam06-demo- --format '{{.Names}}'
docker network ls --filter name=nam06-demo- --format '{{.Name}}'
```

Compare against the pre-demo baseline. No containers/networks from these demo runs
should remain; pre-existing unrelated resources should retain their state. If
cleanup fails, use the exact project and retained configuration command printed by
the script. Do not run global prune commands or delete unrelated resources.

Close by separating demonstrated behavior from limitations: replicated logical
state, automatic coordination/worker recovery in the tested model, volatile storage,
at-least-once physical execution, local WorkerRegistry, no incarnation/term fencing,
static membership and no quorum lease. Final rehearsal and artifact export are human
submission tasks, not additional production features.
