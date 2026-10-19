# BIEU-01: worker registration and NAM-03 integration

Issue: https://github.com/powersunray/fault-tolerant-distributed-task-scheduler/issues/7

Workers start their assignment RPC server before registering their advertised
address with the configured scheduler. Each RPC has a deadline; `UNAVAILABLE`
and `DEADLINE_EXCEEDED` retry at a configurable interval until success or shutdown.
Permanent RPC errors and `accepted=false` stop startup instead of retrying forever.
Registration stops after success; scheduler restart/re-registration through
heartbeat handling is future BIEU-03 work.

## Configuration

| Environment variable | Default | Meaning |
|---|---|---|
| `WORKER_ID` | `worker-1` | Unique logical worker ID |
| `WORKER_HOST` | `localhost` | Host/IP reachable from the scheduler |
| `WORKER_PORT` | `50061` | Assignment server and advertised port |
| `SCHEDULER_HOST` | `localhost` | Registration scheduler host/IP |
| `SCHEDULER_PORT` | `50051` | Registration scheduler port |
| `WORKER_REGISTRATION_TIMEOUT_MS` | `3000` | Deadline per registration RPC |
| `WORKER_REGISTRATION_RETRY_MS` | `1000` | Delay between transient failures |

Legacy arguments `[port] [workerId]` override the corresponding environment
variables. Hosts are separate from ports, not URI strings. IDs must be nonblank
without surrounding whitespace; ports must be 1–65535 and timing values positive.
Compose supplies each worker's service hostname and `SCHEDULER_HOST=scheduler-1`.
No startup ordering is required because registration retries transient failures.

## Registry contract for NAM-03

`SchedulerServer` creates one `WorkerRegistry` and passes it to
`WorkerSchedulerServiceImpl`. Inject this same instance into the NAM-03 dispatcher.

- `listHealthyWorkers()` returns immutable worker snapshots ordered by worker ID.
- Each `WorkerRecord` exposes `workerId()`, `host()`, `port()`, and `status()`.
- `findById(id)` returns an optional current snapshot.
- `listWorkers()` lists every registered worker for inspection.
- `register(id, host, port)` atomically inserts or replaces one logical worker.
  Repeating an ID never adds a second entry; a changed address replaces the old one.
  Concurrent registrations are serialized; the last processed registration wins.
  Old snapshots remain unchanged. Invalid registration leaves existing state intact.

Use `host()` and `port()` for the assignment gRPC channel. Worker IDs must be unique
across running processes; this task does not distinguish two processes using the
same ID. Registration marks workers `HEALTHY`, meaning eligible based on their
registration only. There is no ongoing liveness evidence until BIEU-03 implements
heartbeat/timeouts and transitions to `SUSPECTED`/`UNAVAILABLE`.

`RegisterWorker` returns `accepted=true` for valid registrations and gRPC
`INVALID_ARGUMENT` for invalid fields. Heartbeat and result RPCs remain unimplemented.
There is no new listing RPC: the dispatcher reads the in-process registry and the
scheduler logs the full worker list on registration. The existing proto is unchanged.
This remains a single-scheduler, in-memory baseline without leader authorization,
replication, or majority commit; coordination integration must add those guarantees.

## Verification

Run `mvn clean verify` using Java 21. Tests cover registry concurrency, immutable
snapshots, address replacement, real gRPC registration of three workers, malformed
requests, environment/CLI configuration, transient retries, rejection, and interruption.

After packaging, run `python3 scripts/verify-worker-registration.py` with Java 21
on `PATH` and port 50051 free. This starts three workers before the scheduler,
verifies retry and eventual registration, and restarts worker-2 on a different
port to check atomic address replacement. It cleans up all processes it starts.
The worker shaded JAR merges service-provider metadata so gRPC DNS resolution
works in packaged execution as well as on the Maven test classpath.

Run `docker compose build`, `docker compose config`, then `docker compose up -d`.
In `docker compose logs scheduler-1`, verify the registry contains worker-1:50061,
worker-2:50062, worker-3:50063 with `HEALTHY` status. Restart worker-2 and verify
there are still three entries. Use `docker compose down` after the scenario.
