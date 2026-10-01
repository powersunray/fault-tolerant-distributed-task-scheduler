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

## Start here

New contributors should read these documents in order:

1. [Developer Onboarding & Run Guide](docs/ONBOARDING.md)
2. [Current Implementation Status](docs/CURRENT_STATUS.md)
3. [Architecture](docs/ARCHITECTURE.md)
4. [Technical Specification](docs/TECHNICAL_SPEC.md)
5. [Team Implementation Plan](docs/TEAM_PLAN.md)
6. [gRPC / Protobuf contract](common/src/main/proto/scheduler.proto)

## Current baseline

The repository currently provides:

- Java 21 + Maven multi-module build;
- Protobuf/gRPC code generation;
- Client -> Scheduler `SubmitTask` smoke test;
- Scheduler -> Worker `AssignTask` smoke test;
- executable shaded JARs;
- Docker Compose baseline with one scheduler and three workers.

This is an **infrastructure / communication baseline**, not the finished scheduler.

## Quick build

```bash
mvn clean package -DskipTests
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

## Development workflow

- `main`: stable milestone baseline
- `develop`: integration branch
- feature work: branch from `develop`, then open PR back to `develop`

Do not implement features directly on `main`.

Task ownership and target dates are defined in [docs/TEAM_PLAN.md](docs/TEAM_PLAN.md) and tracked as GitHub Issues.
