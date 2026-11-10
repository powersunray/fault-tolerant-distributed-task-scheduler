# Final project assembly checklist

**Draft baseline:** `develop` at `a7b79cd3519c133235e2ad94b2c54281cc0e7de0`.

**Assembly date:** 2026-11-10. Checkmarks record observed completion, not planned work.
Unchecked export/review/submission items prevent a submission-ready claim.

## Repository

- [x] Local `develop` synchronized with `origin/develop` by fast-forward.
- [x] Starting working tree clean before final assembly.
- [x] NAM-06, BIEU-06 and HUY-06 implementation/report sources merged into develop.
- [ ] Integrated `FINAL_*` documents available directly on `develop` after PR #41 merges;
  until then, they remain on `docs/final-project-assembly`.
- [x] Final assembly changes committed and pushed on `docs/final-project-assembly`, under review in PR #41.
- [ ] Final reviewed assembly changes accepted through the human-approved workflow.
- [ ] After PR #41 merges, synchronize local `develop` and confirm a clean working tree.
- [x] Hygiene check confirms no generated JARs/classes, target outputs, scratch CSVs or logs tracked.

## Build

- [x] Fresh build uses Java 21.0.11 (Microsoft) and Maven 3.10.0.
- [x] `mvn clean verify` succeeds: 425 unit/component tests + 8 process integration tests = 433, zero failures/errors/skips.
- [x] `python3 -B -m unittest discover -s scripts/tests -v` succeeds: 7 tests.
- [x] `docker compose config --quiet` succeeds.
- [x] Shell syntax succeeds for demo-common and all three demos.
- [x] Final `git diff --check` and native Git whitespace checks for all four new documents succeed.
- [x] Merged develop HEAD CI succeeded: [run 42779405716](https://github.com/powersunray/fault-tolerant-distributed-task-scheduler/actions/runs/42779405716).

## Runtime

Recorded NAM-06 Docker evidence is in NAM-06 and the final report, separate from
packaged-process samples. Fresh assembly rerun status is recorded below.

- [x] Recorded normal Docker demo: FIBONACCI 10 = 55, attempt 1, duplicate ID preserved.
- [x] Recorded worker-failure Docker demo: different worker completes attempt 2.
- [x] Recorded leader-failure Docker demo: automatic re-registration, same worker PID, attempt 1.
- [x] Recorded isolated cleanup preserved unrelated containers.
- [x] Fresh assembly normal Docker demo passed.
- [x] Fresh assembly worker-failure Docker demo passed.
- [x] Fresh assembly leader-failure Docker demo passed after registry connectivity recovered; see the failed-build record below.
- [x] Fresh post-run inspection confirms no demo containers/networks remain and all four baseline containers are preserved.

## Documentation

- [x] Integrated report draft created: [FINAL_REPORT.md](FINAL_REPORT.md), sections 1–14.
- [x] Twelve-slide content plan created: [FINAL_SLIDES.md](FINAL_SLIDES.md).
- [x] Human live-demo plan created: [FINAL_DEMO.md](FINAL_DEMO.md).
- [x] BIEU-06 worker architecture, failure detection, recovery and evidence incorporated.
- [x] HUY-06 election, replication, 15-failover evidence and reasoning incorporated.
- [x] Limitations distinguish volatile task/log/term/vote storage from durable Raft.
- [x] WorkerRegistry locality, at-least-once execution and missing incarnation/term fencing retained.
- [x] Static membership, no quorum lease, no compaction/snapshots and no Byzantine tolerance retained.
- [x] NAM-06 process, HUY-06 process and Docker datasets have separate provenance/sample sizes.
- [ ] All members review technical claims, contribution attribution and numerical transcription.
- [ ] Exported figures/tables, slide density, pagination and references visually reviewed.

## Issue/project housekeeping

Observed on 2026-11-10; issue state changes remain human actions.

| Issue | Observed state | Interpretation / recommended action |
|---|---|---|
| [NAM-06 #6](https://github.com/powersunray/fault-tolerant-distributed-task-scheduler/issues/6) | Closed | Implementation/integration merged; review these final academic drafts |
| [BIEU-06 #12](https://github.com/powersunray/fault-tolerant-distributed-task-scheduler/issues/12) | Closed | Worker report first draft merged |
| [HUY-06 #18](https://github.com/powersunray/fault-tolerant-distributed-task-scheduler/issues/18) | Closed | Implementation, tests and report draft merged into `develop`, including PR #40 |

The final project issue audit now returns zero open issues. Technical correctness
remains supported by PR #40 and the recorded tests/CI, not by issue closure.
No issue state is changed by this documentation correction.

## Submission and rehearsal

- [x] Canonical repository URL: https://github.com/powersunray/fault-tolerant-distributed-task-scheduler
- [ ] Human confirms the final submission branch/tag/commit; no milestone merge is performed here.
- [ ] Report exported to the required format and visually checked.
- [ ] Slide plan turned into the final deck, exported and visually checked.
- [ ] All three live scenarios rehearsed with speaker handovers and cleanup.
- [ ] Authentic saved evidence prepared as a clearly labeled fallback.
- [ ] Member contribution description approved by all members.
- [ ] TODO: lecturer-specific requirement — filename, template, format, submission portal and presentation duration.
- [ ] TODO: lecturer-specific requirement — confirm deadline/delivery instructions against course announcements.

Repository planning records an internal code-freeze target of 2026-11-25 and an
official deadline of 2026-12-12. These are the recorded project dates, not a newly
verified lecturer instruction. Do not invent naming or export requirements.

## Fresh verification record

Fresh assembly verification ran on 2026-11-10 against the baseline above, with only
Markdown drafts/index updates in the working tree. Environment: macOS 27.2 aarch64,
Microsoft OpenJDK 21.0.11, Maven 3.10.0. `mvn clean verify` returned BUILD SUCCESS:

| Test layer | Count | Failures | Errors | Skips |
|---|---:|---:|---:|---:|
| Surefire unit/component: common 14, scheduler 308, client 66, worker 37 | 425 | 0 | 0 | 0 |
| Failsafe packaged-process integration, including HUY-06's new test | 8 | 0 | 0 | 0 |
| Full Maven total | 433 | 0 | 0 | 0 |
| Separate Python demo orchestration suite | 7 | 0 | 0 | 0 |

The normal build exercised three rounds in `LeaderFailoverProcessIT` as well as
normal execution, worker recovery, surviving-worker leader failover, follower-local
catch-up, combined failure and no-majority non-commit. This is a fresh regression,
not another execution of the historical 15-failover measurement batch. Compose
configuration, shell syntax, relative document links and report/slide structure
checks passed. No production, protocol, test or demo behavior changed for assembly.

### Fresh Docker batch — kept separate from historical measurements

Docker was available. The existing scripts ran sequentially, built images and
started isolated six-container projects. Each scenario had one completed runtime
execution. Evidence CSV: ignored `results/final-assembly-docker-2026-11-10-598c5b.csv`;
terminal logs were retained outside the source tree. These observations are not
pooled with the historical process or Docker tables in the report.

| Scenario | Fresh observed result |
|---|---|
| Normal | node-3; worker-1; COMPLETED, attempt 1, result 55; duplicate task ID unchanged |
| Worker failure | node-2 leading; killed worker-1; worker-3 completed attempt 2, `Slept 15000 ms` |
| Leader failure | node-3 -> node-2; worker-1 PID unchanged; completed attempt 1, `Slept 15000 ms` |

The first leader-demo invocation failed **before application containers started**:
Docker Hub TLS handshake timed out while resolving `eclipse-temurin:21-jre` build
metadata. A registry connectivity check then returned the normal authentication
challenge and the image manifest lookup succeeded. The unchanged leader script
was rerun once and passed. The initial failed-build log and successful rerun log
were both retained. No timeout, assertion, configuration or production change was
used to obtain success; this was an external registry/build failure, not a scheduler
or test-timing failure.

| Fresh Docker metric (one observation each) | ms |
|---|---:|
| Worker kill -> committed requeue | 3388 |
| Worker kill -> attempt 2 RUNNING | 4484 |
| Worker kill -> completion | 19758 |
| Leader kill -> replacement ready | 2459 |
| Leader kill -> worker re-registration | 2829 |
| Leader kill -> completion | 10570 |

Cleanup inspection found no `nam06-demo-*` containers or networks. All four
pre-existing unrelated containers retained their original running/stopped states.
The values are monotonic poll observations for this fresh batch, not performance
guarantees. Human presentation rehearsal is still required.
