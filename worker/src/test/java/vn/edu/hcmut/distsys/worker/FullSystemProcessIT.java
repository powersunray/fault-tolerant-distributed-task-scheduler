package vn.edu.hcmut.distsys.worker;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import vn.edu.hcmut.distsys.proto.*;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/** Four required system scenarios share one real three-scheduler/three-worker deployment. */
@Timeout(150)
class FullSystemProcessIT {
    @TempDir Path temporary;

    @Test void normalWorkerFailureLeaderFailureAndFollowerRestartRemainCorrectEndToEnd() throws Exception {
        try (var cluster = new ProcessCluster(temporary, 3)) {
            var measurements = new RecoveryMeasurements();
            try {
                cluster.start(true); // Workers retry before schedulers start in a different order.
                String leader = cluster.awaitReadyLeader();
                cluster.awaitWorkersRegistered(leader);

                var submitted = cluster.cli("submit", "normal-request", "FIBONACCI", "10");
                assertEquals(0, submitted.exit(), submitted.output());
                String id = ProcessCluster.fields(submitted.output().strip()).get("task_id");
                assertNotNull(id); assertFalse(id.isBlank());
                assertTrue(submitted.output().contains("status=PENDING"));
                assertEquals(id, cluster.submit("normal-request", "FIBONACCI 10").getTaskId());
                var conflict = assertThrows(StatusRuntimeException.class, () -> cluster.submit("normal-request", "FIBONACCI 11"));
                assertEquals(Status.Code.INVALID_ARGUMENT, conflict.getStatus().getCode());
                Task normal = cluster.awaitCompleted(id, 1, "55");
                for (var event : List.of(TaskEvent.EventCase.ASSIGNED, TaskEvent.EventCase.RUNNING, TaskEvent.EventCase.FINISHED)) {
                    cluster.awaitCommittedEvent(id, event, 1);
                }
                var status = cluster.cli("status", id);
                assertEquals(0, status.exit(), status.output());
                assertTrue(status.output().contains("status=COMPLETED attempt=1"));
                assertTrue(status.output().contains("result=55"));
                assertEquals(0, cluster.cli("wait", id, "5").exit());
                for (String node : cluster.schedulerIds()) {
                    cluster.awaitConverged(node, normal, 1);
                    assertEquals(1, cluster.localTasks(node).values().stream()
                            .filter(t -> t.clientRequestId().equals("normal-request")).count(), "duplicate logical task on " + node);
                }
                cluster.awaitCompleted(cluster.submit("normal-primes", "PRIME_COUNT 2 20").getTaskId(), 1, "8");
                cluster.awaitCompleted(cluster.submit("normal-sleep", "SLEEP 200").getTaskId(), 1, "Slept 200 ms");
                System.out.println("SCENARIO_NORMAL PASSED attempt=1 status=COMPLETED");

                String recoveryId = cluster.submit("worker-failure", "SLEEP 5000").getTaskId();
                Task first = cluster.awaitTask(recoveryId, t -> t.getStatus() == TaskStatus.RUNNING, "worker failure attempt 1");
                assertEquals(1, first.getAttempt());
                String failedWorker = first.getAssignedWorkerId();
                long workerKilled = measurements.start();
                cluster.stopWorker(failedWorker);
                cluster.await(() -> {
                    String current = cluster.readyLeader();
                    return current != null && cluster.log(current).contains("workerId=" + failedWorker + " status=UNAVAILABLE");
                },
                        "failed worker liveness detection");
                cluster.awaitCommittedEvent(recoveryId, TaskEvent.EventCase.REQUEUED, 1);
                measurements.record("worker-failure", "worker_kill_to_requeue_ms", workerKilled, leader, leader, failedWorker, 1);
                Task second = cluster.awaitTask(recoveryId, t -> t.getStatus() == TaskStatus.RUNNING && t.getAttempt() == 2,
                        "replacement running attempt 2");
                assertNotEquals(first.getAssignedWorkerId(), second.getAssignedWorkerId());
                measurements.record("worker-failure", "worker_kill_to_attempt2_running_ms", workerKilled,
                        leader, leader, second.getAssignedWorkerId(), 2);
                assertFalse(cluster.replay(first, "delayed-attempt-1"));
                assertEquals(second, cluster.query(recoveryId));
                cluster.awaitCompleted(recoveryId, 2, "Slept 5000 ms");
                measurements.record("worker-failure", "worker_kill_to_completion_ms", workerKilled,
                        leader, leader, second.getAssignedWorkerId(), 2);
                cluster.restartWorker(failedWorker);
                cluster.awaitWorkersRegistered(cluster.awaitReadyLeader());
                System.out.println("SCENARIO_WORKER_FAILURE PASSED attempt=2 status=COMPLETED stale_rejected=true");

                var failover = cluster.submit("leader-failure", "SLEEP 8000");
                String oldLeader = failover.getLeaderId();
                String failoverId = failover.getTaskId();
                Task surviving = cluster.awaitTask(failoverId, t -> t.getStatus() == TaskStatus.RUNNING, "surviving attempt 1");
                assertEquals(1, surviving.getAttempt());
                String owner = surviving.getAssignedWorkerId();
                long pid = cluster.workerPid(owner);
                int registrationOffset = cluster.log(owner).length();
                String unchangedAddresses = cluster.addresses;
                long leaderKilled = measurements.start();
                cluster.stopScheduler(oldLeader);
                String replacement = cluster.awaitReplacement(oldLeader);
                measurements.record("leader-failure", "leader_kill_to_new_leader_ms", leaderKilled, oldLeader, replacement, owner, 1);
                assertNotEquals(oldLeader, replacement);
                cluster.awaitReregistration(owner, replacement, registrationOffset);
                measurements.record("leader-failure", "leader_kill_to_worker_reregister_ms", leaderKilled, oldLeader, replacement, owner, 1);
                assertEquals(1, cluster.query(failoverId).getAttempt());
                assertEquals(TaskStatus.RUNNING, cluster.query(failoverId).getStatus());
                assertEquals(failoverId, cluster.submit("leader-failure", "SLEEP 8000").getTaskId());
                Task survived = cluster.awaitCompleted(failoverId, 1, "Slept 8000 ms");
                measurements.record("leader-failure", "leader_kill_to_completion_ms", leaderKilled, oldLeader, replacement, owner, 1);
                assertEquals(owner, survived.getAssignedWorkerId());
                assertEquals(pid, cluster.workerPid(owner)); assertTrue(cluster.workerAlive(owner));
                assertEquals(unchangedAddresses, cluster.addresses);
                assertEquals(1, cluster.log(owner).lines().filter(line -> line.contains("RUNNING taskId=" + failoverId)).count());
                assertFalse(cluster.log(owner).contains("taskId=" + failoverId + " attempt=2"));
                System.out.println("SCENARIO_LEADER_FAILURE PASSED old=" + oldLeader + " replacement=" + replacement
                        + " attempt=1 status=COMPLETED same_worker_pid=true");

                // Restore three healthy schedulers before testing a different follower restart.
                cluster.startScheduler(oldLeader);
                cluster.awaitConverged(oldLeader, survived, cluster.commitIndex(replacement));
                String followerLeader = cluster.awaitReadyLeader();
                String follower = cluster.schedulerIds().stream().filter(node -> !node.equals(followerLeader)).findFirst().orElseThrow();
                assertNotEquals(followerLeader, follower);
                cluster.stopScheduler(follower);
                Task whileStopped = cluster.awaitCompleted(cluster.submit("while-follower-stopped", "FIBONACCI 12").getTaskId(), 1, "144");
                long barrier = cluster.commitIndex(followerLeader);
                assertTrue(barrier > 0);
                long followerRestarted = measurements.start();
                cluster.startScheduler(follower);
                cluster.await(() -> cluster.log(follower).contains("ready=false commitIndex=0 lastLogIndex=0"), "empty follower restart");
                cluster.awaitConverged(follower, whileStopped, barrier);
                cluster.awaitConverged(follower, normal, barrier);
                cluster.awaitConverged(follower, survived, barrier);
                measurements.record("follower-restart", "follower_restart_to_catchup_ms", followerRestarted,
                        followerLeader, followerLeader, whileStopped.getAssignedWorkerId(), 1);
                assertTrue(cluster.log(follower).contains("role=FOLLOWER ready=false"));
                System.out.println("SCENARIO_FOLLOWER_RESTART PASSED follower=" + follower + " local_commit_barrier=" + barrier
                        + " attempt=1 status=COMPLETED local_state_verified=true");

                // The remaining old leader may still report ready locally; it must not commit.
                String isolated = cluster.awaitReadyLeader();
                for (String node : cluster.schedulerIds()) if (!node.equals(isolated)) cluster.stopScheduler(node);
                assertEquals(normal, cluster.query(normal.getTaskId()));
                long before = cluster.commitIndex(isolated);
                var unavailable = assertThrows(StatusRuntimeException.class, () -> cluster.submit("no-majority", "FIBONACCI 10"));
                assertTrue(unavailable.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED
                        || unavailable.getStatus().getCode() == Status.Code.UNAVAILABLE);
                assertEquals(normal, cluster.query(normal.getTaskId()));
                assertEquals(before, cluster.commitIndex(isolated));
                assertTrue(cluster.localTasks(isolated).values().stream().noneMatch(t -> t.clientRequestId().equals("no-majority")));
                System.out.println("SCENARIO_NO_MAJORITY PASSED commit_index_unchanged=" + before);
            } catch (Throwable error) { cluster.dumpLogs(); throw error; }
        }
    }
}
