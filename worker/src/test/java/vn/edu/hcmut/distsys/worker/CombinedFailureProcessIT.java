package vn.edu.hcmut.distsys.worker;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import vn.edu.hcmut.distsys.proto.TaskEvent;
import vn.edu.hcmut.distsys.proto.TaskStatus;
import java.nio.file.Path;
import static org.junit.jupiter.api.Assertions.*;

/** Paired process failures leave the new leader with an inherited task and no surviving owner. */
@Timeout(90)
class CombinedFailureProcessIT {
    @TempDir Path temporary;
    @Test void leaderAndOwningWorkerFailBeforeReattachmentAndAttemptTwoCompletes() throws Exception {
        try (var cluster = new ProcessCluster(temporary, 3)) {
            var measurements = new RecoveryMeasurements();
            try {
                cluster.start(false);
                var submitted = cluster.submit("combined-failure", "SLEEP 5000");
                var first = cluster.awaitTask(submitted.getTaskId(), t -> t.getStatus() == TaskStatus.RUNNING, "combined attempt 1");
                assertEquals(1, first.getAttempt());
                String owner = first.getAssignedWorkerId(), oldLeader = submitted.getLeaderId();
                int registrationOffset = cluster.log(owner).length();
                long killed = measurements.start();
                cluster.stopLeaderAndWorker(oldLeader, owner);
                String replacement = cluster.awaitReplacement(oldLeader);
                assertFalse(cluster.workerAlive(owner));
                assertFalse(cluster.log(owner).substring(registrationOffset).contains("WORKER_REGISTERED leaderId=" + replacement),
                        "Worker must not reattach before this takeover recovery scenario");
                cluster.awaitCommittedEvent(first.getTaskId(), TaskEvent.EventCase.REQUEUED, 1);
                cluster.await(() -> cluster.log(replacement).contains("TASK_REQUEUED reason=LEADER_TAKEOVER taskId=" + first.getTaskId()),
                        "committed takeover recovery log");
                var second = cluster.awaitTask(first.getTaskId(), t -> t.getStatus() == TaskStatus.RUNNING && t.getAttempt() == 2,
                        "combined replacement attempt 2");
                assertNotEquals(owner, second.getAssignedWorkerId());
                assertFalse(cluster.replay(first, "late-attempt-1"));
                assertEquals(second, cluster.query(first.getTaskId()));
                cluster.awaitCompleted(first.getTaskId(), 2, "Slept 5000 ms");
                measurements.record("combined-failure", "paired_failure_to_completion_ms", killed,
                        oldLeader, replacement, second.getAssignedWorkerId(), 2);
                System.out.println("SCENARIO_COMBINED_FAILURE PASSED attempt=2 status=COMPLETED stale_rejected=true");
            } catch (Throwable error) { cluster.dumpLogs(); throw error; }
        }
    }
}
