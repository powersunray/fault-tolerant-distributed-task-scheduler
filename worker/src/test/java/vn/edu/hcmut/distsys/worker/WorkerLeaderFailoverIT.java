package vn.edu.hcmut.distsys.worker;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import vn.edu.hcmut.distsys.proto.TaskStatus;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

/** Phase 1 acceptance scenario retained on the shared packaged-process fixture. */
@Timeout(90)
class WorkerLeaderFailoverIT {
    @TempDir Path temporary;

    @Test void survivingWorkerReregistersAndCompletesAttemptOneOnTheReplacementLeader() throws Exception {
        try (var cluster = new ProcessCluster(temporary, 1)) {
            try {
                cluster.start(false);
                var submitted = cluster.submit("surviving-worker-failover", "SLEEP 9000");
                String oldLeader = submitted.getLeaderId();
                String id = submitted.getTaskId();
                var running = cluster.awaitTask(id, t -> t.getStatus() == TaskStatus.RUNNING, "running attempt 1");
                assertEquals(1, running.getAttempt());
                String owner = running.getAssignedWorkerId();
                long workerPid = cluster.workerPid(owner);
                int before = cluster.log(owner).length();
                cluster.stopScheduler(oldLeader);
                String replacement = cluster.awaitReplacement(oldLeader);
                cluster.awaitReregistration(owner, replacement, before);
                assertEquals(TaskStatus.RUNNING, cluster.query(id).getStatus());
                assertEquals(1, cluster.query(id).getAttempt());
                var completed = cluster.awaitCompleted(id, 1, "Slept 9000 ms");
                assertEquals(owner, completed.getAssignedWorkerId());
                assertTrue(cluster.workerAlive(owner)); assertEquals(workerPid, cluster.workerPid(owner));
                assertEquals(1, cluster.log(owner).lines().filter(line -> line.contains("RUNNING taskId=" + id)).count());
                assertFalse(cluster.log(owner).contains("taskId=" + id + " attempt=2"));
                assertFalse(cluster.replay(completed, "duplicate"));
                assertEquals(completed, cluster.query(id));
                var next = cluster.submit("after-worker-reattachment", "FIBONACCI 10");
                cluster.awaitCompleted(next.getTaskId(), 1, "55");
            } catch (Throwable error) { cluster.dumpLogs(); throw error; }
        }
    }
}
