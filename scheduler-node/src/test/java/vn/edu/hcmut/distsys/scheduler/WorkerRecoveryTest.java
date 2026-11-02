package vn.edu.hcmut.distsys.scheduler;

import org.junit.jupiter.api.Test;
import vn.edu.hcmut.distsys.scheduler.coordination.CoordinationState;
import vn.edu.hcmut.distsys.scheduler.task.*;
import vn.edu.hcmut.distsys.scheduler.worker.*;
import java.time.Clock;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import static org.junit.jupiter.api.Assertions.*;

class WorkerRecoveryTest {
    private final AtomicLong ticks = new AtomicLong();
    private final WorkerRegistry workers = new WorkerRegistry(new WorkerLivenessConfig(100, 200, 10),
            Clock.systemUTC(), ticks::get);
    private final InMemoryTaskRepository tasks = new InMemoryTaskRepository();
    private final CoordinationState coordination = new CoordinationState("node");

    private void time(long ms) { ticks.set(TimeUnit.MILLISECONDS.toNanos(ms)); }
    private void leader() { assertTrue(coordination.becomeLeader(coordination.becomeCandidate().orElseThrow())); }
    private TaskRecord assigned(String id, int attempt, boolean running) {
        tasks.create(id, id, "SLEEP 100");
        tasks.assign(id, "dead", attempt);
        if (running) tasks.reportStarted(id, "dead", attempt);
        return tasks.findByTaskId(id).orElseThrow();
    }
    private TaskDispatcher dispatcher() {
        return new TaskDispatcher(tasks, workers, 10, (worker, task) -> {
            assertFalse(Thread.holdsLock(workers));
            assertFalse(Thread.holdsLock(coordination));
            assertEquals("live", worker.workerId());
            return true;
        }, new TaskRetryPolicy(3), LeaderAuthority.forNode(coordination));
    }

    @Test void recoversAssignedAndRunningAtFailureBoundaryButNotSuspected() {
        leader();
        workers.register("dead", "localhost", 1234);
        var assigned = assigned("a", 1, false);
        var running = assigned("b", 1, true);
        try (var dispatcher = dispatcher()) {
            time(199);
            dispatcher.dispatchOnce();
            assertSame(assigned, tasks.findByTaskId("a").orElseThrow());
            assertSame(running, tasks.findByTaskId("b").orElseThrow());
            time(200);
            workers.register("live", "localhost", 1235);
            dispatcher.dispatchOnce();
            for (String id : new String[]{"a", "b"}) {
                var next = tasks.findByTaskId(id).orElseThrow();
                assertEquals(2, next.attempt());
                assertEquals("live", next.assignedWorkerId());
                assertFalse(tasks.reportResult(id, "dead", 1, true, "late"));
                assertTrue(tasks.reportStarted(id, "live", 2));
                assertTrue(tasks.reportResult(id, "live", 2, true, "done"));
            }
            dispatcher.dispatchOnce();
            assertEquals(TaskState.COMPLETED, tasks.findByTaskId("a").orElseThrow().state());
        }
    }

    @Test void pendingWaitsWithoutWorkersAndExhaustedFailsWithoutAttemptFour() {
        leader();
        workers.register("dead", "localhost", 1234);
        assigned("retry", 1, true);
        assigned("exhausted", 3, true);
        var completed = assigned("complete", 1, true);
        tasks.complete(completed.taskId(), "done");
        time(200);
        try (var dispatcher = dispatcher()) {
            dispatcher.dispatchOnce();
            dispatcher.dispatchOnce();
        }
        var retry = tasks.findByTaskId("retry").orElseThrow();
        assertEquals(TaskState.PENDING, retry.state());
        assertEquals(1, retry.attempt());
        assertNull(retry.assignedWorkerId());
        var exhausted = tasks.findByTaskId("exhausted").orElseThrow();
        assertEquals(TaskState.FAILED, exhausted.state());
        assertEquals(3, exhausted.attempt());
        assertEquals(TaskState.COMPLETED, tasks.findByTaskId("complete").orElseThrow().state());
    }

    @Test void followerAndCandidateDoNotRecoverAndSameDispatcherWorksAfterElection() {
        workers.register("dead", "localhost", 1234);
        var original = assigned("task", 1, true);
        time(200);
        try (var dispatcher = dispatcher()) {
            dispatcher.dispatchOnce();
            assertSame(original, tasks.findByTaskId("task").orElseThrow());
            long term = coordination.becomeCandidate().orElseThrow();
            dispatcher.dispatchOnce();
            assertSame(original, tasks.findByTaskId("task").orElseThrow());
            assertTrue(coordination.becomeLeader(term));
            dispatcher.dispatchOnce();
            assertEquals(TaskState.PENDING, tasks.findByTaskId("task").orElseThrow().state());
        }
    }

    @Test void renewedHeartbeatOrRegistrationPreventsRecoveryAndMissingWorkerIsNotFailure() {
        leader();
        workers.register("dead", "localhost", 1234);
        var original = assigned("task", 1, true);
        tasks.create("unknown", "unknown", "SLEEP 100");
        var unknown = tasks.assign("unknown", "missing", 1);
        time(200);
        assertEquals(WorkerStatus.UNAVAILABLE, workers.findById("dead").orElseThrow().status());
        workers.heartbeat("dead");
        try (var dispatcher = dispatcher()) {
            dispatcher.dispatchOnce();
            assertSame(original, tasks.findByTaskId("task").orElseThrow());
            time(400);
            workers.register("dead", "localhost", 4321);
            dispatcher.dispatchOnce();
            assertSame(original, tasks.findByTaskId("task").orElseThrow());
            assertSame(unknown, tasks.findByTaskId("unknown").orElseThrow());
        }
    }
}
