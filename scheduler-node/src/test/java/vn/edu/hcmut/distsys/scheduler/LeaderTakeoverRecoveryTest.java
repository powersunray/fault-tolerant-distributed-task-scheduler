package vn.edu.hcmut.distsys.scheduler;

import org.junit.jupiter.api.Test;
import vn.edu.hcmut.distsys.scheduler.coordination.CoordinationState;
import vn.edu.hcmut.distsys.scheduler.replication.TaskCommands;
import vn.edu.hcmut.distsys.scheduler.replication.TaskEventProposer;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;
import vn.edu.hcmut.distsys.scheduler.task.TaskRecord;
import vn.edu.hcmut.distsys.scheduler.task.TaskRetryPolicy;
import vn.edu.hcmut.distsys.scheduler.task.TaskState;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerLivenessConfig;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerRegistry;

import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/** Spec section 12.3 with a fake clock: what a new leader does with tasks it inherited. */
class LeaderTakeoverRecoveryTest {
    private static final long GRACE_MS = 1_000;

    private final AtomicLong ticks = new AtomicLong();
    private final WorkerRegistry workers = new WorkerRegistry(new WorkerLivenessConfig(10_000, 20_000, 10),
            Clock.systemUTC(), ticks::get);
    private final InMemoryTaskRepository tasks = new InMemoryTaskRepository();
    private final CoordinationState coordination = new CoordinationState("node-1");
    private final List<TaskRecord> delivered = new ArrayList<>();

    private void time(long ms) {
        ticks.set(TimeUnit.MILLISECONDS.toNanos(ms));
    }

    private void lead() {
        assertTrue(coordination.becomeLeader(coordination.becomeCandidate().orElseThrow()));
    }

    private TaskDispatcher dispatcher() {
        return new TaskDispatcher(tasks, new TaskCommands(tasks, TaskEventProposer.local(tasks)), workers, 100,
                (worker, task) -> delivered.add(task), new TaskRetryPolicy(3),
                LeaderAuthority.forNode(coordination), GRACE_MS, ticks::get);
    }

    private TaskRecord inherited(String id, String worker, boolean running) {
        tasks.create(id, id, "p");
        tasks.assign(id, worker, 1);
        if (running) {
            tasks.reportStarted(id, worker, 1);
        }
        return tasks.findByTaskId(id).orElseThrow();
    }

    @Test
    void retainedUnavailableWorkerCannotBypassTakeoverGrace() {
        workers.register("live", "localhost", 1234);
        time(20_000);
        lead();
        var running = inherited("a", "live", true);
        try (var dispatcher = dispatcher()) {
            dispatcher.dispatchOnce();
            time(20_000 + GRACE_MS - 1);
            dispatcher.dispatchOnce();
            assertSame(running, tasks.findByTaskId("a").orElseThrow());
            time(20_000 + GRACE_MS);
            dispatcher.dispatchOnce();
        }
        assertEquals(TaskState.PENDING, tasks.findByTaskId("a").orElseThrow().state());
        assertEquals(1, tasks.findByTaskId("a").orElseThrow().attempt());
    }

    @Test
    void survivingWorkerRenewsExpiredLocalEntryDuringGraceAndKeepsAttemptOne() {
        workers.register("live", "localhost", 1234);
        time(20_000);
        lead();
        var running = inherited("a", "live", true);
        try (var dispatcher = dispatcher()) {
            dispatcher.dispatchOnce();
            time(20_000 + GRACE_MS / 2);
            workers.register("live", "localhost", 1234);
            time(20_000 + GRACE_MS);
            dispatcher.dispatchOnce();
        }
        assertSame(running, tasks.findByTaskId("a").orElseThrow());
        assertTrue(delivered.isEmpty());
    }

    @Test
    void currentLeaderAssignmentsDoNotReceiveInheritedTaskGrace() {
        workers.register("gone", "localhost", 1234);
        time(20_000);
        lead();
        try (var dispatcher = dispatcher()) {
            dispatcher.dispatchOnce();
            inherited("mine", "gone", true);
            dispatcher.dispatchOnce();
        }
        assertEquals(TaskState.PENDING, tasks.findByTaskId("mine").orElseThrow().state());
        assertEquals(1, tasks.findByTaskId("mine").orElseThrow().attempt());
    }

    @Test
    void newerAssignmentOfAnInheritedTaskDoesNotReceiveTheOldAttemptGrace() {
        workers.register("gone", "localhost", 1234);
        time(20_000);
        lead();
        inherited("a", "gone", true);
        try (var dispatcher = dispatcher()) {
            dispatcher.dispatchOnce();
            tasks.transition("a", TaskState.PENDING);
            tasks.assign("a", "gone", 2);
            tasks.reportStarted("a", "gone", 2);
            dispatcher.dispatchOnce();
        }
        assertEquals(TaskState.PENDING, tasks.findByTaskId("a").orElseThrow().state());
        assertEquals(2, tasks.findByTaskId("a").orElseThrow().attempt());
    }

    @Test
    void nothingIsRequeuedDuringTheGracePeriod() {
        lead();
        var assigned = inherited("a", "gone", false);
        var running = inherited("b", "gone", true);
        try (var dispatcher = dispatcher()) {
            dispatcher.dispatchOnce();
            time(GRACE_MS - 1);
            dispatcher.dispatchOnce();
        }
        assertSame(assigned, tasks.findByTaskId("a").orElseThrow());
        assertSame(running, tasks.findByTaskId("b").orElseThrow());
    }

    @Test
    void afterGraceTasksOfUnknownWorkersReturnToPendingAndKeepTheirAttempt() {
        lead();
        inherited("a", "gone", false);
        inherited("b", "gone", true);
        try (var dispatcher = dispatcher()) {
            dispatcher.dispatchOnce();
            time(GRACE_MS);
            dispatcher.dispatchOnce();
        }
        for (String id : List.of("a", "b")) {
            var task = tasks.findByTaskId(id).orElseThrow();
            assertEquals(TaskState.PENDING, task.state());
            assertEquals(1, task.attempt());
            assertNull(task.assignedWorkerId());
        }
    }

    @Test
    void assignedTaskOfAHealthyWorkerIsRecoveredBecauseDeliveryIsUnknown() {
        lead();
        workers.register("live", "localhost", 1234);
        inherited("a", "live", false);
        try (var dispatcher = dispatcher()) {
            dispatcher.dispatchOnce();
            time(GRACE_MS);
            dispatcher.dispatchOnce();
        }
        // Requeued, then claimed again in the same cycle: attempt 2 actually gets delivered.
        assertEquals(1, delivered.size());
        assertEquals(2, delivered.getFirst().attempt());
    }

    @Test
    void runningTaskOfAKnownWorkerIsLeftAlone() {
        lead();
        workers.register("live", "localhost", 1234);
        var running = inherited("a", "live", true);
        try (var dispatcher = dispatcher()) {
            dispatcher.dispatchOnce();
            time(GRACE_MS);
            dispatcher.dispatchOnce();
        }
        assertSame(running, tasks.findByTaskId("a").orElseThrow());
        assertTrue(delivered.isEmpty());
    }

    @Test
    void workerThatRegistersDuringGraceKeepsItsRunningTask() {
        lead();
        var running = inherited("a", "late", true);
        try (var dispatcher = dispatcher()) {
            dispatcher.dispatchOnce();
            time(GRACE_MS / 2);
            workers.register("late", "localhost", 1234);
            time(GRACE_MS);
            dispatcher.dispatchOnce();
        }
        assertSame(running, tasks.findByTaskId("a").orElseThrow());
    }

    @Test
    void assignedTaskThatStartsDuringGraceIsLeftAlone() {
        lead();
        workers.register("live", "localhost", 1234);
        inherited("a", "live", false);
        try (var dispatcher = dispatcher()) {
            dispatcher.dispatchOnce();
            assertTrue(tasks.reportStarted("a", "live", 1));
            var running = tasks.findByTaskId("a").orElseThrow();
            time(GRACE_MS);
            dispatcher.dispatchOnce();
            assertSame(running, tasks.findByTaskId("a").orElseThrow());
        }
    }

    @Test
    void assignmentsThisLeaderMadeAreNotInherited() {
        lead();
        workers.register("live", "localhost", 1234);
        try (var dispatcher = dispatcher()) {
            dispatcher.dispatchOnce(); // term's first cycle: nothing to inherit
            tasks.create("mine", "mine", "p");
            dispatcher.dispatchOnce(); // delivered as attempt 1, the worker has not started it yet
            time(GRACE_MS * 2);
            dispatcher.dispatchOnce();
        }
        assertEquals(1, delivered.size());
        assertEquals(TaskState.ASSIGNED, tasks.findByTaskId("mine").orElseThrow().state());
        assertEquals(1, tasks.findByTaskId("mine").orElseThrow().attempt());
    }

    @Test
    void followerDoesNothingAndGraceRestartsWhenLeadershipReturns() {
        var task = inherited("a", "gone", false);
        try (var dispatcher = dispatcher()) {
            dispatcher.dispatchOnce();
            time(GRACE_MS * 5);
            dispatcher.dispatchOnce();
            assertSame(task, tasks.findByTaskId("a").orElseThrow(), "not leader");

            lead();
            dispatcher.dispatchOnce();
            assertSame(task, tasks.findByTaskId("a").orElseThrow(), "grace counts from this term's first cycle");
            coordination.observeTerm(5);
            lead(); // leads again in a newer term, with no follower cycle in between
            time(GRACE_MS * 5 + GRACE_MS - 1);
            dispatcher.dispatchOnce();
            assertSame(task, tasks.findByTaskId("a").orElseThrow(), "the new term has a new grace period");
            time(GRACE_MS * 7);
            dispatcher.dispatchOnce();
            assertEquals(TaskState.PENDING, tasks.findByTaskId("a").orElseThrow().state());
        }
    }
}
