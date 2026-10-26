package vn.edu.hcmut.distsys.scheduler.task;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.*;
import static vn.edu.hcmut.distsys.scheduler.task.TaskState.*;

@Timeout(10)
class TaskAttemptSemanticsTest {
    private final AtomicInteger clockReads = new AtomicInteger();
    private final InMemoryTaskRepository tasks = new InMemoryTaskRepository(new Clock() {
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public Instant instant() { return Instant.EPOCH.plusSeconds(clockReads.getAndIncrement()); }
    });
    private final TaskRetryPolicy policy = new TaskRetryPolicy(3);

    @Test
    void assignmentConsumesAttemptAndRecoveryRequeueDoesNot() {
        var pending = tasks.create("task", "request", "payload");
        assertEquals(0, pending.attempt());
        var first = tasks.claimPendingTask("task", "worker", policy).orElseThrow();
        assertEquals(1, first.attempt());
        assertTrue(tasks.reportStarted("task", "worker", 1));
        var running = current();
        assertTrue(tasks.requeueForRetry(running));
        assertEquals(PENDING, current().state());
        assertEquals(1, current().attempt());
        assertNull(current().assignedWorkerId());
        var second = tasks.claimPendingTask("task", "other", policy).orElseThrow();
        assertEquals(ASSIGNED, second.state());
        assertEquals(2, second.attempt());
        assertEquals("other", second.assignedWorkerId());
    }

    @ParameterizedTest
    @EnumSource(TaskState.class)
    void delayedAttemptOneCannotChangeAttemptTwoInAnyState(TaskState state) {
        secondAssignment();
        switch (state) {
            case PENDING -> assertTrue(tasks.requeueForRetry(current()));
            case ASSIGNED -> { }
            case RUNNING -> assertTrue(tasks.reportStarted("task", "worker", 2));
            case COMPLETED, FAILED -> {
                assertTrue(tasks.reportStarted("task", "worker", 2));
                assertTrue(tasks.reportResult("task", "worker", 2, state == COMPLETED, "current outcome"));
            }
        }
        var before = current();
        assertFalse(tasks.reportStarted("task", "worker", 1));
        assertSame(before, current());
        assertRejectedWithoutMutation("worker", 1, true);
        assertRejectedWithoutMutation("worker", 1, false);
    }

    @Test
    void wrongWorkerFutureAttemptAndPrematureResultLeaveSnapshotAndTimestampsUnchanged() {
        tasks.create("task", "request", "payload");
        assertRejectedWithoutMutation("worker", 1, true);
        tasks.claimPendingTask("task", "worker", policy).orElseThrow();
        assertRejectedWithoutMutation("worker", 1, true);
        assertTrue(tasks.reportStarted("task", "worker", 1));
        assertRejectedWithoutMutation("other", 1, true);
        assertRejectedWithoutMutation("worker", 2, true);
        assertRejectedWithoutMutation("worker", 0, true);
        assertFalse(tasks.reportResult("unknown", "worker", 1, true, "unknown"));
        assertTrue(tasks.findByTaskId("unknown").isEmpty());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void duplicateTerminalResultsNeverOverwriteOriginalOutcome(boolean success) {
        runningFirstAttempt();
        assertTrue(tasks.reportResult("task", "worker", 1, success, "original"));
        var terminal = current();
        assertEquals(success ? COMPLETED : FAILED, terminal.state());
        assertEquals("original", terminal.result());
        assertRejectedWithoutMutation("worker", 1, true);
        assertRejectedWithoutMutation("worker", 1, false);
        assertFalse(tasks.requeueForRetry(terminal));
        assertTrue(tasks.claimPendingTask("task", "worker", policy).isEmpty());
        assertSame(terminal, current());
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 3, 5})
    void boundedClaimsExhaustExactlyTheConfiguredNumberOfAttempts(int maximum) {
        var configured = new TaskRetryPolicy(maximum);
        var created = tasks.create("task", "request", "payload");
        for (int attempt = 1; attempt <= maximum; attempt++) {
            var assignment = tasks.claimPendingTask("task", "worker", configured).orElseThrow();
            assertEquals(attempt, assignment.attempt());
            assertTrue(tasks.requeueAfterDeliveryFailure(assignment));
            assertEquals(attempt, current().attempt());
        }
        assertTrue(tasks.claimPendingTask("task", "worker", configured).isEmpty());
        var failed = current();
        assertEquals(FAILED, failed.state());
        assertEquals(maximum, failed.attempt());
        assertNull(failed.assignedWorkerId());
        assertEquals(created.createdAt(), failed.createdAt());
        assertTrue(failed.result().contains("attempt limit exhausted"));
        assertTrue(failed.result().contains("maxAttempts=" + maximum));
        assertTrue(tasks.claimPendingTask("task", "worker", configured).isEmpty());
        assertSame(failed, current());
        assertRejectedWithoutMutation("worker", maximum, true);
    }

    @Test
    void maximumIntegerBudgetFailsWithoutOverflowAndInternalClaimRemainsUnrestricted() {
        tasks.create("task", "request", "payload");
        tasks.assign("task", "worker", Integer.MAX_VALUE);
        tasks.transition("task", PENDING);
        assertTrue(tasks.claimPendingTask("task", "worker", new TaskRetryPolicy(Integer.MAX_VALUE)).isEmpty());
        assertEquals(FAILED, current().state());
        tasks.create("internal", "internal-request", "payload");
        tasks.assign("internal", "worker", 3);
        tasks.transition("internal", PENDING);
        assertEquals(4, tasks.claimPendingTask("internal", "worker").orElseThrow().attempt());
    }

    @Test
    void recoveryRejectsOldOwnershipProgressAndAlreadyRecoveredObservations() {
        tasks.create("task", "request", "payload");
        var assigned = tasks.claimPendingTask("task", "worker", policy).orElseThrow();
        assertTrue(tasks.reportStarted("task", "worker", 1));
        var running = current();
        assertFalse(tasks.requeueForRetry(assigned));
        var wrongWorker = new TaskRecord(running.taskId(), running.clientRequestId(), running.payload(), RUNNING,
                "other", 1, null, running.createdAt(), running.updatedAt());
        assertFalse(tasks.requeueForRetry(wrongWorker));
        assertSame(running, current());
        assertTrue(tasks.requeueForRetry(running));
        var recovered = current();
        assertFalse(tasks.requeueForRetry(running));
        assertFalse(tasks.requeueForRetry(recovered));
        assertSame(recovered, current());
        tasks.claimPendingTask("task", "worker", policy).orElseThrow();
        assertFalse(tasks.requeueForRetry(assigned));
        assertFalse(tasks.requeueForRetry(running));
        assertEquals(2, current().attempt());
        tasks.reportStarted("task", "worker", 2);
        var latestRunning = current();
        tasks.reportResult("task", "worker", 2, true, "done");
        var completed = current();
        assertFalse(tasks.requeueForRetry(latestRunning));
        assertSame(completed, current());
    }

    @Test
    void concurrentTerminalReportsHaveExactlyOneWinner() throws Exception {
        runningFirstAttempt();
        var results = concurrently(List.of(
                () -> tasks.reportResult("task", "worker", 1, true, "success"),
                () -> tasks.reportResult("task", "worker", 1, false, "failure")));
        assertEquals(1, results.stream().filter(Boolean::booleanValue).count());
        assertEquals(results.getFirst() ? COMPLETED : FAILED, current().state());
        assertEquals(results.getFirst() ? "success" : "failure", current().result());
    }

    @Test
    void concurrentStaleReportsCannotOverwriteCurrentAttemptCompletion() throws Exception {
        secondAssignment();
        var results = concurrently(List.of(
                () -> tasks.reportResult("task", "worker", 1, true, "old success"),
                () -> tasks.reportResult("task", "worker", 1, false, "old failure"),
                () -> {
                    assertTrue(tasks.reportStarted("task", "worker", 2));
                    return tasks.reportResult("task", "worker", 2, true, "current");
                }));
        assertEquals(List.of(false, false, true), results);
        assertEquals(COMPLETED, current().state());
        assertEquals(2, current().attempt());
        assertEquals("current", current().result());
    }

    @Test
    void concurrentClaimsCannotConsumeMoreThanTheLastAvailableAttempt() throws Exception {
        secondAssignment();
        assertTrue(tasks.requeueForRetry(current()));
        var operations = new ArrayList<Callable<Boolean>>();
        for (int i = 0; i < 8; i++) {
            String worker = "worker-" + i;
            operations.add(() -> tasks.claimPendingTask("task", worker, policy).isPresent());
        }
        var results = concurrently(operations);
        assertEquals(1, results.stream().filter(Boolean::booleanValue).count());
        assertEquals(ASSIGNED, current().state());
        assertEquals(3, current().attempt());
    }

    @Test
    void rejectedResultLogsIdentityAndTheAtomicallyObservedSnapshot() {
        secondAssignment();
        assertTrue(tasks.reportStarted("task", "worker", 2));
        var messages = new ArrayList<String>();
        var logger = Logger.getLogger(InMemoryTaskRepository.class.getName());
        Handler handler = new Handler() {
            @Override public void publish(LogRecord record) {
                assertFalse(Thread.holdsLock(tasks), "Logging handlers must run outside the repository monitor");
                messages.add(record.getMessage());
            }
            @Override public void flush() { }
            @Override public void close() { }
        };
        logger.addHandler(handler);
        try {
            assertRejectedWithoutMutation("worker", 1, true);
        } finally {
            logger.removeHandler(handler);
        }
        assertEquals(List.of("STALE_RESULT_IGNORED taskId=task workerId=worker reportedAttempt=1 currentAttempt=2 currentState=RUNNING"), messages);
    }

    private void runningFirstAttempt() {
        tasks.create("task", "request", "payload");
        tasks.claimPendingTask("task", "worker", policy).orElseThrow();
        assertTrue(tasks.reportStarted("task", "worker", 1));
    }

    private void secondAssignment() {
        runningFirstAttempt();
        assertTrue(tasks.requeueForRetry(current()));
        tasks.claimPendingTask("task", "worker", policy).orElseThrow();
    }

    private TaskRecord current() {
        return tasks.findByTaskId("task").orElseThrow();
    }

    private void assertRejectedWithoutMutation(String worker, int attempt, boolean success) {
        TaskRecord before = current();
        int reads = clockReads.get();
        assertFalse(tasks.reportResult("task", worker, attempt, success, "late result"));
        assertSame(before, current(), "Rejected reports must preserve every field and timestamp");
        assertEquals(reads, clockReads.get(), "Rejected reports must not request an update timestamp");
    }

    private static List<Boolean> concurrently(List<Callable<Boolean>> operations) throws Exception {
        CountDownLatch ready = new CountDownLatch(operations.size());
        CountDownLatch start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(operations.size())) {
            List<Future<Boolean>> futures = new ArrayList<>();
            for (var operation : operations) {
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    assertTrue(start.await(5, TimeUnit.SECONDS));
                    return operation.call();
                }));
            }
            try {
                assertTrue(ready.await(5, TimeUnit.SECONDS));
            } finally {
                start.countDown();
            }
            List<Boolean> results = new ArrayList<>();
            for (var future : futures) results.add(future.get(5, TimeUnit.SECONDS));
            return results;
        }
    }
}
