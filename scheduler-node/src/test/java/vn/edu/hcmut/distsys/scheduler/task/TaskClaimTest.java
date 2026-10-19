package vn.edu.hcmut.distsys.scheduler.task;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static vn.edu.hcmut.distsys.scheduler.task.TaskState.*;

@Timeout(10)
class TaskClaimTest {
    private final InMemoryTaskRepository repository = new InMemoryTaskRepository(
            Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));

    @Test
    void listsOnlyPendingTasksInStableOrderWithoutExposingMutableStorage() {
        repository.create("z", "rz", "payload");
        repository.create("a", "ra", "payload");
        for (TaskState state : List.of(ASSIGNED, RUNNING, COMPLETED, FAILED)) {
            String id = state.name();
            repository.create(id, "r-" + id, "payload");
            if (state != FAILED) repository.assign(id, "worker", 1);
            if (state == RUNNING || state == COMPLETED) repository.transition(id, RUNNING);
            if (state == COMPLETED) repository.complete(id, "output");
            if (state == FAILED) repository.transition(id, FAILED);
            assertTrue(repository.claimPendingTask(id, "other").isEmpty());
        }
        var snapshot = repository.listPendingTasks();
        assertEquals(List.of("a", "z"), snapshot.stream().map(TaskRecord::taskId).toList());
        assertThrows(UnsupportedOperationException.class, snapshot::clear);
        repository.claimPendingTask("a", "worker");
        assertEquals(PENDING, snapshot.getFirst().state());
        assertEquals(List.of("z"), repository.listPendingTasks().stream().map(TaskRecord::taskId).toList());
    }

    @Test
    void claimAssignsFirstAttemptAndCannotClaimAssignedTaskAgain() {
        repository.create("task", "request", "payload");
        var claimed = repository.claimPendingTask("task", "worker").orElseThrow();
        assertEquals(ASSIGNED, claimed.state());
        assertEquals("worker", claimed.assignedWorkerId());
        assertEquals(1, claimed.attempt());
        assertSame(claimed, repository.findByTaskId("task").orElseThrow());
        assertTrue(repository.claimPendingTask("task", "other").isEmpty());
        assertTrue(repository.claimPendingTask("missing", "worker").isEmpty());
    }

    @Test
    void deliveryFailureRetainsAttemptAndNextClaimIncrementsIt() {
        repository.create("task", "request", "payload");
        var first = repository.claimPendingTask("task", "worker").orElseThrow();
        assertTrue(repository.requeueAfterDeliveryFailure(first));
        var pending = repository.findByTaskId("task").orElseThrow();
        assertEquals(PENDING, pending.state());
        assertNull(pending.assignedWorkerId());
        assertEquals(1, pending.attempt());
        var second = repository.claimPendingTask("task", "other").orElseThrow();
        assertEquals(2, second.attempt());
        assertFalse(repository.requeueAfterDeliveryFailure(first));
        assertSame(second, repository.findByTaskId("task").orElseThrow());
    }

    @Test
    void deliveryFailureCannotOverwriteProgressedOrTerminalTask() {
        repository.create("task", "request", "payload");
        var assignment = repository.claimPendingTask("task", "worker").orElseThrow();
        var running = repository.transition("task", RUNNING);
        assertFalse(repository.requeueAfterDeliveryFailure(assignment));
        assertSame(running, repository.findByTaskId("task").orElseThrow());
        var completed = repository.complete("task", "output");
        assertFalse(repository.requeueAfterDeliveryFailure(assignment));
        assertSame(completed, repository.findByTaskId("task").orElseThrow());
    }

    @Test
    void invalidWorkerAndAttemptOverflowLeavePendingTaskUnchanged() {
        var pending = repository.create("task", "request", "payload");
        assertThrows(IllegalArgumentException.class, () -> repository.claimPendingTask("task", " "));
        assertSame(pending, repository.findByTaskId("task").orElseThrow());
        repository.assign("task", "worker", Integer.MAX_VALUE);
        var requeued = repository.transition("task", PENDING);
        assertThrows(ArithmeticException.class, () -> repository.claimPendingTask("task", "worker"));
        assertSame(requeued, repository.findByTaskId("task").orElseThrow());
    }

    @Test
    void concurrentClaimsHaveOneWinner() throws Exception {
        repository.create("task", "request", "payload");
        CountDownLatch ready = new CountDownLatch(8);
        CountDownLatch start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(8)) {
            List<Future<Optional<TaskRecord>>> results = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                String worker = "worker-" + i;
                results.add(executor.submit(() -> {
                    ready.countDown();
                    assertTrue(start.await(5, TimeUnit.SECONDS));
                    return repository.claimPendingTask("task", worker);
                }));
            }
            try {
                assertTrue(ready.await(5, TimeUnit.SECONDS));
            } finally {
                start.countDown();
            }
            int winners = 0;
            for (var result : results) {
                if (result.get(5, TimeUnit.SECONDS).isPresent()) winners++;
            }
            assertEquals(1, winners);
            assertEquals(1, repository.findByTaskId("task").orElseThrow().attempt());
        }
    }
}
