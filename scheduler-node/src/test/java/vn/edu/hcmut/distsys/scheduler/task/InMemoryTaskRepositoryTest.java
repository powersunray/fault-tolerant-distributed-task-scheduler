package vn.edu.hcmut.distsys.scheduler.task;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;
import static vn.edu.hcmut.distsys.scheduler.task.TaskState.*;

@Timeout(10)
class InMemoryTaskRepositoryTest {
    private final InMemoryTaskRepository repository = new InMemoryTaskRepository(
            Clock.fixed(Instant.parse("2026-10-16T00:00:00Z"), ZoneOffset.UTC));

    @Test
    void createsAndQueriesBothIdentifiers() {
        TaskRecord task = repository.create("task", "request", "payload");
        assertEquals(PENDING, task.state());
        assertEquals(task, repository.findByTaskId("task").orElseThrow());
        assertEquals(task, repository.findByClientRequestId("request").orElseThrow());
        assertTrue(repository.findByTaskId("missing").isEmpty());
        assertTrue(repository.findByClientRequestId("missing").isEmpty());
    }

    @Test
    void rejectsDuplicateTaskIdWithoutChangingEitherIndex() {
        TaskRecord original = repository.create("task", "request", "original");
        assertThrows(IllegalArgumentException.class, () -> repository.create("task", "other", "replacement"));
        assertEquals(original, repository.findByTaskId("task").orElseThrow());
        assertEquals(original, repository.findByClientRequestId("request").orElseThrow());
        assertTrue(repository.findByClientRequestId("other").isEmpty());
    }

    @Test
    void rejectsDuplicateClientRequestIdWithoutOrphaningTask() {
        TaskRecord original = repository.create("task", "request", "original");
        assertThrows(IllegalArgumentException.class, () -> repository.create("other", "request", "replacement"));
        assertEquals(original, repository.findByClientRequestId("request").orElseThrow());
        assertTrue(repository.findByTaskId("other").isEmpty());
    }

    @Test
    void updatesBothLookupPathsAndPreservesEarlierSnapshots() {
        TaskRecord original = repository.create("task", "request", "payload");
        repository.assign("task", "worker", 1);
        repository.transition("task", RUNNING);
        TaskRecord completed = repository.complete("task", "output");
        assertEquals(COMPLETED, completed.state());
        assertEquals("output", completed.result());
        assertEquals(completed, repository.findByTaskId("task").orElseThrow());
        assertEquals(completed, repository.findByClientRequestId("request").orElseThrow());
        assertEquals(PENDING, original.state());
        assertNull(original.assignedWorkerId());
    }

    @Test
    void rejectsInvalidMutationsWithoutChangingStoredTask() {
        TaskRecord original = repository.create("task", "request", "payload");
        assertThrows(IllegalStateException.class, () -> repository.transition("task", RUNNING));
        assertThrows(IllegalStateException.class, () -> repository.complete("task", "output"));
        assertThrows(IllegalArgumentException.class, () -> repository.assign("task", "worker", 0));
        assertEquals(original, repository.findByTaskId("task").orElseThrow());
    }

    @Test
    void rejectsMutationsOfMissingTasks() {
        assertThrows(NoSuchElementException.class, () -> repository.assign("missing", "worker", 1));
        assertThrows(NoSuchElementException.class, () -> repository.transition("missing", FAILED));
        assertThrows(NoSuchElementException.class, () -> repository.complete("missing", "output"));
    }

    @Test
    void terminalTasksCannotBeChanged() {
        repository.create("completed", "request-1", "");
        repository.assign("completed", "worker", 1);
        repository.transition("completed", RUNNING);
        TaskRecord completed = repository.complete("completed", "output");
        repository.create("failed", "request-2", "");
        TaskRecord failed = repository.transition("failed", FAILED);
        for (TaskRecord terminal : List.of(completed, failed)) {
            for (TaskState state : TaskState.values()) {
                assertThrows(IllegalStateException.class, () -> repository.transition(terminal.taskId(), state));
            }
            assertThrows(IllegalStateException.class, () -> repository.assign(terminal.taskId(), "other", 2));
            assertThrows(IllegalStateException.class, () -> repository.complete(terminal.taskId(), "replacement"));
            assertEquals(terminal, repository.findByTaskId(terminal.taskId()).orElseThrow());
        }
    }

    @Test
    void concurrentCreationAndTransitionsKeepIndexesConsistent() throws Exception {
        List<Boolean> results = concurrently(index -> {
            String id = "task-" + index;
            String request = "request-" + index;
            repository.create(id, request, "payload");
            repository.assign(id, "worker-" + index, 1);
            repository.transition(id, RUNNING);
            repository.complete(id, "output-" + index);
            TaskRecord task = repository.findByTaskId(id).orElseThrow();
            assertEquals(COMPLETED, task.state());
            assertEquals(task, repository.findByClientRequestId(request).orElseThrow());
            return true;
        });
        assertEquals(8, results.size());
    }

    @Test
    void competingAssignmentsHaveExactlyOneWinner() throws Exception {
        repository.create("task", "request", "payload");
        List<Boolean> results = concurrently(index -> {
            try {
                repository.assign("task", "worker-" + index, 1);
                return true;
            } catch (IllegalStateException expected) {
                return false;
            }
        });
        assertEquals(1, results.stream().filter(Boolean::booleanValue).count());
        assertEquals(ASSIGNED, repository.findByTaskId("task").orElseThrow().state());
    }

    @Test
    void competingTaskIdsHaveExactlyOneWinner() throws Exception {
        List<Boolean> results = concurrently(index -> {
            try {
                repository.create("task", "request-" + index, "payload");
                return true;
            } catch (IllegalArgumentException expected) {
                return false;
            }
        });
        assertEquals(1, results.stream().filter(Boolean::booleanValue).count());
        TaskRecord winner = repository.findByTaskId("task").orElseThrow();
        for (int index = 0; index < 8; index++) {
            var found = repository.findByClientRequestId("request-" + index);
            assertEquals(winner.clientRequestId().equals("request-" + index), found.isPresent());
        }
    }

    @Test
    void competingClientRequestIdsHaveExactlyOneWinner() throws Exception {
        List<Boolean> results = concurrently(index -> {
            try {
                repository.create("task-" + index, "request", "payload");
                return true;
            } catch (IllegalArgumentException expected) {
                return false;
            }
        });
        assertEquals(1, results.stream().filter(Boolean::booleanValue).count());
        TaskRecord winner = repository.findByClientRequestId("request").orElseThrow();
        for (int index = 0; index < 8; index++) {
            var found = repository.findByTaskId("task-" + index);
            assertEquals(winner.taskId().equals("task-" + index), found.isPresent());
        }
    }

    private static List<Boolean> concurrently(ConcurrentOperation operation) throws Exception {
        CountDownLatch ready = new CountDownLatch(8);
        CountDownLatch start = new CountDownLatch(1);
        try (var executor = Executors.newFixedThreadPool(8)) {
            List<Future<Boolean>> futures = new ArrayList<>();
            for (int index = 0; index < 8; index++) {
                int taskIndex = index;
                Callable<Boolean> action = () -> {
                    ready.countDown();
                    assertTrue(start.await(5, TimeUnit.SECONDS));
                    return operation.run(taskIndex);
                };
                futures.add(executor.submit(action));
            }
            try {
                assertTrue(ready.await(5, TimeUnit.SECONDS));
            } finally {
                start.countDown();
            }
            List<Boolean> results = new ArrayList<>();
            for (Future<Boolean> future : futures) {
                results.add(future.get(5, TimeUnit.SECONDS));
            }
            return results;
        }
    }

    @Test
    void idempotentCreationReturnsCurrentSnapshotWithoutMutatingIt() {
        TaskRecord created = repository.createOrGetExisting("request", "payload");
        assertEquals(created, repository.findByTaskId(created.taskId()).orElseThrow());
        assertSame(created, repository.createOrGetExisting("request", "payload"));
        TaskRecord failed = repository.transition(created.taskId(), FAILED);
        assertSame(failed, repository.createOrGetExisting("request", "payload"));
        assertEquals(created.createdAt(), failed.createdAt());
    }

    @Test
    void idempotentCreationRecognizesTasksFromStrictCreate() {
        TaskRecord existing = repository.create("task", "request", "payload");
        assertSame(existing, repository.createOrGetExisting("request", "payload"));
        assertThrows(IllegalArgumentException.class, () -> repository.create("other", "request", "payload"));
    }

    @Test
    void idempotentCreationRejectsConflictingPayloadWithoutChanges() {
        TaskRecord original = repository.createOrGetExisting("request", "payload");
        assertThrows(IllegalArgumentException.class, () -> repository.createOrGetExisting("request", "payload "));
        assertSame(original, repository.findByClientRequestId("request").orElseThrow());
        assertSame(original, repository.findByTaskId(original.taskId()).orElseThrow());
    }

    @Test
    void idempotentCreationValidatesInputsAndPreservesOpaquePayload() {
        assertThrows(IllegalArgumentException.class, () -> repository.createOrGetExisting(null, "payload"));
        assertThrows(IllegalArgumentException.class, () -> repository.createOrGetExisting(" \t", "payload"));
        assertThrows(IllegalArgumentException.class, () -> repository.createOrGetExisting("request", null));
        assertTrue(repository.findByClientRequestId("request").isEmpty());
        assertEquals("", repository.createOrGetExisting("request", "").payload());
        assertNotEquals(repository.createOrGetExisting("request", "").taskId(),
                repository.createOrGetExisting(" request ", "").taskId());
    }

    @Test
    void concurrentIdempotentCreationReturnsOneStoredSnapshot() throws Exception {
        concurrently(index -> {
            TaskRecord task = repository.createOrGetExisting("request", "payload");
            assertSame(task, repository.findByClientRequestId("request").orElseThrow());
            assertSame(task, repository.findByTaskId(task.taskId()).orElseThrow());
            return true;
        });
    }

    @FunctionalInterface
    private interface ConcurrentOperation {
        boolean run(int index) throws Exception;
    }
}
