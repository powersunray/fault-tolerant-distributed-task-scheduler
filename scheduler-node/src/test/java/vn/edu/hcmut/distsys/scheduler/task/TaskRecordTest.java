package vn.edu.hcmut.distsys.scheduler.task;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Instant;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;
import static vn.edu.hcmut.distsys.scheduler.task.TaskState.*;

class TaskRecordTest {
    private static final Instant CREATED = Instant.parse("2026-10-16T00:00:00Z");
    private static final Instant UPDATED = CREATED.plusSeconds(1);
    private static final Set<String> VALID_TRANSITIONS = Set.of(
            "PENDING:ASSIGNED", "PENDING:FAILED", "ASSIGNED:RUNNING", "ASSIGNED:PENDING",
            "ASSIGNED:FAILED", "RUNNING:COMPLETED", "RUNNING:PENDING", "RUNNING:FAILED");

    static Stream<org.junit.jupiter.params.provider.Arguments> transitions() {
        return Stream.of(TaskState.values()).flatMap(from -> Stream.of(TaskState.values())
                .map(to -> org.junit.jupiter.params.provider.Arguments.of(from, to)));
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @MethodSource("transitions")
    void enforcesEntireTransitionMatrix(TaskState from, TaskState to) {
        TaskRecord task = inState(from);
        boolean valid = VALID_TRANSITIONS.contains(from + ":" + to);
        assertEquals(valid, from.canTransitionTo(to));
        if (valid) {
            TaskRecord updated = transition(task, to);
            assertEquals(to, updated.state());
            assertEquals(CREATED, updated.createdAt());
            assertEquals(UPDATED, updated.updatedAt());
            assertEquals("task-1", updated.taskId());
            assertEquals("request-1", updated.clientRequestId());
            assertEquals("payload", updated.payload());
        } else {
            assertThrows(IllegalStateException.class, () -> transition(task, to));
        }
    }

    @Test
    void createsPendingSnapshot() {
        TaskRecord task = inState(PENDING);
        assertEquals(0, task.attempt());
        assertNull(task.assignedWorkerId());
        assertNull(task.result());
        assertEquals(CREATED, task.createdAt());
        assertEquals(CREATED, task.updatedAt());
    }

    @Test
    void requeueClearsOwnershipAndRetainsAttempt() {
        for (TaskState state : new TaskState[]{ASSIGNED, RUNNING}) {
            TaskRecord previous = inState(state);
            TaskRecord pending = previous.transitionTo(PENDING, UPDATED);
            assertNull(pending.assignedWorkerId());
            assertNull(pending.result());
            assertEquals(previous.attempt(), pending.attempt());
            assertEquals("worker-1", previous.assignedWorkerId());
            TaskRecord reassigned = pending.assign("worker-2", 2, UPDATED);
            assertEquals("worker-2", reassigned.assignedWorkerId());
            assertEquals(2, reassigned.attempt());
        }
    }

    @Test
    void completionRetainsWorkerAndStoresEvenEmptyOutput() {
        TaskRecord completed = inState(RUNNING).complete("", UPDATED);
        assertEquals("", completed.result());
        assertEquals("worker-1", completed.assignedWorkerId());
        assertEquals(1, completed.attempt());
    }

    @Test
    void requiresTransitionMetadata() {
        assertThrows(IllegalArgumentException.class, () -> inState(PENDING).transitionTo(ASSIGNED, UPDATED));
        assertThrows(IllegalArgumentException.class, () -> inState(RUNNING).transitionTo(COMPLETED, UPDATED));
        assertThrows(IllegalArgumentException.class, () -> inState(PENDING).assign(" ", 1, UPDATED));
        assertThrows(IllegalArgumentException.class, () -> inState(PENDING).assign("worker", 0, UPDATED));
        assertThrows(IllegalArgumentException.class, () -> inState(PENDING).assign("worker", -1, UPDATED));
        assertThrows(NullPointerException.class, () -> inState(RUNNING).complete(null, UPDATED));
        assertThrows(NullPointerException.class, () -> inState(PENDING).transitionTo(null, UPDATED));
    }

    @Test
    void rejectsInvalidSnapshots() {
        assertThrows(IllegalArgumentException.class, () -> TaskRecord.pending(" ", "request", "", CREATED));
        assertThrows(IllegalArgumentException.class, () -> TaskRecord.pending("task", " ", "", CREATED));
        assertThrows(NullPointerException.class, () -> TaskRecord.pending("task", "request", null, CREATED));
        assertThrows(NullPointerException.class, () -> TaskRecord.pending("task", "request", "", null));
        assertThrows(IllegalArgumentException.class, () -> new TaskRecord("t", "r", "", PENDING,
                null, -1, null, CREATED, CREATED));
        assertThrows(IllegalArgumentException.class, () -> new TaskRecord("t", "r", "", PENDING,
                "worker", 1, null, CREATED, CREATED));
        assertThrows(IllegalArgumentException.class, () -> new TaskRecord("t", "r", "", ASSIGNED,
                "worker", 0, null, CREATED, CREATED));
        assertThrows(NullPointerException.class, () -> new TaskRecord("t", "r", "", RUNNING,
                null, 1, null, CREATED, CREATED));
        assertThrows(NullPointerException.class, () -> new TaskRecord("t", "r", "", COMPLETED,
                "worker", 1, null, CREATED, CREATED));
        assertThrows(IllegalArgumentException.class, () -> new TaskRecord("t", "r", "", PENDING,
                null, 0, "output", CREATED, CREATED));
    }

    private static TaskRecord inState(TaskState state) {
        TaskRecord pending = TaskRecord.pending("task-1", "request-1", "payload", CREATED);
        return switch (state) {
            case PENDING -> pending;
            case ASSIGNED -> pending.assign("worker-1", 1, CREATED);
            case RUNNING -> inState(ASSIGNED).transitionTo(RUNNING, CREATED);
            case COMPLETED -> inState(RUNNING).complete("result", CREATED);
            case FAILED -> pending.transitionTo(FAILED, CREATED);
        };
    }

    private static TaskRecord transition(TaskRecord task, TaskState to) {
        return switch (to) {
            case ASSIGNED -> task.assign("worker-1", 1, UPDATED);
            case COMPLETED -> task.complete("result", UPDATED);
            default -> task.transitionTo(to, UPDATED);
        };
    }
}
