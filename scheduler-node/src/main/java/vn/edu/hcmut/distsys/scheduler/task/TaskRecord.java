package vn.edu.hcmut.distsys.scheduler.task;

import java.time.Instant;
import java.util.Objects;

/**
 * Immutable task snapshot. A null worker means no current owner; a null result means
 * no output. Requeue clears ownership but retains the last attempt number.
 * Timestamps are descriptive wall-clock metadata, not ordering or concurrency tokens.
 */
public record TaskRecord(
        String taskId,
        String clientRequestId,
        String payload,
        TaskState state,
        String assignedWorkerId,
        int attempt,
        String result,
        Instant createdAt,
        Instant updatedAt) {

    public TaskRecord {
        requireId(taskId, "taskId");
        requireId(clientRequestId, "clientRequestId");
        Objects.requireNonNull(payload, "payload");
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(createdAt, "createdAt");
        Objects.requireNonNull(updatedAt, "updatedAt");
        if (attempt < 0) {
            throw new IllegalArgumentException("attempt must be non-negative");
        }
        if (assignedWorkerId != null) {
            requireId(assignedWorkerId, "assignedWorkerId");
            if (attempt == 0) {
                throw new IllegalArgumentException("An assigned worker requires a positive attempt");
            }
        }
        if (state == TaskState.PENDING && assignedWorkerId != null) {
            throw new IllegalArgumentException("PENDING tasks cannot have a worker");
        }
        if (state == TaskState.ASSIGNED || state == TaskState.RUNNING || state == TaskState.COMPLETED) {
            Objects.requireNonNull(assignedWorkerId, "assignedWorkerId");
        }
        if (state == TaskState.COMPLETED) {
            Objects.requireNonNull(result, "result");
        } else if (state != TaskState.FAILED && result != null) {
            throw new IllegalArgumentException("Only terminal tasks have a result");
        }
    }

    public static TaskRecord pending(String taskId, String clientRequestId, String payload, Instant at) {
        return new TaskRecord(taskId, clientRequestId, payload, TaskState.PENDING,
                null, 0, null, at, at);
    }

    /** The caller supplies the execution attempt; retry policy belongs to NAM-04. */
    public TaskRecord assign(String workerId, int executionAttempt, Instant at) {
        state.requireTransitionTo(TaskState.ASSIGNED);
        requireId(workerId, "workerId");
        if (executionAttempt <= 0) {
            throw new IllegalArgumentException("executionAttempt must be positive");
        }
        return snapshot(TaskState.ASSIGNED, workerId, executionAttempt, null, at);
    }

    /** Assignment and completion use dedicated methods to require their metadata. */
    public TaskRecord transitionTo(TaskState next, Instant at) {
        state.requireTransitionTo(next);
        if (next == TaskState.ASSIGNED || next == TaskState.COMPLETED) {
            throw new IllegalArgumentException("Use assign or complete to supply transition metadata");
        }
        return snapshot(next, next == TaskState.PENDING ? null : assignedWorkerId, attempt, null, at);
    }

    public TaskRecord complete(String output, Instant at) {
        state.requireTransitionTo(TaskState.COMPLETED);
        return snapshot(TaskState.COMPLETED, assignedWorkerId, attempt,
                Objects.requireNonNull(output, "output"), at);
    }

    public TaskRecord fail(String error, Instant at) {
        state.requireTransitionTo(TaskState.FAILED);
        return snapshot(TaskState.FAILED, assignedWorkerId, attempt,
                Objects.requireNonNull(error, "error"), at);
    }

    private TaskRecord snapshot(TaskState next, String workerId, int executionAttempt,
                                String output, Instant at) {
        return new TaskRecord(taskId, clientRequestId, payload, next, workerId,
                executionAttempt, output, createdAt, at);
    }

    private static void requireId(String value, String name) {
        if (Objects.requireNonNull(value, name).isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }
}
