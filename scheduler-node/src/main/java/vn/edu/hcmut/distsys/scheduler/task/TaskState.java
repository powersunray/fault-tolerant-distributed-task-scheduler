package vn.edu.hcmut.distsys.scheduler.task;

import java.util.Objects;

/** Scheduler domain states, independent of the Protobuf transport contract. */
public enum TaskState {
    PENDING, ASSIGNED, RUNNING, COMPLETED, FAILED;

    /** Self-transitions are invalid, including repeated terminal-state updates. */
    public boolean canTransitionTo(TaskState next) {
        Objects.requireNonNull(next, "next");
        return switch (this) {
            case PENDING -> next == ASSIGNED || next == FAILED;
            case ASSIGNED -> next == RUNNING || next == PENDING || next == FAILED;
            case RUNNING -> next == COMPLETED || next == PENDING || next == FAILED;
            case COMPLETED, FAILED -> false;
        };
    }

    public void requireTransitionTo(TaskState next) {
        if (!canTransitionTo(next)) {
            throw new IllegalStateException("Invalid task transition: " + this + " -> " + next);
        }
    }
}
