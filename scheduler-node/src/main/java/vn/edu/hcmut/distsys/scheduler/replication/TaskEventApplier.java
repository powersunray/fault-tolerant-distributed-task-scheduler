package vn.edu.hcmut.distsys.scheduler.replication;

import vn.edu.hcmut.distsys.proto.TaskEvent;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;
import vn.edu.hcmut.distsys.scheduler.task.TaskRecord;
import vn.edu.hcmut.distsys.scheduler.task.TaskState;

import java.time.Instant;

/** Applies one committed event to the task state machine, using only the event and current state. */
final class TaskEventApplier {
    private TaskEventApplier() {
    }

    static TaskEventOutcome apply(InMemoryTaskRepository tasks, TaskEvent event) {
        return switch (event.getEventCase()) {
            case NO_OP -> new TaskEventOutcome(false, null);
            case SUBMITTED -> {
                var e = event.getSubmitted();
                boolean isNew = tasks.findByClientRequestId(e.getClientRequestId()).isEmpty();
                yield new TaskEventOutcome(isNew, tasks.applySubmitted(
                        e.getTaskId(), e.getClientRequestId(), e.getPayload(), at(e.getAtMs())));
            }
            case ASSIGNED -> {
                var e = event.getAssigned();
                var assigned = tasks.applyAssigned(e.getTaskId(), e.getWorkerId(), e.getAttempt(), at(e.getAtMs()));
                yield new TaskEventOutcome(assigned.isPresent(), current(tasks, e.getTaskId()));
            }
            case RUNNING -> {
                var e = event.getRunning();
                boolean accepted = tasks.reportStarted(e.getTaskId(), e.getWorkerId(), e.getAttempt(), at(e.getAtMs()));
                yield new TaskEventOutcome(accepted, current(tasks, e.getTaskId()));
            }
            case FINISHED -> {
                var e = event.getFinished();
                boolean accepted = tasks.reportResult(e.getTaskId(), e.getWorkerId(), e.getAttempt(),
                        e.getSuccess(), e.getResult(), at(e.getAtMs()));
                yield new TaskEventOutcome(accepted, current(tasks, e.getTaskId()));
            }
            case REQUEUED -> {
                var e = event.getRequeued();
                boolean requeued = tasks.applyRequeued(e.getTaskId(), TaskState.valueOf(e.getExpectedStatus().name()),
                        e.getWorkerId(), e.getAttempt(), at(e.getAtMs()));
                yield new TaskEventOutcome(requeued, current(tasks, e.getTaskId()));
            }
            case ATTEMPTS_EXHAUSTED -> {
                var e = event.getAttemptsExhausted();
                boolean failed = tasks.applyAttemptsExhausted(e.getTaskId(), e.getAttempt(), e.getReason(), at(e.getAtMs()));
                yield new TaskEventOutcome(failed, current(tasks, e.getTaskId()));
            }
            case EVENT_NOT_SET -> throw new IllegalArgumentException("Log entry without an event");
        };
    }

    private static TaskRecord current(InMemoryTaskRepository tasks, String taskId) {
        return tasks.findByTaskId(taskId).orElse(null);
    }

    private static Instant at(long epochMs) {
        return Instant.ofEpochMilli(epochMs);
    }
}
