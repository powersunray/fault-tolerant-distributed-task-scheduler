package vn.edu.hcmut.distsys.scheduler.replication;

import vn.edu.hcmut.distsys.proto.TaskAssignedEvent;
import vn.edu.hcmut.distsys.proto.TaskAttemptsExhaustedEvent;
import vn.edu.hcmut.distsys.proto.TaskEvent;
import vn.edu.hcmut.distsys.proto.TaskFinishedEvent;
import vn.edu.hcmut.distsys.proto.TaskRequeuedEvent;
import vn.edu.hcmut.distsys.proto.TaskRunningEvent;
import vn.edu.hcmut.distsys.proto.TaskStatus;
import vn.edu.hcmut.distsys.proto.TaskSubmittedEvent;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;
import vn.edu.hcmut.distsys.scheduler.task.TaskRecord;
import vn.edu.hcmut.distsys.scheduler.task.TaskRetryPolicy;
import vn.edu.hcmut.distsys.scheduler.task.TaskState;

import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;

/**
 * Turns scheduler decisions into events. Reads of the repository here are only the leader's
 * current view: the decision is settled into the event (IDs, timestamps, attempt numbers)
 * and re-checked by the event's condition when it is applied, after every earlier entry.
 * Futures complete after commit and apply, so a caller can reply or dispatch on the result.
 */
public final class TaskCommands {
    private final InMemoryTaskRepository tasks;
    private final TaskEventProposer proposer;

    public TaskCommands(InMemoryTaskRepository tasks, TaskEventProposer proposer) {
        this.tasks = Objects.requireNonNull(tasks, "tasks");
        this.proposer = Objects.requireNonNull(proposer, "proposer");
    }

    public boolean isReady() {
        return proposer.isReady();
    }

    /**
     * Idempotent on {@code clientRequestId}: a retry after a timeout or failover returns the
     * committed task instead of creating a second one.
     *
     * @throws IllegalArgumentException for a blank key, a null payload, or (also as the future's
     *         failure, if the conflict shows only at apply time) a key known with another payload
     */
    public CompletableFuture<TaskRecord> submit(String clientRequestId, String payload) {
        if (clientRequestId == null || clientRequestId.isBlank()) {
            throw new IllegalArgumentException("client_request_id must not be blank");
        }
        if (payload == null) {
            throw new IllegalArgumentException("payload must not be null");
        }
        var existing = tasks.findByClientRequestId(clientRequestId);
        if (existing.isPresent()) {
            return CompletableFuture.completedFuture(requireSamePayload(existing.get(), payload));
        }
        var event = TaskSubmittedEvent.newBuilder()
                .setTaskId(UUID.randomUUID().toString())
                .setClientRequestId(clientRequestId)
                .setPayload(payload)
                .setAtMs(nowMs())
                .build();
        return proposer.propose(TaskEvent.newBuilder().setSubmitted(event).build())
                .thenApply(outcome -> requireSamePayload(outcome.task(), payload));
    }

    /**
     * Consumes the next attempt for {@code workerId}, or fails the task if its budget is spent.
     * Completes empty if the task is no longer claimable. If commit is not confirmed in time the
     * assignment may still commit with no delivery following, so a conditional requeue is logged
     * behind it; if the assignment never commits, that requeue simply has no effect.
     */
    public CompletableFuture<Optional<TaskRecord>> claim(String taskId, String workerId, TaskRetryPolicy policy) {
        Optional<TaskRecord> current = tasks.findByTaskId(taskId);
        if (current.isEmpty() || current.get().state() != TaskState.PENDING) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        if (current.get().attempt() >= policy.maxAttempts()) {
            return failExhausted(current.get(), policy).thenApply(failed -> Optional.empty());
        }
        int attempt = Math.incrementExact(current.get().attempt());
        var event = TaskAssignedEvent.newBuilder()
                .setTaskId(taskId)
                .setWorkerId(workerId)
                .setAttempt(attempt)
                .setAtMs(nowMs())
                .build();
        return proposer.propose(TaskEvent.newBuilder().setAssigned(event).build())
                .whenComplete((outcome, error) -> {
                    if (unwrap(error) instanceof TimeoutException) {
                        proposer.propose(requeued(taskId, TaskState.ASSIGNED, workerId, attempt));
                    }
                })
                .thenApply(outcome -> outcome.effective() ? Optional.of(outcome.task()) : Optional.empty());
    }

    public CompletableFuture<Boolean> failIfAttemptsExhausted(String taskId, TaskRetryPolicy policy) {
        Optional<TaskRecord> current = tasks.findByTaskId(taskId);
        if (current.isEmpty() || current.get().state() != TaskState.PENDING
                || current.get().attempt() < policy.maxAttempts()) {
            return CompletableFuture.completedFuture(false);
        }
        return failExhausted(current.get(), policy);
    }

    /** Only the observed ASSIGNED/RUNNING status, worker and attempt returns to PENDING. */
    public CompletableFuture<Boolean> requeue(TaskRecord observation) {
        if (observation.state() != TaskState.ASSIGNED && observation.state() != TaskState.RUNNING) {
            return CompletableFuture.completedFuture(false);
        }
        return proposer.propose(requeued(observation.taskId(), observation.state(),
                        observation.assignedWorkerId(), observation.attempt()))
                .thenApply(TaskEventOutcome::effective);
    }

    public CompletableFuture<Boolean> reportStarted(String taskId, String workerId, int attempt) {
        var event = TaskRunningEvent.newBuilder()
                .setTaskId(taskId)
                .setWorkerId(workerId)
                .setAttempt(attempt)
                .setAtMs(nowMs())
                .build();
        return proposer.propose(TaskEvent.newBuilder().setRunning(event).build())
                .thenApply(TaskEventOutcome::effective);
    }

    public CompletableFuture<Boolean> reportResult(String taskId, String workerId, int attempt,
                                                   boolean success, String result) {
        var event = TaskFinishedEvent.newBuilder()
                .setTaskId(taskId)
                .setWorkerId(workerId)
                .setAttempt(attempt)
                .setSuccess(success)
                .setResult(Objects.requireNonNull(result, "result"))
                .setAtMs(nowMs())
                .build();
        return proposer.propose(TaskEvent.newBuilder().setFinished(event).build())
                .thenApply(TaskEventOutcome::effective);
    }

    /** Failed futures of a chain arrive wrapped; callers map the underlying cause to a reply. */
    public static Throwable unwrap(Throwable error) {
        return error instanceof CompletionException && error.getCause() != null ? error.getCause() : error;
    }

    private CompletableFuture<Boolean> failExhausted(TaskRecord current, TaskRetryPolicy policy) {
        var event = TaskAttemptsExhaustedEvent.newBuilder()
                .setTaskId(current.taskId())
                .setAttempt(current.attempt())
                .setReason("Execution attempt limit exhausted: consumedAttempts="
                        + current.attempt() + ", maxAttempts=" + policy.maxAttempts())
                .setAtMs(nowMs())
                .build();
        return proposer.propose(TaskEvent.newBuilder().setAttemptsExhausted(event).build())
                .thenApply(TaskEventOutcome::effective);
    }

    private TaskEvent requeued(String taskId, TaskState expected, String workerId, int attempt) {
        var event = TaskRequeuedEvent.newBuilder()
                .setTaskId(taskId)
                .setExpectedStatus(TaskStatus.valueOf(expected.name()))
                .setWorkerId(workerId)
                .setAttempt(attempt)
                .setAtMs(nowMs())
                .build();
        return TaskEvent.newBuilder().setRequeued(event).build();
    }

    private long nowMs() {
        return tasks.clock().millis();
    }

    private static TaskRecord requireSamePayload(TaskRecord task, String payload) {
        if (!task.payload().equals(payload)) {
            throw new IllegalArgumentException("client_request_id already exists with a different payload");
        }
        return task;
    }
}
