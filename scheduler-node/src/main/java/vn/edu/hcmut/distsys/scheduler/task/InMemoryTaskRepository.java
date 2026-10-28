package vn.edu.hcmut.distsys.scheduler.task;

import java.time.Clock;
import java.util.HashMap;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.UnaryOperator;
import java.util.logging.Logger;

/**
 * Process-local task storage. All public operations synchronize on this instance,
 * making creation across both indexes and read/validate/replace transitions atomic.
 * Returned immutable snapshots can safely escape the monitor. Separate calls are
 * not a transaction; callers must mutate through repository methods, not save a
 * modified snapshot. No RPCs or caller callbacks execute under the monitor.
 *
 * <p>This provides neither leader authorization nor replication/majority commit.
 * A future replication layer must invoke mutations only for committed events.
 */
public final class InMemoryTaskRepository {
    private static final Logger LOGGER = Logger.getLogger(InMemoryTaskRepository.class.getName());
    private final Map<String, TaskRecord> tasks = new HashMap<>();
    private final Map<String, String> taskIdsByClientRequestId = new HashMap<>();
    private final Clock clock;

    public InMemoryTaskRepository() {
        this(Clock.systemUTC());
    }

    public InMemoryTaskRepository(Clock clock) {
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    /**
     * Creates a PENDING task; duplicate task or client request IDs are rejected
     * without modifying either index. Use createOrGetExisting for idempotent submission.
     *
     * @throws IllegalArgumentException if an identifier is already present or invalid
     */
    public synchronized TaskRecord create(String taskId, String clientRequestId, String payload) {
        TaskRecord task = TaskRecord.pending(taskId, clientRequestId, payload, clock.instant());
        if (tasks.containsKey(taskId)) {
            throw new IllegalArgumentException("Duplicate taskId: " + taskId);
        }
        if (taskIdsByClientRequestId.containsKey(clientRequestId)) {
            throw new IllegalArgumentException("Duplicate clientRequestId: " + clientRequestId);
        }
        tasks.put(taskId, task);
        taskIdsByClientRequestId.put(clientRequestId, taskId);
        return task;
    }

    /**
     * Atomically resolves an idempotency key or creates a task with a scheduler-generated
     * UUID. The monitor covers lookup, payload comparison, UUID generation, and both
     * index writes. Matching duplicates return the current snapshot without changing
     * timestamps or state. Keys and payloads are compared exactly, without normalization.
     *
     * @throws IllegalArgumentException for a blank key, null payload, or conflicting payload
     */
    public synchronized TaskRecord createOrGetExisting(String clientRequestId, String payload) {
        if (clientRequestId == null || clientRequestId.isBlank()) {
            throw new IllegalArgumentException("client_request_id must not be blank");
        }
        if (payload == null) {
            throw new IllegalArgumentException("payload must not be null");
        }
        String existingId = taskIdsByClientRequestId.get(clientRequestId);
        if (existingId != null) {
            TaskRecord existing = tasks.get(existingId);
            if (!existing.payload().equals(payload)) {
                throw new IllegalArgumentException("client_request_id already exists with a different payload");
            }
            return existing;
        }
        String taskId;
        do {
            taskId = UUID.randomUUID().toString();
        } while (tasks.containsKey(taskId));
        return create(taskId, clientRequestId, payload);
    }

    public synchronized Optional<TaskRecord> findByTaskId(String taskId) {
        return Optional.ofNullable(tasks.get(Objects.requireNonNull(taskId, "taskId")));
    }

    public synchronized Optional<TaskRecord> findByClientRequestId(String clientRequestId) {
        String taskId = taskIdsByClientRequestId.get(Objects.requireNonNull(clientRequestId, "clientRequestId"));
        return Optional.ofNullable(tasks.get(taskId));
    }

    public synchronized TaskRecord assign(String taskId, String workerId, int attempt) {
        return update(taskId, task -> task.assign(workerId, attempt, clock.instant()));
    }

    /** An immutable, deterministic selection snapshot; eligibility is checked again when claiming. */
    public synchronized List<TaskRecord> listPendingTasks() {
        return tasks.values().stream().filter(task -> task.state() == TaskState.PENDING)
                .sorted(Comparator.comparing(TaskRecord::createdAt).thenComparing(TaskRecord::taskId))
                .toList();
    }

    /** Immutable recovery candidates; each snapshot must be checked again before mutation. */
    public synchronized List<TaskRecord> listUnfinishedTasks() {
        return tasks.values().stream()
                .filter(task -> task.state() == TaskState.ASSIGNED || task.state() == TaskState.RUNNING)
                .sorted(Comparator.comparing(TaskRecord::taskId)).toList();
    }

    /**
     * Atomically checks current eligibility, increments the stored attempt, and assigns
     * ownership. A stale selection snapshot cannot claim a task already taken by another
     * dispatcher. No network operations execute under this monitor.
     */
    public synchronized Optional<TaskRecord> claimPendingTask(String taskId, String workerId) {
        TaskRecord current = tasks.get(Objects.requireNonNull(taskId, "taskId"));
        if (current == null || current.state() != TaskState.PENDING) {
            return Optional.empty();
        }
        TaskRecord assigned = current.assign(workerId, Math.incrementExact(current.attempt()), clock.instant());
        tasks.put(taskId, assigned);
        return Optional.of(assigned);
    }

    /**
     * Applies the attempt budget under the same monitor as eligibility and assignment.
     * An exhausted PENDING task becomes FAILED without consuming another attempt or
     * returning an assignment. The two-argument overload remains an internal no-limit API.
     */
    public synchronized Optional<TaskRecord> claimPendingTask(String taskId, String workerId, TaskRetryPolicy policy) {
        if (failIfAttemptsExhausted(taskId, policy)) {
            return Optional.empty();
        }
        return claimPendingTask(taskId, workerId);
    }

    /** Applies exhaustion even when no healthy worker is available to claim the task. */
    public synchronized boolean failIfAttemptsExhausted(String taskId, TaskRetryPolicy policy) {
        Objects.requireNonNull(policy, "policy");
        TaskRecord current = tasks.get(Objects.requireNonNull(taskId, "taskId"));
        if (current != null && current.state() == TaskState.PENDING && current.attempt() >= policy.maxAttempts()) {
            tasks.put(taskId, current.fail("Execution attempt limit exhausted: consumedAttempts="
                    + current.attempt() + ", maxAttempts=" + policy.maxAttempts(), clock.instant()));
            return true;
        }
        return false;
    }

    /**
     * Compensates only the unchanged ASSIGNED snapshot whose delivery failed. An old
     * RPC failure must not requeue a newer assignment or a task that has progressed.
     * The consumed attempt is retained by the existing domain requeue transition.
     */
    public synchronized boolean requeueAfterDeliveryFailure(TaskRecord assignment) {
        Objects.requireNonNull(assignment, "assignment");
        TaskRecord current = tasks.get(assignment.taskId());
        if (assignment.state() != TaskState.ASSIGNED || !assignment.equals(current)) {
            return false;
        }
        tasks.put(current.taskId(), current.transitionTo(TaskState.PENDING, clock.instant()));
        return true;
    }

    /**
     * Recovery hook for BIEU-04: only the exact observed ASSIGNED/RUNNING snapshot may
     * return to PENDING. A delayed observation cannot overwrite progress, a newer
     * assignment, or a terminal result. Requeue retains the consumed attempt; the next
     * bounded claim applies the retry policy. Worker scanning/detection is the caller's responsibility.
     */
    public synchronized boolean requeueForRetry(TaskRecord observation) {
        Objects.requireNonNull(observation, "observation");
        TaskRecord current = tasks.get(observation.taskId());
        if ((observation.state() != TaskState.ASSIGNED && observation.state() != TaskState.RUNNING)
                || !observation.equals(current)) {
            return false;
        }
        tasks.put(current.taskId(), current.transitionTo(TaskState.PENDING, clock.instant()));
        return true;
    }

    public synchronized TaskRecord transition(String taskId, TaskState next) {
        return update(taskId, task -> task.transitionTo(next, clock.instant()));
    }

    public synchronized TaskRecord complete(String taskId, String result) {
        return update(taskId, task -> task.complete(result, clock.instant()));
    }

    public synchronized boolean reportStarted(String taskId, String workerId, int attempt) {
        TaskRecord task = tasks.get(taskId);
        if (!matchesAttempt(task, workerId, attempt)) {
            return false;
        }
        if (task.state() == TaskState.RUNNING) {
            return true;
        }
        if (task.state() != TaskState.ASSIGNED) {
            return false;
        }
        tasks.put(taskId, task.transitionTo(TaskState.RUNNING, clock.instant()));
        return true;
    }

    public boolean reportResult(String taskId, String workerId, int attempt,
                                boolean success, String result) {
        Objects.requireNonNull(result, "result");
        String rejectionMessage;
        synchronized (this) {
            TaskRecord task = tasks.get(taskId);
            if (matchesAttempt(task, workerId, attempt) && task.state() == TaskState.RUNNING) {
                tasks.put(taskId, success ? task.complete(result, clock.instant()) : task.fail(result, clock.instant()));
                return true;
            }
            // Capture the decision's snapshot before unlocking; logging handlers run afterward.
            rejectionMessage = "STALE_RESULT_IGNORED taskId=" + taskId + " workerId=" + workerId
                    + " reportedAttempt=" + attempt
                    + " currentAttempt=" + (task == null ? "unknown" : task.attempt())
                    + " currentState=" + (task == null ? "UNKNOWN" : task.state());
        }
        LOGGER.info(rejectionMessage);
        return false;
    }

    private boolean matchesAttempt(TaskRecord task, String workerId, int attempt) {
        return task != null && workerId != null && !workerId.isBlank() && attempt > 0
                && workerId.equals(task.assignedWorkerId()) && attempt == task.attempt();
    }

    /** Called only under the repository monitor, with internal transformation functions. */
    private TaskRecord update(String taskId, UnaryOperator<TaskRecord> operation) {
        TaskRecord current = tasks.get(Objects.requireNonNull(taskId, "taskId"));
        if (current == null) {
            throw new NoSuchElementException("Unknown taskId: " + taskId);
        }
        TaskRecord updated = operation.apply(current);
        tasks.put(taskId, updated);
        return updated;
    }
}
