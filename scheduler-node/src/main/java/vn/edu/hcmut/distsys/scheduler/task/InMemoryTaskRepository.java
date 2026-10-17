package vn.edu.hcmut.distsys.scheduler.task;

import java.time.Clock;
import java.util.HashMap;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.UnaryOperator;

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

    public synchronized boolean reportResult(String taskId, String workerId, int attempt,
                                             boolean success, String result) {
        Objects.requireNonNull(result, "result");
        TaskRecord task = tasks.get(taskId);
        if (!matchesAttempt(task, workerId, attempt) || task.state() != TaskState.RUNNING) {
            return false;
        }
        tasks.put(taskId, success ? task.complete(result, clock.instant()) : task.fail(result, clock.instant()));
        return true;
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
