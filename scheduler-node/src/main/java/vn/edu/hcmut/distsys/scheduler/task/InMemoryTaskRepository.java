package vn.edu.hcmut.distsys.scheduler.task;

import java.time.Clock;
import java.util.HashMap;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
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
     * without modifying either index. RPC-level return-existing behavior is NAM-02.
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
