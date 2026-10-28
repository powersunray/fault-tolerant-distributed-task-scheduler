package vn.edu.hcmut.distsys.scheduler;

import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;
import vn.edu.hcmut.distsys.scheduler.task.TaskRecord;
import vn.edu.hcmut.distsys.scheduler.task.TaskRetryPolicy;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerRecord;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerRegistry;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerStatus;

import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Single-threaded polling dispatcher over this scheduler's process-local repository.
 * The repository is authoritative; a cycle snapshot is not a separate work queue.
 * Failed delivery is ambiguous and requeue permits at-least-once execution.
 * Runtime authority is checked for local mutations and again before network delivery;
 * term-fenced assignments and committed-event application remain HUY-04 work.
 */
public final class TaskDispatcher implements AutoCloseable {
    private static final Logger LOGGER = Logger.getLogger(TaskDispatcher.class.getName());
    private final InMemoryTaskRepository repository;
    private final WorkerRegistry workers;
    private final AssignmentSender sender;
    private final TaskRetryPolicy retryPolicy;
    private final LeaderAuthority authority;
    private final long intervalMs;
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(
            runnable -> new Thread(runnable, "scheduler-dispatcher"));
    private final ReentrantLock cycleLock = new ReentrantLock();
    private final AtomicBoolean closed = new AtomicBoolean();
    private boolean started;
    private int nextWorkerIndex;

    /** Compatibility/lower-level test helper; behaves as always-leader. */
    public TaskDispatcher(InMemoryTaskRepository repository, WorkerRegistry workers,
                          long intervalMs, long assignmentTimeoutMs) {
        this(repository, workers, intervalMs, assignmentTimeoutMs,
                new TaskRetryPolicy(TaskRetryPolicy.DEFAULT_MAX_ATTEMPTS));
    }

    /** Compatibility/lower-level test helper; behaves as always-leader. */
    public TaskDispatcher(InMemoryTaskRepository repository, WorkerRegistry workers,
                          long intervalMs, long assignmentTimeoutMs, TaskRetryPolicy retryPolicy) {
        this(repository, workers, intervalMs, new GrpcTaskAssignmentClient(assignmentTimeoutMs), retryPolicy);
    }

    /** Production entry point; use {@link LeaderAuthority#forNode} for atomic role/mutation checks. */
    public TaskDispatcher(InMemoryTaskRepository repository, WorkerRegistry workers,
                          long intervalMs, long assignmentTimeoutMs, TaskRetryPolicy retryPolicy,
                          LeaderAuthority authority) {
        this(repository, workers, intervalMs, new GrpcTaskAssignmentClient(assignmentTimeoutMs), retryPolicy, authority);
    }

    /** Compatibility/lower-level test helper; behaves as always-leader. */
    TaskDispatcher(InMemoryTaskRepository repository, WorkerRegistry workers,
                   long intervalMs, AssignmentSender sender) {
        this(repository, workers, intervalMs, sender, new TaskRetryPolicy(TaskRetryPolicy.DEFAULT_MAX_ATTEMPTS));
    }

    /** Compatibility/lower-level test helper; behaves as always-leader. */
    TaskDispatcher(InMemoryTaskRepository repository, WorkerRegistry workers,
                   long intervalMs, AssignmentSender sender, TaskRetryPolicy retryPolicy) {
        this(repository, workers, intervalMs, sender, retryPolicy, () -> true);
    }

    TaskDispatcher(InMemoryTaskRepository repository, WorkerRegistry workers,
                   long intervalMs, AssignmentSender sender, TaskRetryPolicy retryPolicy, LeaderAuthority authority) {
        if (intervalMs <= 0) {
            throw new IllegalArgumentException("Dispatch interval must be positive");
        }
        this.repository = Objects.requireNonNull(repository, "repository");
        this.workers = Objects.requireNonNull(workers, "workers");
        this.sender = Objects.requireNonNull(sender, "sender");
        this.retryPolicy = Objects.requireNonNull(retryPolicy, "retryPolicy");
        this.authority = Objects.requireNonNull(authority, "authority");
        this.intervalMs = intervalMs;
    }

    public synchronized void start() {
        if (closed.get()) {
            throw new IllegalStateException("Dispatcher is closed");
        }
        if (!started) {
            executor.scheduleWithFixedDelay(this::dispatchSafely, 0, intervalMs, TimeUnit.MILLISECONDS);
            started = true;
        }
    }

    private void dispatchSafely() {
        try {
            dispatchOnce();
        } catch (RuntimeException exception) {
            // Scheduled executors otherwise suppress every subsequent cycle after an exception.
            LOGGER.log(Level.SEVERE, "Dispatch cycle failed", exception);
        }
    }

    /** Each task in this bounded snapshot gets at most one delivery attempt per cycle. */
    void dispatchOnce() {
        if (closed.get() || !authority.isLeader() || !cycleLock.tryLock()) {
            return;
        }
        try {
            recoverUnavailableWorkers();
            for (TaskRecord pending : repository.listPendingTasks()) {
                if (closed.get() || Thread.currentThread().isInterrupted() || !authority.isLeader()) {
                    break;
                }
                var exhausted = authority.whileLeader(() -> repository.failIfAttemptsExhausted(pending.taskId(), retryPolicy));
                if (exhausted.isEmpty()) {
                    break;
                }
                if (exhausted.get()) {
                    continue;
                }
                var healthy = workers.listHealthyWorkers();
                if (healthy.isEmpty()) {
                    continue;
                }
                int index = nextWorkerIndex % healthy.size();
                WorkerRecord worker = healthy.get(index);
                var claim = authority.whileLeader(() -> repository.claimPendingTask(pending.taskId(), worker.workerId(), retryPolicy));
                if (claim.isEmpty()) {
                    break;
                }
                if (claim.get().isEmpty()) {
                    continue;
                }
                nextWorkerIndex = (index + 1) % healthy.size();
                TaskRecord assignment = claim.get().get();
                if (!authority.isLeader()) {
                    repository.requeueAfterDeliveryFailure(assignment);
                    break;
                }
                boolean accepted = false;
                try {
                    accepted = sender.assign(worker, assignment);
                } catch (RuntimeException exception) {
                    LOGGER.log(Level.WARNING, "Assignment delivery failed: taskId=" + assignment.taskId()
                            + ", attempt=" + assignment.attempt() + ", workerId=" + worker.workerId(), exception);
                } finally {
                    if (!accepted) {
                        repository.requeueAfterDeliveryFailure(assignment);
                    }
                }
            }
        } finally {
            cycleLock.unlock();
        }
    }

    @Override
    public void close() {
        synchronized (this) {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            executor.shutdownNow();
        }
        try {
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Dispatcher did not terminate");
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }

    /** Lock order: coordination -> registry -> repository. No network calls under these locks. */
    private void recoverUnavailableWorkers() {
        for (TaskRecord observation : repository.listUnfinishedTasks()) {
            if (closed.get() || Thread.currentThread().isInterrupted()) return;
            var recovered = authority.whileLeader(() -> {
                // Serialize health recheck and requeue against heartbeat/re-registration.
                synchronized (workers) {
                    var worker = workers.findById(observation.assignedWorkerId());
                    return worker.isPresent() && worker.get().status() == WorkerStatus.UNAVAILABLE
                            && repository.requeueForRetry(observation);
                }
            });
            if (recovered.isEmpty()) return;
            if (recovered.get()) {
                LOGGER.info("TASK_REQUEUED reason=WORKER_UNAVAILABLE taskId=" + observation.taskId()
                        + " workerId=" + observation.assignedWorkerId() + " attempt=" + observation.attempt());
            }
        }
    }

    @FunctionalInterface
    interface AssignmentSender {
        boolean assign(WorkerRecord worker, TaskRecord task);
    }
}
