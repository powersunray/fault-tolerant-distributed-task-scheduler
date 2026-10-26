package vn.edu.hcmut.distsys.scheduler;

import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;
import vn.edu.hcmut.distsys.scheduler.task.TaskRecord;
import vn.edu.hcmut.distsys.scheduler.task.TaskRetryPolicy;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerRecord;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerRegistry;

import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Single-threaded polling dispatcher for the current single-scheduler baseline.
 * The repository is authoritative; a cycle snapshot is not a separate work queue.
 * Failed delivery is ambiguous and requeue permits at-least-once execution.
 * Leader authorization and committed-event application remain coordination work.
 */
public final class TaskDispatcher implements AutoCloseable {
    private static final Logger LOGGER = Logger.getLogger(TaskDispatcher.class.getName());
    private final InMemoryTaskRepository repository;
    private final WorkerRegistry workers;
    private final AssignmentSender sender;
    private final TaskRetryPolicy retryPolicy;
    private final long intervalMs;
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor(
            runnable -> new Thread(runnable, "scheduler-dispatcher"));
    private final ReentrantLock cycleLock = new ReentrantLock();
    private final AtomicBoolean closed = new AtomicBoolean();
    private boolean started;
    private int nextWorkerIndex;

    public TaskDispatcher(InMemoryTaskRepository repository, WorkerRegistry workers,
                          long intervalMs, long assignmentTimeoutMs) {
        this(repository, workers, intervalMs, assignmentTimeoutMs,
                new TaskRetryPolicy(TaskRetryPolicy.DEFAULT_MAX_ATTEMPTS));
    }

    public TaskDispatcher(InMemoryTaskRepository repository, WorkerRegistry workers,
                          long intervalMs, long assignmentTimeoutMs, TaskRetryPolicy retryPolicy) {
        this(repository, workers, intervalMs, new GrpcTaskAssignmentClient(assignmentTimeoutMs), retryPolicy);
    }

    TaskDispatcher(InMemoryTaskRepository repository, WorkerRegistry workers,
                   long intervalMs, AssignmentSender sender) {
        this(repository, workers, intervalMs, sender, new TaskRetryPolicy(TaskRetryPolicy.DEFAULT_MAX_ATTEMPTS));
    }

    TaskDispatcher(InMemoryTaskRepository repository, WorkerRegistry workers,
                   long intervalMs, AssignmentSender sender, TaskRetryPolicy retryPolicy) {
        if (intervalMs <= 0) {
            throw new IllegalArgumentException("Dispatch interval must be positive");
        }
        this.repository = Objects.requireNonNull(repository, "repository");
        this.workers = Objects.requireNonNull(workers, "workers");
        this.sender = Objects.requireNonNull(sender, "sender");
        this.retryPolicy = Objects.requireNonNull(retryPolicy, "retryPolicy");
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
        if (closed.get() || !cycleLock.tryLock()) {
            return;
        }
        try {
            for (TaskRecord pending : repository.listPendingTasks()) {
                if (closed.get() || Thread.currentThread().isInterrupted()) {
                    break;
                }
                if (repository.failIfAttemptsExhausted(pending.taskId(), retryPolicy)) {
                    continue;
                }
                var healthy = workers.listHealthyWorkers();
                if (healthy.isEmpty()) {
                    continue;
                }
                int index = nextWorkerIndex % healthy.size();
                WorkerRecord worker = healthy.get(index);
                var claimed = repository.claimPendingTask(pending.taskId(), worker.workerId(), retryPolicy);
                if (claimed.isEmpty()) {
                    continue;
                }
                nextWorkerIndex = (index + 1) % healthy.size();
                TaskRecord assignment = claimed.get();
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

    @FunctionalInterface
    interface AssignmentSender {
        boolean assign(WorkerRecord worker, TaskRecord task);
    }
}
