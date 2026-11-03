package vn.edu.hcmut.distsys.scheduler;

import vn.edu.hcmut.distsys.scheduler.replication.TaskCommands;
import vn.edu.hcmut.distsys.scheduler.replication.TaskEventProposer;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;
import vn.edu.hcmut.distsys.scheduler.task.TaskRecord;
import vn.edu.hcmut.distsys.scheduler.task.TaskRetryPolicy;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerRecord;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerRegistry;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerStatus;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Single-threaded polling dispatcher over this scheduler's committed task state.
 * The repository is authoritative; a cycle snapshot is not a separate work queue.
 * Failed delivery is ambiguous and requeue permits at-least-once execution.
 * Runtime authority is checked before each proposal and again before network delivery.
 * An assignment is delivered only after it commits, so a new leader knows the attempt was
 * consumed and cannot reuse its number. A cycle blocks on commit, never under a lock.
 */
public final class TaskDispatcher implements AutoCloseable {
    private static final Logger LOGGER = Logger.getLogger(TaskDispatcher.class.getName());
    private final InMemoryTaskRepository repository;
    private final TaskCommands commands;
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

    /** Lower-level entry point: mutations apply without a log. */
    public TaskDispatcher(InMemoryTaskRepository repository, WorkerRegistry workers,
                          long intervalMs, long assignmentTimeoutMs, TaskRetryPolicy retryPolicy,
                          LeaderAuthority authority) {
        this(repository, workers, intervalMs, new GrpcTaskAssignmentClient(assignmentTimeoutMs), retryPolicy, authority);
    }

    /** Production entry point; use {@link LeaderAuthority#forNode} for atomic role/mutation checks. */
    public TaskDispatcher(InMemoryTaskRepository repository, TaskCommands commands, WorkerRegistry workers,
                          long intervalMs, long assignmentTimeoutMs, TaskRetryPolicy retryPolicy,
                          LeaderAuthority authority) {
        this(repository, commands, workers, intervalMs, new GrpcTaskAssignmentClient(assignmentTimeoutMs),
                retryPolicy, authority);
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
        this(repository, new TaskCommands(repository, TaskEventProposer.local(repository)), workers,
                intervalMs, sender, retryPolicy, authority);
    }

    TaskDispatcher(InMemoryTaskRepository repository, TaskCommands commands, WorkerRegistry workers,
                   long intervalMs, AssignmentSender sender, TaskRetryPolicy retryPolicy, LeaderAuthority authority) {
        if (intervalMs <= 0) {
            throw new IllegalArgumentException("Dispatch interval must be positive");
        }
        this.repository = Objects.requireNonNull(repository, "repository");
        this.commands = Objects.requireNonNull(commands, "commands");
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
                var exhausted = committed(authority.whileLeader(
                        () -> commands.failIfAttemptsExhausted(pending.taskId(), retryPolicy)));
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
                var claim = committed(authority.whileLeader(
                        () -> commands.claim(pending.taskId(), worker.workerId(), retryPolicy)));
                if (claim.isEmpty()) {
                    break;
                }
                if (claim.get().isEmpty()) {
                    continue;
                }
                nextWorkerIndex = (index + 1) % healthy.size();
                TaskRecord assignment = claim.get().get();
                if (!authority.isLeader()) {
                    committed(Optional.of(commands.requeue(assignment)));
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
                        committed(Optional.of(commands.requeue(assignment)));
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
            var recovered = committed(authority.whileLeader(() -> {
                // Serialize health recheck and proposal against heartbeat/re-registration.
                synchronized (workers) {
                    var worker = workers.findById(observation.assignedWorkerId());
                    return worker.isPresent() && worker.get().status() == WorkerStatus.UNAVAILABLE
                            ? commands.requeue(observation)
                            : CompletableFuture.completedFuture(false);
                }
            }));
            if (recovered.isEmpty()) return;
            if (recovered.get()) {
                LOGGER.info("TASK_REQUEUED reason=WORKER_UNAVAILABLE taskId=" + observation.taskId()
                        + " workerId=" + observation.assignedWorkerId() + " attempt=" + observation.attempt());
            }
        }
    }

    /**
     * Waits outside every lock for a proposal made under authority. Empty if there was no
     * authority or the outcome is unknown (lost leadership, no majority in time): the caller
     * ends its cycle and the task is looked at again from committed state.
     */
    private <T> Optional<T> committed(Optional<CompletableFuture<T>> proposal) {
        if (proposal.isEmpty()) {
            return Optional.empty();
        }
        try {
            return Optional.of(proposal.get().get());
        } catch (ExecutionException exception) {
            LOGGER.log(Level.INFO, "Proposal not confirmed: " + exception.getCause());
            return Optional.empty();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            return Optional.empty();
        }
    }

    @FunctionalInterface
    interface AssignmentSender {
        boolean assign(WorkerRecord worker, TaskRecord task);
    }
}
