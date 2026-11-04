package vn.edu.hcmut.distsys.scheduler;

import vn.edu.hcmut.distsys.scheduler.replication.TaskCommands;
import vn.edu.hcmut.distsys.scheduler.replication.TaskEventProposer;
import vn.edu.hcmut.distsys.scheduler.task.InMemoryTaskRepository;
import vn.edu.hcmut.distsys.scheduler.task.TaskRecord;
import vn.edu.hcmut.distsys.scheduler.task.TaskRetryPolicy;
import vn.edu.hcmut.distsys.scheduler.task.TaskState;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerRecord;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerRegistry;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerStatus;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Single-threaded polling dispatcher over this scheduler's committed task state.
 * The repository is authoritative; a cycle snapshot is not a separate work queue.
 * Failed delivery is ambiguous and requeue permits at-least-once execution.
 * Runtime authority is checked before each proposal and again before network delivery.
 * An assignment is delivered only after it commits, so a new leader knows the attempt was
 * consumed and cannot reuse its number. A cycle blocks on commit, never under a lock.
 * A new leader also recovers unfinished tasks it inherited (spec section 12.3).
 */
public final class TaskDispatcher implements AutoCloseable {
    private static final Logger LOGGER = Logger.getLogger(TaskDispatcher.class.getName());
    private static final long TAKEOVER_RECOVERY_DISABLED = -1;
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
    private final long takeoverGraceNanos;
    private final LongSupplier ticker;
    private long takeoverTerm = -1;
    private long takeoverStartTicks;
    private final List<TaskRecord> inherited = new ArrayList<>();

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

    /**
     * Production entry point; use {@link LeaderAuthority#forNode} for atomic role/mutation checks.
     *
     * @param takeoverGraceMs how long a new leader lets workers of inherited tasks show themselves
     */
    public TaskDispatcher(InMemoryTaskRepository repository, TaskCommands commands, WorkerRegistry workers,
                          long intervalMs, long assignmentTimeoutMs, TaskRetryPolicy retryPolicy,
                          LeaderAuthority authority, long takeoverGraceMs) {
        this(repository, commands, workers, intervalMs, new GrpcTaskAssignmentClient(assignmentTimeoutMs),
                retryPolicy, authority, takeoverGraceMs, System::nanoTime);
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
                intervalMs, sender, retryPolicy, authority, TAKEOVER_RECOVERY_DISABLED, System::nanoTime);
    }

    TaskDispatcher(InMemoryTaskRepository repository, TaskCommands commands, WorkerRegistry workers,
                   long intervalMs, AssignmentSender sender, TaskRetryPolicy retryPolicy, LeaderAuthority authority) {
        this(repository, commands, workers, intervalMs, sender, retryPolicy, authority,
                TAKEOVER_RECOVERY_DISABLED, System::nanoTime);
    }

    TaskDispatcher(InMemoryTaskRepository repository, TaskCommands commands, WorkerRegistry workers,
                   long intervalMs, AssignmentSender sender, TaskRetryPolicy retryPolicy, LeaderAuthority authority,
                   long takeoverGraceMs, LongSupplier ticker) {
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
        this.takeoverGraceNanos = takeoverGraceMs == TAKEOVER_RECOVERY_DISABLED
                ? TAKEOVER_RECOVERY_DISABLED : TimeUnit.MILLISECONDS.toNanos(takeoverGraceMs);
        this.ticker = Objects.requireNonNull(ticker, "ticker");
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
            recoverInheritedTasks();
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

    /**
     * The first cycle of a term runs before any claim of that term, so its unfinished tasks are
     * exactly those an earlier leader assigned. This leader never saw those deliveries and its
     * worker registry is not replicated, so after a grace period for workers to show themselves:
     * <ul>
     *   <li>an ASSIGNED task never reported a start: the old leader may have died before
     *       delivering, and no timeout would ever recover it, so it is requeued;</li>
     *   <li>a task whose worker is unknown here is requeued: worker recovery skips unknown workers;</li>
     *   <li>a RUNNING task of a known worker stays: worker recovery watches its liveness.</li>
     * </ul>
     * A false guess is safe: execution is at-least-once, and the old attempt is rejected as stale.
     * Unconfirmed outcomes stay on the list and are retried next cycle.
     */
    private void recoverInheritedTasks() {
        if (takeoverGraceNanos == TAKEOVER_RECOVERY_DISABLED) {
            return;
        }
        long term = authority.term();
        if (term != takeoverTerm) {
            takeoverTerm = term;
            takeoverStartTicks = ticker.getAsLong();
            inherited.clear();
            inherited.addAll(repository.listUnfinishedTasks());
        }
        if (inherited.isEmpty() || ticker.getAsLong() - takeoverStartTicks < takeoverGraceNanos) {
            return;
        }
        var remaining = inherited.iterator();
        while (remaining.hasNext()) {
            TaskRecord observation = remaining.next();
            if (closed.get() || Thread.currentThread().isInterrupted()) return;
            var recovered = committed(authority.whileLeader(() -> {
                synchronized (workers) {
                    boolean unchanged = repository.findByTaskId(observation.taskId())
                            .filter(observation::equals).isPresent();
                    boolean ownerConfirmed = observation.state() == TaskState.RUNNING
                            && workers.findById(observation.assignedWorkerId()).isPresent();
                    return unchanged && !ownerConfirmed
                            ? commands.requeue(observation)
                            : CompletableFuture.completedFuture(false);
                }
            }));
            if (recovered.isEmpty()) return;
            remaining.remove();
            if (recovered.get()) {
                LOGGER.info("TASK_REQUEUED reason=LEADER_TAKEOVER taskId=" + observation.taskId()
                        + " workerId=" + observation.assignedWorkerId() + " attempt=" + observation.attempt()
                        + " state=" + observation.state());
            }
        }
    }

    /** Lock order: coordination -> registry -> repository. No network calls under these locks. */
    private void recoverUnavailableWorkers() {
        for (TaskRecord observation : repository.listUnfinishedTasks()) {
            if (closed.get() || Thread.currentThread().isInterrupted()) return;
            if (protectedByTakeoverGrace(observation)) continue;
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

    /** A retained UNAVAILABLE registry entry must not bypass this term's reattachment grace. */
    private boolean protectedByTakeoverGrace(TaskRecord observation) {
        return takeoverGraceNanos != TAKEOVER_RECOVERY_DISABLED && takeoverTerm == authority.term()
                && ticker.getAsLong() - takeoverStartTicks < takeoverGraceNanos
                && inherited.stream().anyMatch(previous -> previous.taskId().equals(observation.taskId())
                        && Objects.equals(previous.assignedWorkerId(), observation.assignedWorkerId())
                        && previous.attempt() == observation.attempt());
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
