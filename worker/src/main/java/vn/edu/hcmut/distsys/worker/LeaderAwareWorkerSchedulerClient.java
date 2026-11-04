package vn.edu.hcmut.distsys.worker;

import io.grpc.Channel;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import vn.edu.hcmut.distsys.proto.*;
import vn.edu.hcmut.distsys.rpc.LeaderRouting;

import java.util.ArrayDeque;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.logging.Logger;

/**
 * One worker's shared routing and registration state. Each round visits an endpoint at most
 * once, with finite RPCs. Reports retain their immutable request across worker-lifetime retries;
 * a normal false response is definitive. Heartbeat discovery is bounded to one round.
 */
public final class LeaderAwareWorkerSchedulerClient implements AutoCloseable {
    private static final Logger LOGGER = Logger.getLogger(LeaderAwareWorkerSchedulerClient.class.getName());
    private enum Kind { REGISTER, HEARTBEAT, REPORT }
    private record Route(String id, long generation, boolean registered) { }
    private final WorkerConfig worker;
    private final HeartbeatConfig heartbeat;
    private final ExecutionConfig execution;
    private final WorkerRegistrationRequest registration;
    private final Map<String, Channel> channels;
    private final List<ManagedChannel> ownedChannels;
    private final Sleeper sleeper;
    private final AtomicReference<Route> route = new AtomicReference<>(new Route(null, 0, false));
    private final AtomicBoolean closed = new AtomicBoolean();
    private final Set<Thread> callers = ConcurrentHashMap.newKeySet();
    private final Map<String, CompletableFuture<Route>> registrations = new ConcurrentHashMap<>();

    public LeaderAwareWorkerSchedulerClient(WorkerConfig worker, HeartbeatConfig heartbeat, ExecutionConfig execution) {
        this(worker, heartbeat, execution, openChannels(worker), true, Thread::sleep);
    }

    LeaderAwareWorkerSchedulerClient(WorkerConfig worker, HeartbeatConfig heartbeat, ExecutionConfig execution,
                                    Map<String, ? extends Channel> channels, boolean ownChannels, Sleeper sleeper) {
        this.worker = worker;
        this.heartbeat = heartbeat;
        this.execution = execution;
        this.channels = Collections.unmodifiableMap(new LinkedHashMap<>(channels));
        this.ownedChannels = ownChannels ? channels.values().stream().map(ManagedChannel.class::cast).toList() : List.of();
        this.sleeper = sleeper;
        registration = WorkerRegistrationRequest.newBuilder().setWorkerId(worker.workerId())
                .setHost(worker.host()).setPort(worker.port()).build();
    }

    /** Single-channel compatibility seam. The caller owns its channel and establishes task ownership. */
    static LeaderAwareWorkerSchedulerClient forChannel(Channel channel, WorkerConfig worker,
                                                       HeartbeatConfig heartbeat, ExecutionConfig execution) {
        var client = new LeaderAwareWorkerSchedulerClient(worker, heartbeat, execution,
                Map.of(worker.schedulers().getFirst().id(), channel), false, Thread::sleep);
        client.route.set(new Route(worker.schedulers().getFirst().id(), 0, true));
        return client;
    }

    public void registerWorker() throws InterruptedException {
        operation(() -> retry(Kind.REGISTER, null, worker.registrationTimeoutMs(), worker.registrationRetryMs()));
        System.out.println("[Worker " + worker.workerId() + "] Registered with scheduler");
    }

    public boolean sendHeartbeat(WorkerHeartbeatRequest request) throws InterruptedException {
        return operation(() -> round(Kind.HEARTBEAT, stub -> stub.sendHeartbeat(request).getAccepted(), heartbeat.rpcTimeoutMs()));
    }

    public boolean reportTaskStarted(TaskStartedRequest request) throws InterruptedException {
        return operation(() -> retry(Kind.REPORT, stub -> stub.reportTaskStarted(request).getAccepted(),
                execution.rpcTimeoutMs(), execution.retryMs()));
    }

    public boolean reportTaskResult(TaskResultRequest request) throws InterruptedException {
        return operation(() -> retry(Kind.REPORT, stub -> stub.reportTaskResult(request).getAccepted(),
                execution.rpcTimeoutMs(), execution.retryMs()));
    }

    private boolean retry(Kind kind, Function<WorkerSchedulerServiceGrpc.WorkerSchedulerServiceBlockingStub, Boolean> rpc,
                          long timeoutMs, long backoffMs) throws InterruptedException {
        while (true) {
            checkActive();
            try {
                return round(kind, rpc, timeoutMs);
            } catch (StatusRuntimeException error) {
                if (!transientFailure(error)) throw error;
                if (kind == Kind.REGISTER) {
                    System.out.println("[Worker " + worker.workerId() + "] Registration retry: " + error.getStatus().getCode());
                }
                sleeper.sleep(backoffMs);
            }
        }
    }

    private boolean round(Kind kind, Function<WorkerSchedulerServiceGrpc.WorkerSchedulerServiceBlockingStub, Boolean> rpc,
                          long timeoutMs) throws InterruptedException {
        var pending = new ArrayDeque<String>();
        var visited = new HashSet<String>();
        String cached = route.get().id();
        if (cached != null) pending.add(cached);
        channels.keySet().stream().filter(id -> !id.equals(cached)).forEach(pending::add);
        StatusRuntimeException last = Status.UNAVAILABLE.withDescription("No ready scheduler reachable").asRuntimeException();
        while (!pending.isEmpty()) {
            checkActive();
            String id = pending.removeFirst();
            if (!visited.add(id)) continue;
            Route observed = route.get();
            try {
                if (kind == Kind.REGISTER) {
                    registerAt(id, observed, timeoutMs, true);
                    return true;
                }
                if (kind == Kind.REPORT) observed = registerAt(id, observed, timeoutMs, false);
                boolean accepted = rpc.apply(stub(id, timeoutMs));
                if (kind == Kind.HEARTBEAT) {
                    if (accepted) remember(id, observed, true);
                    else {
                        // A false heartbeat identifies the right leader with a missing worker entry.
                        Route unknown = remember(id, observed, false);
                        registerAt(id, unknown, timeoutMs, true);
                    }
                }
                return accepted;
            } catch (StatusRuntimeException error) {
                checkActive();
                if (!transientFailure(error)) throw error;
                last = error;
                invalidate(id, observed);
                if (LeaderRouting.isNotLeader(error)) {
                    LeaderRouting.leaderHint(error).filter(channels::containsKey).filter(hint -> !visited.contains(hint))
                            .ifPresent(hint -> { pending.remove(hint); pending.addFirst(hint); });
                }
            }
        }
        throw last;
    }

    /** One registration RPC per endpoint at a time; no monitor is held by its owner or waiters. */
    private Route registerAt(String id, Route observed, long timeoutMs, boolean force) throws InterruptedException {
        if (!force && id.equals(observed.id()) && observed.registered()) return observed;
        var mine = new CompletableFuture<Route>();
        var shared = registrations.putIfAbsent(id, mine);
        long deadlineMs = Math.min(timeoutMs, worker.registrationTimeoutMs());
        if (shared == null) {
            try {
                checkActive();
                boolean accepted = stub(id, deadlineMs).registerWorker(registration).getAccepted();
                if (!accepted) throw new IllegalStateException("Scheduler rejected worker registration");
                Route registered = remember(id, observed, true);
                mine.complete(registered);
                System.out.println("[Worker " + worker.workerId() + "] WORKER_REGISTERED leaderId=" + id);
                return registered;
            } catch (RuntimeException | InterruptedException error) {
                mine.completeExceptionally(error);
                throw error;
            } finally {
                registrations.remove(id, mine);
            }
        }
        try {
            return shared.get(deadlineMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException error) {
            // A short heartbeat wait must not cancel a registration needed by a reporting thread.
            throw Status.DEADLINE_EXCEEDED.withDescription("Worker registration still in progress").asRuntimeException();
        } catch (ExecutionException error) {
            if (error.getCause() instanceof InterruptedException) {
                throw Status.UNAVAILABLE.withDescription("Registration owner interrupted").asRuntimeException();
            }
            if (error.getCause() instanceof RuntimeException runtime) throw runtime;
            throw new IllegalStateException(error.getCause());
        }
    }

    private WorkerSchedulerServiceGrpc.WorkerSchedulerServiceBlockingStub stub(String id, long timeoutMs) {
        return WorkerSchedulerServiceGrpc.newBlockingStub(channels.get(id)).withDeadlineAfter(timeoutMs, TimeUnit.MILLISECONDS);
    }

    /** A delayed old-endpoint ACK cannot replace routing learned by a newer operation. */
    private Route remember(String id, Route observed, boolean registered) {
        Route replacement = new Route(id, observed.generation() + 1, registered);
        return !closed.get() && route.compareAndSet(observed, replacement) ? replacement : observed;
    }

    private void invalidate(String id, Route observed) {
        if (id.equals(observed.id())) route.compareAndSet(observed, new Route(null, observed.generation() + 1, false));
    }

    private static boolean transientFailure(StatusRuntimeException error) {
        return LeaderRouting.isNotLeader(error) || error.getStatus().getCode() == Status.Code.UNAVAILABLE
                || error.getStatus().getCode() == Status.Code.DEADLINE_EXCEEDED;
    }

    private <T> T operation(Interruptible<T> action) throws InterruptedException {
        Thread thread = Thread.currentThread();
        callers.add(thread);
        try {
            checkActive();
            return action.run();
        } catch (InterruptedException error) {
            thread.interrupt();
            throw error;
        } finally {
            callers.remove(thread);
        }
    }

    private void checkActive() throws InterruptedException {
        if (closed.get() || Thread.currentThread().isInterrupted()) throw new InterruptedException("Worker routing stopped");
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        callers.stream().filter(thread -> thread != Thread.currentThread()).forEach(Thread::interrupt);
        ownedChannels.forEach(ManagedChannel::shutdownNow);
        long started = System.nanoTime();
        long budget = TimeUnit.SECONDS.toNanos(5);
        try {
            for (var channel : ownedChannels) {
                if (!channel.awaitTermination(Math.max(0, budget - (System.nanoTime() - started)), TimeUnit.NANOSECONDS)) {
                    LOGGER.warning("Worker scheduler channel termination could not be confirmed");
                }
            }
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
        }
    }

    private static Map<String, Channel> openChannels(WorkerConfig worker) {
        var channels = new LinkedHashMap<String, Channel>();
        try {
            for (var endpoint : worker.schedulers()) {
                channels.put(endpoint.id(), ManagedChannelBuilder.forAddress(endpoint.host(), endpoint.port()).usePlaintext().build());
            }
            return channels;
        } catch (RuntimeException error) {
            channels.values().forEach(channel -> ((ManagedChannel) channel).shutdownNow());
            throw error;
        }
    }

    @FunctionalInterface interface Sleeper { void sleep(long milliseconds) throws InterruptedException; }
    @FunctionalInterface private interface Interruptible<T> { T run() throws InterruptedException; }
}
