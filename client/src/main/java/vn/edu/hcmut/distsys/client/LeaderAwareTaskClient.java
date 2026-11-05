package vn.edu.hcmut.distsys.client;

import vn.edu.hcmut.distsys.rpc.SchedulerEndpoint;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import vn.edu.hcmut.distsys.proto.ClientSchedulerServiceGrpc;
import vn.edu.hcmut.distsys.proto.GetTaskStatusRequest;
import vn.edu.hcmut.distsys.proto.GetTaskStatusResponse;
import vn.edu.hcmut.distsys.proto.SubmitTaskRequest;
import vn.edu.hcmut.distsys.proto.SubmitTaskResponse;
import vn.edu.hcmut.distsys.rpc.LeaderRouting;

import java.util.ArrayDeque;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.logging.Logger;

/**
 * Bounded leader discovery for submissions and queries. Retries reuse the original
 * immutable request. Idempotency and task state remain process-local until HUY-04.
 * Channels are shared safely across calls; leader caching is only a routing hint.
 */
public final class LeaderAwareTaskClient implements AutoCloseable {
    private static final Logger LOGGER = Logger.getLogger(LeaderAwareTaskClient.class.getName());
    private final ClientConfig config;
    private final Map<String, ManagedChannel> channels;
    private final LongSupplier nanoTime;
    private final Sleeper sleeper;
    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile String cachedLeader;

    public LeaderAwareTaskClient(ClientConfig config) {
        this(config, System::nanoTime, nanos -> TimeUnit.NANOSECONDS.sleep(nanos),
                endpoint -> ManagedChannelBuilder.forAddress(endpoint.host(), endpoint.port()).usePlaintext().build());
    }

    LeaderAwareTaskClient(ClientConfig config, LongSupplier nanoTime, Sleeper sleeper,
                         Function<SchedulerEndpoint, ManagedChannel> channelFactory) {
        this.config = Objects.requireNonNull(config, "config");
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
        this.sleeper = Objects.requireNonNull(sleeper, "sleeper");
        var created = new LinkedHashMap<String, ManagedChannel>();
        try {
            for (var endpoint : config.schedulers()) {
                created.put(endpoint.id(), channelFactory.apply(endpoint));
            }
        } catch (RuntimeException exception) {
            created.values().forEach(ManagedChannel::shutdownNow);
            throw exception;
        }
        channels = Collections.unmodifiableMap(created);
    }

    public SubmitTaskResponse submitTask(SubmitTaskRequest request) throws InterruptedException {
        Objects.requireNonNull(request, "request");
        return call(stub -> stub.submitTask(request), SubmitTaskResponse::getLeaderId);
    }

    public GetTaskStatusResponse getTaskStatus(GetTaskStatusRequest request) throws InterruptedException {
        return getTaskStatus(request, config.retryTimeoutMs());
    }

    /** Caps this query's routing budget, so callers can enforce a larger operation's deadline. */
    public GetTaskStatusResponse getTaskStatus(GetTaskStatusRequest request, long timeoutMs) throws InterruptedException {
        Objects.requireNonNull(request, "request");
        if (timeoutMs <= 0) throw new IllegalArgumentException("Query timeout must be positive");
        return call(stub -> stub.getTaskStatus(request), response -> "", Math.min(config.retryTimeoutMs(), timeoutMs));
    }

    private <T> T call(Function<ClientSchedulerServiceGrpc.ClientSchedulerServiceBlockingStub, T> rpc,
                       Function<T, String> responseLeader) throws InterruptedException {
        return call(rpc, responseLeader, config.retryTimeoutMs());
    }

    private <T> T call(Function<ClientSchedulerServiceGrpc.ClientSchedulerServiceBlockingStub, T> rpc,
                       Function<T, String> responseLeader, long timeoutMs) throws InterruptedException {
        long started = nanoTime.getAsLong();
        long budget = TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        var pending = new ArrayDeque<String>();
        var attempted = new HashSet<String>();
        enqueueRound(pending);
        StatusRuntimeException lastFailure = null;
        while (true) {
            if (closed.get()) throw new IllegalStateException("Client is closed");
            if (Thread.currentThread().isInterrupted()) throw new InterruptedException("Client operation interrupted");
            long remaining = budget - (nanoTime.getAsLong() - started);
            if (remaining <= 0) {
                throw Status.DEADLINE_EXCEEDED.withDescription("Leader routing retry window exhausted")
                        .withCause(lastFailure).asRuntimeException();
            }
            if (pending.isEmpty()) {
                try {
                    sleeper.sleep(Math.min(TimeUnit.MILLISECONDS.toNanos(config.retryBackoffMs()), remaining));
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                    throw exception;
                }
                attempted.clear();
                enqueueRound(pending);
                continue;
            }
            String schedulerId = pending.removeFirst();
            if (!attempted.add(schedulerId)) continue;
            try {
                var stub = ClientSchedulerServiceGrpc.newBlockingStub(channels.get(schedulerId))
                        .withDeadlineAfter(Math.min(TimeUnit.MILLISECONDS.toNanos(config.rpcTimeoutMs()), remaining),
                                TimeUnit.NANOSECONDS);
                T response = rpc.apply(stub);
                String leader = responseLeader.apply(response);
                cachedLeader = channels.containsKey(leader) ? leader : schedulerId;
                return response;
            } catch (StatusRuntimeException exception) {
                if (!LeaderRouting.isNotLeader(exception)
                        && exception.getStatus().getCode() != Status.Code.UNAVAILABLE
                        && exception.getStatus().getCode() != Status.Code.DEADLINE_EXCEEDED) {
                    throw exception;
                }
                lastFailure = exception;
                if (schedulerId.equals(cachedLeader)) cachedLeader = null;
                if (LeaderRouting.isNotLeader(exception)) {
                    LeaderRouting.leaderHint(exception).filter(channels::containsKey)
                            .filter(id -> !attempted.contains(id)).ifPresent(id -> {
                                pending.remove(id);
                                pending.addFirst(id);
                            });
                }
            }
        }
    }

    /** A stale/cyclic hint cannot force repeated probes within the same fallback round. */
    private void enqueueRound(ArrayDeque<String> pending) {
        String leader = cachedLeader;
        if (leader != null) pending.add(leader);
        for (String id : channels.keySet()) {
            if (!id.equals(leader)) pending.add(id);
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        channels.values().forEach(ManagedChannel::shutdownNow);
        long started = System.nanoTime();
        long budget = TimeUnit.SECONDS.toNanos(5);
        try {
            for (var channel : channels.values()) {
                long remaining = Math.max(0, budget - (System.nanoTime() - started));
                if (!channel.awaitTermination(remaining, TimeUnit.NANOSECONDS)) {
                    LOGGER.warning("Client channel termination could not be confirmed");
                }
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }

    @FunctionalInterface
    interface Sleeper {
        void sleep(long nanos) throws InterruptedException;
    }
}
