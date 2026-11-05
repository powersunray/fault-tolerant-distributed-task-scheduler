package vn.edu.hcmut.distsys.worker;

import io.grpc.Channel;
import io.grpc.StatusRuntimeException;
import vn.edu.hcmut.distsys.proto.WorkerHeartbeatRequest;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** Independent bounded control cycles, so a result waiting for commit cannot starve heartbeats. */
public final class WorkerHeartbeatClient implements AutoCloseable {
    private final WorkerConfig worker;
    private final HeartbeatConfig config;
    private final LeaderAwareWorkerSchedulerClient scheduler;
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
    private boolean started;

    public WorkerHeartbeatClient(LeaderAwareWorkerSchedulerClient scheduler, WorkerConfig worker, HeartbeatConfig config) {
        this.worker = worker;
        this.config = config;
        this.scheduler = scheduler;
    }

    /** Single-channel compatibility/test helper; production injects the shared scheduler client. */
    public WorkerHeartbeatClient(Channel channel, WorkerConfig worker, HeartbeatConfig config) {
        this(LeaderAwareWorkerSchedulerClient.forChannel(channel, worker, config,
                new ExecutionConfig(1, 16, 3000, 1000)), worker, config);
    }

    public synchronized void start() {
        if (started) return;
        started = true;
        executor.scheduleWithFixedDelay(this::sendOnce, 0, config.intervalMs(), TimeUnit.MILLISECONDS);
    }

    public void sendOnce() {
        try {
            scheduler.sendHeartbeat(WorkerHeartbeatRequest.newBuilder().setWorkerId(worker.workerId())
                    .setTimestampMs(System.currentTimeMillis()).build());
        } catch (StatusRuntimeException exception) {
            System.out.println("[Worker " + worker.workerId() + "] Heartbeat failed: " + exception.getStatus().getCode());
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        executor.shutdownNow();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                System.err.println("Worker heartbeat termination could not be confirmed");
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }
}
