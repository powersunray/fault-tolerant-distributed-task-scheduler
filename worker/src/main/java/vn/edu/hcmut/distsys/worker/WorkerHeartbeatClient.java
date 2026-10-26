package vn.edu.hcmut.distsys.worker;

import io.grpc.Channel;
import io.grpc.StatusRuntimeException;
import vn.edu.hcmut.distsys.proto.WorkerHeartbeatRequest;
import vn.edu.hcmut.distsys.proto.WorkerRegistrationRequest;
import vn.edu.hcmut.distsys.proto.WorkerSchedulerServiceGrpc;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public final class WorkerHeartbeatClient implements AutoCloseable {
    private final WorkerConfig worker;
    private final HeartbeatConfig config;
    private final WorkerSchedulerServiceGrpc.WorkerSchedulerServiceBlockingStub stub;
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
    private boolean started;

    public WorkerHeartbeatClient(Channel channel, WorkerConfig worker, HeartbeatConfig config) {
        this.worker = worker;
        this.config = config;
        stub = WorkerSchedulerServiceGrpc.newBlockingStub(channel);
    }

    public synchronized void start() {
        if (started) return;
        started = true;
        executor.scheduleWithFixedDelay(this::sendOnce, 0, config.intervalMs(), TimeUnit.MILLISECONDS);
    }

    public void sendOnce() {
        try {
            var heartbeat = WorkerHeartbeatRequest.newBuilder().setWorkerId(worker.workerId())
                    .setTimestampMs(System.currentTimeMillis()).build();
            boolean accepted = stub.withDeadlineAfter(config.rpcTimeoutMs(), TimeUnit.MILLISECONDS)
                    .sendHeartbeat(heartbeat).getAccepted();
            if (!accepted) {
                var registration = WorkerRegistrationRequest.newBuilder().setWorkerId(worker.workerId())
                        .setHost(worker.host()).setPort(worker.port()).build();
                boolean registered = stub.withDeadlineAfter(config.rpcTimeoutMs(), TimeUnit.MILLISECONDS)
                        .registerWorker(registration).getAccepted();
                System.out.println("[Worker " + worker.workerId() + "] Heartbeat re-registration accepted=" + registered);
            }
        } catch (StatusRuntimeException exception) {
            System.out.println("[Worker " + worker.workerId() + "] Heartbeat failed: " + exception.getStatus().getCode());
        }
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}
