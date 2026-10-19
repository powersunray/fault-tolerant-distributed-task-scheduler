package vn.edu.hcmut.distsys.worker;

import io.grpc.Channel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import vn.edu.hcmut.distsys.proto.WorkerRegistrationRequest;
import vn.edu.hcmut.distsys.proto.WorkerSchedulerServiceGrpc;

import java.util.concurrent.TimeUnit;

public final class WorkerRegistrationClient {
    private final WorkerConfig config;
    private final WorkerSchedulerServiceGrpc.WorkerSchedulerServiceBlockingStub stub;

    public WorkerRegistrationClient(Channel channel, WorkerConfig config) {
        this.config = config;
        this.stub = WorkerSchedulerServiceGrpc.newBlockingStub(channel);
    }

    public void register() throws InterruptedException {
        var request = WorkerRegistrationRequest.newBuilder()
                .setWorkerId(config.workerId()).setHost(config.host()).setPort(config.port()).build();
        while (!Thread.currentThread().isInterrupted()) {
            try {
                var response = stub.withDeadlineAfter(config.registrationTimeoutMs(), TimeUnit.MILLISECONDS)
                        .registerWorker(request);
                if (!response.getAccepted()) {
                    throw new IllegalStateException("Scheduler rejected worker registration");
                }
                System.out.println("[Worker " + config.workerId() + "] Registered with scheduler");
                return;
            } catch (StatusRuntimeException exception) {
                if (exception.getStatus().getCode() != Status.Code.UNAVAILABLE
                        && exception.getStatus().getCode() != Status.Code.DEADLINE_EXCEEDED) {
                    throw exception;
                }
                System.out.println("[Worker " + config.workerId() + "] Registration retry: "
                        + exception.getStatus().getCode());
                Thread.sleep(config.registrationRetryMs());
            }
        }
        throw new InterruptedException("Worker registration interrupted");
    }
}
