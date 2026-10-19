package vn.edu.hcmut.distsys.scheduler;

import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import vn.edu.hcmut.distsys.proto.WorkerRegistrationRequest;
import vn.edu.hcmut.distsys.proto.WorkerRegistrationResponse;
import vn.edu.hcmut.distsys.proto.WorkerSchedulerServiceGrpc;
import vn.edu.hcmut.distsys.scheduler.worker.WorkerRegistry;

import java.util.Objects;

public final class WorkerSchedulerServiceImpl extends WorkerSchedulerServiceGrpc.WorkerSchedulerServiceImplBase {
    private final WorkerRegistry registry;

    public WorkerSchedulerServiceImpl(WorkerRegistry registry) {
        this.registry = Objects.requireNonNull(registry, "registry");
    }

    @Override
    public void registerWorker(WorkerRegistrationRequest request,
                               StreamObserver<WorkerRegistrationResponse> responseObserver) {
        try {
            registry.register(request.getWorkerId(), request.getHost(), request.getPort());
        } catch (IllegalArgumentException exception) {
            responseObserver.onError(Status.INVALID_ARGUMENT.withDescription(exception.getMessage()).asRuntimeException());
            return;
        }
        System.out.println("[Scheduler] Registered workers: " + registry.listWorkers());
        responseObserver.onNext(WorkerRegistrationResponse.newBuilder().setAccepted(true).build());
        responseObserver.onCompleted();
    }
}
