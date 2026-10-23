package vn.edu.hcmut.distsys.worker;

import io.grpc.stub.StreamObserver;
import vn.edu.hcmut.distsys.proto.SchedulerWorkerServiceGrpc;
import vn.edu.hcmut.distsys.proto.TaskAssignmentRequest;
import vn.edu.hcmut.distsys.proto.TaskAssignmentResponse;

public final class SchedulerWorkerServiceImpl extends SchedulerWorkerServiceGrpc.SchedulerWorkerServiceImplBase {
    private final TaskExecutionEngine engine;

    public SchedulerWorkerServiceImpl(TaskExecutionEngine engine) {
        this.engine = engine;
    }

    @Override
    public void assignTask(TaskAssignmentRequest request, StreamObserver<TaskAssignmentResponse> observer) {
        observer.onNext(TaskAssignmentResponse.newBuilder()
                .setAccepted(request.hasTask() && engine.accept(request.getTask())).build());
        observer.onCompleted();
    }
}
