package vn.edu.hcmut.distsys.worker;

import io.grpc.stub.StreamObserver;
import vn.edu.hcmut.distsys.proto.SchedulerWorkerServiceGrpc;
import vn.edu.hcmut.distsys.proto.TaskAssignmentRequest;
import vn.edu.hcmut.distsys.proto.TaskAssignmentResponse;

public class SchedulerWorkerServiceImpl
        extends SchedulerWorkerServiceGrpc.SchedulerWorkerServiceImplBase {

    private final String workerId;

    public SchedulerWorkerServiceImpl(String workerId) {
        this.workerId = workerId;
    }

    @Override
    public void assignTask(
            TaskAssignmentRequest request,
            StreamObserver<TaskAssignmentResponse> responseObserver) {

        var task = request.getTask();

        System.out.println(
                "[Worker " + workerId + "] Received task: taskId="
                        + task.getTaskId()
                        + ", payload="
                        + task.getPayload()
                        + ", attempt="
                        + task.getAttempt()
        );

        TaskAssignmentResponse response =
                TaskAssignmentResponse.newBuilder()
                        .setAccepted(true)
                        .build();

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }
}
