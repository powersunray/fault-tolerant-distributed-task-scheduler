package vn.edu.hcmut.distsys.scheduler;

import io.grpc.stub.StreamObserver;
import vn.edu.hcmut.distsys.proto.ClientSchedulerServiceGrpc;
import vn.edu.hcmut.distsys.proto.SubmitTaskRequest;
import vn.edu.hcmut.distsys.proto.SubmitTaskResponse;
import vn.edu.hcmut.distsys.proto.TaskStatus;
import vn.edu.hcmut.distsys.scheduler.coordination.CoordinationState;

import java.util.UUID;

public class ClientSchedulerServiceImpl
        extends ClientSchedulerServiceGrpc.ClientSchedulerServiceImplBase {

    private final CoordinationState coordination;

    public ClientSchedulerServiceImpl(CoordinationState coordination) {
        this.coordination = coordination;
    }

    @Override
    public void submitTask(
            SubmitTaskRequest request,
            StreamObserver<SubmitTaskResponse> responseObserver) {

        String taskId = UUID.randomUUID().toString();
        String knownLeader = coordination.snapshot().leaderId();

        System.out.println(
                "[Scheduler] Received task request: clientRequestId="
                        + request.getClientRequestId()
                        + ", payload="
                        + request.getPayload()
        );

        SubmitTaskResponse response =
                SubmitTaskResponse.newBuilder()
                        .setTaskId(taskId)
                        .setStatus(TaskStatus.PENDING)
                        // Empty while no leader is known (for example during an election).
                        .setLeaderId(knownLeader == null ? "" : knownLeader)
                        .build();

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }
}
