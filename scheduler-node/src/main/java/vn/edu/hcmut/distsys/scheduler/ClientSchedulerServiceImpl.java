package vn.edu.hcmut.distsys.scheduler;

import io.grpc.stub.StreamObserver;
import vn.edu.hcmut.distsys.proto.ClientSchedulerServiceGrpc;
import vn.edu.hcmut.distsys.proto.SubmitTaskRequest;
import vn.edu.hcmut.distsys.proto.SubmitTaskResponse;
import vn.edu.hcmut.distsys.proto.TaskStatus;

import java.util.UUID;

public class ClientSchedulerServiceImpl
        extends ClientSchedulerServiceGrpc.ClientSchedulerServiceImplBase {

    private final String nodeId;

    public ClientSchedulerServiceImpl(String nodeId) {
        this.nodeId = nodeId;
    }

    @Override
    public void submitTask(
            SubmitTaskRequest request,
            StreamObserver<SubmitTaskResponse> responseObserver) {

        String taskId = UUID.randomUUID().toString();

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
                        // Placeholder until election (HUY-02): every node reports itself.
                        // The real value must come from the coordination state's leaderId.
                        .setLeaderId(nodeId)
                        .build();

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }
}
