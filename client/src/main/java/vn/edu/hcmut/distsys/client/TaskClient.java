package vn.edu.hcmut.distsys.client;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import vn.edu.hcmut.distsys.proto.ClientSchedulerServiceGrpc;
import vn.edu.hcmut.distsys.proto.SubmitTaskRequest;
import vn.edu.hcmut.distsys.proto.SubmitTaskResponse;

import java.util.concurrent.TimeUnit;

public class TaskClient {

    public static void main(String[] args) throws Exception {

        ManagedChannel channel =
                ManagedChannelBuilder
                        .forAddress("localhost", 50051)
                        .usePlaintext()
                        .build();

        try {
            var stub =
                    ClientSchedulerServiceGrpc
                            .newBlockingStub(channel);

            SubmitTaskRequest request =
                    SubmitTaskRequest.newBuilder()
                            .setClientRequestId("client-request-001")
                            .setPayload("demo-task")
                            .build();

            SubmitTaskResponse response =
                    stub.submitTask(request);

            System.out.println(
                    "[Client] Task submitted successfully"
            );

            System.out.println(
                    "[Client] taskId=" + response.getTaskId()
            );

            System.out.println(
                    "[Client] status=" + response.getStatus()
            );

            System.out.println(
                    "[Client] leaderId=" + response.getLeaderId()
            );

        } finally {
            channel.shutdown()
                    .awaitTermination(5, TimeUnit.SECONDS);
        }
    }
}
