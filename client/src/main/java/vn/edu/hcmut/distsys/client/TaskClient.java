package vn.edu.hcmut.distsys.client;

import vn.edu.hcmut.distsys.proto.SubmitTaskRequest;
import vn.edu.hcmut.distsys.proto.SubmitTaskResponse;

public class TaskClient {

    public static void main(String[] args) throws Exception {

        ClientConfig config = ClientConfig.from(System.getenv());
        try (var client = new LeaderAwareTaskClient(config)) {
            SubmitTaskRequest request =
                    SubmitTaskRequest.newBuilder()
                            .setClientRequestId("client-request-001")
                            .setPayload("demo-task")
                            .build();

            SubmitTaskResponse response =
                    client.submitTask(request);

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

        }
    }
}
