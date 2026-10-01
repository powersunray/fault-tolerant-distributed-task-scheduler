package vn.edu.hcmut.distsys.scheduler;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import vn.edu.hcmut.distsys.proto.SchedulerWorkerServiceGrpc;
import vn.edu.hcmut.distsys.proto.Task;
import vn.edu.hcmut.distsys.proto.TaskAssignmentRequest;
import vn.edu.hcmut.distsys.proto.TaskStatus;

import java.util.concurrent.TimeUnit;

public class WorkerRpcSmokeClient {

    public static void main(String[] args) throws Exception {

        ManagedChannel channel =
                ManagedChannelBuilder
                        .forAddress("localhost", 50061)
                        .usePlaintext()
                        .build();

        try {
            var stub =
                    SchedulerWorkerServiceGrpc
                            .newBlockingStub(channel);

            Task task =
                    Task.newBuilder()
                            .setTaskId("task-001")
                            .setPayload("demo-worker-task")
                            .setStatus(TaskStatus.ASSIGNED)
                            .setAssignedWorkerId("worker-1")
                            .setAttempt(1)
                            .build();

            TaskAssignmentRequest request =
                    TaskAssignmentRequest.newBuilder()
                            .setTask(task)
                            .build();

            var response = stub.assignTask(request);

            System.out.println(
                    "[Scheduler] Worker ACK accepted="
                            + response.getAccepted()
            );

        } finally {
            channel.shutdown()
                    .awaitTermination(5, TimeUnit.SECONDS);
        }
    }
}
