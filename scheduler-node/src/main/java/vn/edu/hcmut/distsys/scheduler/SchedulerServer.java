package vn.edu.hcmut.distsys.scheduler;

import io.grpc.Server;
import io.grpc.ServerBuilder;

public class SchedulerServer {

    private static final int PORT = 50051;

    public static void main(String[] args) throws Exception {

        Server server =
                ServerBuilder.forPort(PORT)
                        .addService(new ClientSchedulerServiceImpl())
                        .build()
                        .start();

        System.out.println(
                "[Scheduler] gRPC server started on port " + PORT
        );

        Runtime.getRuntime().addShutdownHook(
                new Thread(() -> {
                    System.out.println("[Scheduler] Shutting down");
                    server.shutdown();
                })
        );

        server.awaitTermination();
    }
}
