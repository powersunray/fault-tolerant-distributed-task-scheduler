package vn.edu.hcmut.distsys.worker;

import io.grpc.Server;
import io.grpc.ServerBuilder;

public class WorkerServer {

    private static final int DEFAULT_PORT = 50061;
    private static final String DEFAULT_WORKER_ID = "worker-1";

    public static void main(String[] args) throws Exception {

        int port = args.length > 0
                ? Integer.parseInt(args[0])
                : DEFAULT_PORT;

        String workerId = args.length > 1
                ? args[1]
                : DEFAULT_WORKER_ID;

        Server server =
                ServerBuilder.forPort(port)
                        .addService(new SchedulerWorkerServiceImpl(workerId))
                        .build()
                        .start();

        System.out.println(
                "[Worker " + workerId + "] gRPC server started on port " + port
        );

        Runtime.getRuntime().addShutdownHook(
                new Thread(() -> {
                    System.out.println(
                            "[Worker " + workerId + "] Shutting down"
                    );
                    server.shutdown();
                })
        );

        server.awaitTermination();
    }
}
